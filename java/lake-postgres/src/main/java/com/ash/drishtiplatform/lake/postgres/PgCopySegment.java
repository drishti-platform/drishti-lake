/*
 * Drishti Lake · Delta, Iceberg and plain files, loaded and read as one lake.
 *
 * Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>.
 * All rights reserved.
 *
 * PROPRIETARY AND CONFIDENTIAL.
 *
 * This file is the confidential and proprietary property of Ashutosh Sinha.
 * Unauthorised copying, use, modification, distribution or disclosure of this
 * file, via any medium, is strictly prohibited except with the express prior
 * written permission of the copyright holder.
 *
 * See the LICENSE file in the root of this repository for the full terms.
 */
package com.ash.drishtiplatform.lake.postgres;

import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.SegmentPlan;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;

/**
 * One segment being written: a registry row first (so the segment is known before its first row), then the rows streamed through
 * {@code COPY ... FROM STDIN (FORMAT binary)} into the table's day partition, each tagged with the segment's id, in one transaction that
 * commits when the segment is finished. The rows are therefore in the database before the log lists the segment, and a reader only
 * reads the segments a version lists. Memory is the 64 KiB buffer, whatever the row count. One thread owns a segment.
 */
final class PgCopySegment {

    private static final int FLUSH = 1 << 16;
    private static final long EPOCH_2000 = 10957L;              // days from 1970-01-01 to 2000-01-01, PostgreSQL's date epoch
    private static final int TEXT = 25;
    private static final int FLOAT8 = 701;
    private static final int FLOAT4 = 700;

    private final PgConnect.Lease lease;
    private final CopyIn copy;
    private final SegmentPlan.Tally tally;
    private final int fields;
    private final String path;
    private byte[] buf = new byte[FLUSH + 4096];
    private int n;
    private int rowStart;
    private long length;
    private long rowNo;
    private boolean closed;

    /**
     * @param columns the columns the rows give, in order, without {@code _segment} (which every row gets first)
     */
    PgCopySegment(PgConnect connect, String key, String relation, List<String> columns, SegmentPlan.Tally tally) throws IOException {
        this.tally = tally;
        this.fields = columns.size() + 2;
        this.path = "postgres://" + connect.schema() + "/" + relation + "#" + tally.id();
        PgConnect.Lease l = connect.lease();
        try {
            Connection c = l.get();
            try (PreparedStatement s = c.prepareStatement("INSERT INTO " + PgNames.q(connect.schema(), PgNames.SEGMENTS) + " (tbl, id) VALUES (?, ?)")) {
                s.setString(1, key);                           // committed before the first row: the sweep can find an abandoned segment
                s.setString(2, tally.id());
                s.executeUpdate();
            }
            c.setAutoCommit(false);
            StringBuilder sql = new StringBuilder("COPY " + PgNames.q(connect.schema(), relation) + " (" + PgNames.q(PgNames.SEGMENT) + ", " + PgNames.q(PgNames.ROW));
            columns.forEach(x -> sql.append(", ").append(PgNames.q(x)));
            sql.append(") FROM STDIN (FORMAT binary)");
            this.copy = c.unwrap(PGConnection.class).getCopyAPI().copyIn(sql.toString());
        } catch (SQLException | RuntimeException e) {
            l.close();
            throw new IOException("the segment of " + key + " could not be opened: " + e.getMessage(), e);
        }
        this.lease = l;
        put("PGCOPY\n\377\r\n\0".getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
        i32(0);
        i32(0);
    }

    String path() {
        return path;
    }

    SegmentPlan.Tally tally() {
        return tally;
    }

    /** The bytes of the rows ended so far (buffered or sent). */
    long length() {
        return length;
    }

    // ---- one row

    void startRow() throws IOException {
        rowStart = n;
        i16(fields);
        text(tally.id());
        i32(8);                                                 // the row's place in the segment: the order a reader meets the rows in
        i64(rowNo++);
    }

    /** Ends the row: counts it (its load id, its size, and the values of the columns a replace may slice by) and sends the buffer when it is large. */
    void endRow(String loadId, Map<String, String> slice) throws IOException {
        int size = n - rowStart;
        tally.add(loadId, size, slice);
        length += size;
        rowStart = n;
        if (n >= FLUSH) {
            flush();
        }
    }

    void nul() {
        i32(-1);
    }

    void text(String s) {
        if (s == null) {
            nul();
        } else {
            text(s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    void text(byte[] b) {
        if (b == null) {
            nul();
            return;
        }
        i32(b.length);
        put(b);
    }

    void date(LocalDate d) {
        i32(4);
        i32((int) (d.toEpochDay() - EPOCH_2000));
    }

    void float8(Double v) {
        if (v == null) {
            nul();
            return;
        }
        i32(8);
        i64(Double.doubleToLongBits(v));
    }

    void textArray(List<String> v) {
        if (v == null) {
            nul();
            return;
        }
        byte[][] parts = new byte[v.size()][];
        int total = 20;
        for (int i = 0; i < parts.length; i++) {
            parts[i] = v.get(i) == null ? null : v.get(i).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            total += 4 + (parts[i] == null ? 0 : parts[i].length);
        }
        arrayHead(parts.length, total, TEXT, hasNull(parts));
        for (byte[] p : parts) {
            if (p == null) {
                nul();
            } else {
                i32(p.length);
                put(p);
            }
        }
    }

    /** A vector as {@code double precision[]} or, when {@code single}, {@code real[]} (a NaN element is null). */
    void vector(double[] v, boolean single) {
        if (v == null) {
            nul();
            return;
        }
        boolean nulls = false;
        for (double d : v) {
            nulls |= Double.isNaN(d);
        }
        int each = single ? 4 : 8;
        int total = 20;
        for (double d : v) {
            total += 4 + (Double.isNaN(d) ? 0 : each);
        }
        arrayHead(v.length, total, single ? FLOAT4 : FLOAT8, nulls);
        for (double d : v) {
            if (Double.isNaN(d)) {
                nul();
            } else if (single) {
                i32(4);
                i32(Float.floatToIntBits((float) d));
            } else {
                i32(8);
                i64(Double.doubleToLongBits(d));
            }
        }
    }

    private static boolean hasNull(byte[][] parts) {
        for (byte[] p : parts) {
            if (p == null) {
                return true;
            }
        }
        return false;
    }

    private void arrayHead(int count, int total, int oid, boolean nulls) {
        i32(count == 0 ? 12 : total);
        i32(count == 0 ? 0 : 1);                                // dimensions (an empty array has none)
        i32(nulls ? 1 : 0);
        i32(oid);
        if (count > 0) {
            i32(count);
            i32(1);                                            // lower bound
        }
    }

    // ---- the end

    /** Sends the rest, ends the copy and commits: the segment's rows are now in the table. Returns its descriptor (the log lists it later). */
    Segment finish() throws IOException {
        try {
            i16(-1);
            flush();
            copy.endCopy();
            lease.get().commit();
        } catch (SQLException e) {
            abort();
            throw new IOException("the segment " + tally.id() + " was not written: " + e.getMessage(), e);
        }
        close();
        return tally.finish();
    }

    /** Gives the segment up: nothing of its rows is kept (its registry row stays for the sweep). */
    void abort() {
        if (closed) {
            return;
        }
        try {
            if (copy.isActive()) {
                copy.cancelCopy();
            }
            lease.get().rollback();
        } catch (SQLException ignored) {
            // the connection is dropped by close()
        }
        close();
    }

    private void close() {
        if (!closed) {
            closed = true;
            lease.close();
        }
    }

    private void flush() throws IOException {
        if (n == rowStart) {                                    // no half row is sent
            send(n);
            n = 0;
            rowStart = 0;
            return;
        }
        int tail = n - rowStart;
        send(rowStart);
        System.arraycopy(buf, rowStart, buf, 0, tail);
        n = tail;
        rowStart = 0;
    }

    private void send(int upTo) throws IOException {
        try {
            if (upTo > 0) {
                copy.writeToCopy(buf, 0, upTo);
            }
        } catch (SQLException e) {
            abort();
            throw new IOException("the segment " + tally.id() + " was not written: " + e.getMessage(), e);
        }
    }

    // ---- bytes

    private void room(int more) {
        if (n + more > buf.length) {
            buf = java.util.Arrays.copyOf(buf, Math.max(buf.length * 2, n + more));
        }
    }

    private void put(byte[] b) {
        room(b.length);
        System.arraycopy(b, 0, buf, n, b.length);
        n += b.length;
    }

    private void i16(int v) {
        room(2);
        buf[n++] = (byte) (v >>> 8);
        buf[n++] = (byte) v;
    }

    private void i32(int v) {
        room(4);
        buf[n++] = (byte) (v >>> 24);
        buf[n++] = (byte) (v >>> 16);
        buf[n++] = (byte) (v >>> 8);
        buf[n++] = (byte) v;
    }

    private void i64(long v) {
        i32((int) (v >>> 32));
        i32((int) v);
    }
}
