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
package com.ash.drishtiplatform.lake.aerospike;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.WritePolicy;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.SegmentPlan;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * One segment being written: a record per row, key {@code <segment>|<row>}, the columns in positional bins {@code c<i>} (the position in the
 * table's schema; the business date is the segment's, never a bin), sent in batches. Before the rows of a batch go out, the directory
 * records that list their ids ({@code <segment>|#<n>}: the ids of up to {@link AsNames#DIRECTORY_IDS} rows in row order) are written, so the
 * rows of a segment that stopped half way are always known to its sweep; the registry record ({@code _lake_segments}) is written before the
 * first row. A row too big for a record is refused in words before any of it is sent. Rows of a segment are only listed by the log once its
 * load commits, so a reader never sees a segment that is still being written.
 */
final class AsSegment {

    /** Rows in one batch write, and the most record bytes in one. */
    /** The server answers DEVICE_OVERLOAD when its write queue is full (the client writes faster than the device): the client waits and sends again. */
    private static final long OVERLOAD_PATIENCE_NANOS = 120_000_000_000L;
    private static final long OVERLOAD_FIRST_PAUSE_MS = 50;
    private static final long OVERLOAD_MAX_PAUSE_MS = 2_000;
    private static final int BATCH_ROWS = 500;
    private static final long BATCH_BYTES = 8_000_000;
    /** What a record costs beyond its bins (key digest, header, bin names), as an allowance. */
    private static final int RECORD_OVERHEAD = 64;

    private static final class Chunk {
        final int index;
        final long first;
        final List<String> ids = new ArrayList<>();
        long idBytes;
        boolean dirty;

        Chunk(int index, long first) {
            this.index = index;
            this.first = first;
        }
    }

    private final AsConnect connect;
    private final IAerospikeClient client;
    private final String ns;
    private final String set;
    private final SegmentPlan.Tally tally;
    private final long maxRowBytes;
    private final List<Chunk> chunks = new ArrayList<>();
    private final List<BatchRecord> pending = new ArrayList<>();
    private long pendingBytes;
    private long rows;
    private boolean done;

    AsSegment(AsConnect connect, String set, String tbl, SegmentPlan.Tally tally) throws IOException {
        this.connect = connect;
        this.client = connect.client();
        this.ns = connect.namespace();
        this.set = set;
        this.tally = tally;
        this.maxRowBytes = connect.settings().maxRowBytes();
        try {
            client.put(null, new Key(ns, AsNames.SEGMENTS, tbl + "|" + tally.id()), new Bin("t", tbl), new Bin("id", tally.id()),
                    new Bin("at", System.currentTimeMillis()));
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the segment " + tally.id() + " could not be registered: " + e.getMessage(), e);
        }
    }

    String path() {
        return "aerospike://" + ns + "/" + set + "#" + tally.id();
    }

    /** Bytes written so far, as the writer counts them (what a segment is cut by). */
    long length() {
        return tally.bytes();
    }

    /**
     * Adds a row: {@code cells} by column position (a String, a Double, a list of Strings or a list of Doubles; null: no value), its id (position 0)
     * included. {@code load} is its load id (null for none), {@code slice} the values of the columns a replace may slice by.
     */
    void row(String id, Object[] cells, String load, Map<String, String> slice) throws IOException {
        long size = RECORD_OVERHEAD;
        List<Bin> bins = new ArrayList<>(cells.length);
        for (int i = 0; i < cells.length; i++) {
            Object v = cells[i];
            if (v == null || i == 1) {
                continue;
            }
            size += RECORD_OVERHEAD / 4 + sizeOf(v);
            bins.add(v instanceof List<?> l ? new Bin(AsNames.bin(i), l) : v instanceof Double d ? new Bin(AsNames.bin(i), d.doubleValue()) : new Bin(AsNames.bin(i), (String) v));
        }
        if (size > maxRowBytes) {
            throw new IllegalArgumentException("row " + id + " is about " + size + " bytes, more than the " + maxRowBytes + " an Aerospike record of this lake may hold "
                    + "(database.max-row-bytes, and the namespace's write-block-size): the row was not written");
        }
        Chunk chunk = chunks.isEmpty() ? null : chunks.get(chunks.size() - 1);
        long idBytes = id.getBytes(StandardCharsets.UTF_8).length + 8L;
        if (chunk == null || chunk.ids.size() >= AsNames.DIRECTORY_IDS || chunk.idBytes + idBytes > AsNames.DIRECTORY_BYTES) {
            chunk = new Chunk(chunks.size(), rows);
            chunks.add(chunk);
        }
        chunk.ids.add(id);
        chunk.idBytes += idBytes;
        chunk.dirty = true;
        Operation[] ops = new Operation[bins.size()];
        for (int i = 0; i < ops.length; i++) {
            ops[i] = Operation.put(bins.get(i));
        }
        pending.add(new BatchWrite(new Key(ns, set, AsNames.row(tally.id(), rows)), ops));
        pendingBytes += size;
        rows++;
        tally.add(load, size, slice);
        if (pending.size() >= BATCH_ROWS || pendingBytes >= BATCH_BYTES) {
            flush();
        }
    }

    private static long sizeOf(Object v) {
        if (v instanceof String s) {
            return s.getBytes(StandardCharsets.UTF_8).length;
        }
        if (v instanceof List<?> l) {
            long n = 8;
            for (Object o : l) {
                n += o instanceof String s ? s.getBytes(StandardCharsets.UTF_8).length + 4 : 9;
            }
            return n;
        }
        return 8;
    }

    /** Writes the directory records that changed, then the rows of the batch. */
    private void flush() throws IOException {
        if (pending.isEmpty()) {
            return;
        }
        try {
            WritePolicy wp = new WritePolicy(client.getWritePolicyDefault());
            for (Chunk c : chunks) {
                if (c.dirty) {
                    putDirectory(wp, c);
                    c.dirty = false;
                }
            }
            List<BatchRecord> todo = pending;
            long until = System.nanoTime() + OVERLOAD_PATIENCE_NANOS;
            long pause = OVERLOAD_FIRST_PAUSE_MS;
            while (true) {
                boolean ok = client.operate(new BatchPolicy(client.getBatchPolicyDefault()), todo);
                if (ok) {
                    break;
                }
                List<BatchRecord> again = overloaded(todo, tally.id());
                if (again.isEmpty()) {
                    break;
                }
                if (System.nanoTime() > until) {
                    throw new IOException("the segment " + tally.id() + " was not written: the server's write queue stayed full ("
                            + com.aerospike.client.ResultCode.getResultString(com.aerospike.client.ResultCode.DEVICE_OVERLOAD) + ", record " + again.get(0).key.userKey + ")");
                }
                try {
                    Thread.sleep(pause);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IOException("the segment " + tally.id() + " was not written: interrupted while the server's write queue was full", ie);
                }
                pause = Math.min(pause * 2, OVERLOAD_MAX_PAUSE_MS);
                todo = again;
            }
        } catch (AerospikeException e) {
            throw new IOException("the segment " + tally.id() + " was not written: " + e.getMessage(), e);
        }
        pending.clear();
        pendingBytes = 0;
    }

    /**
     * The writes of a batch the server refused only because its write queue was full (DEVICE_OVERLOAD), as fresh writes to send again; any other
     * failed write is an error.
     */
    static List<BatchRecord> overloaded(List<BatchRecord> sent, String segment) throws IOException {
        List<BatchRecord> again = new ArrayList<>();
        for (BatchRecord r : sent) {
            if (r.resultCode == com.aerospike.client.ResultCode.DEVICE_OVERLOAD && r instanceof BatchWrite w) {
                again.add(new BatchWrite(w.key, w.ops));          // a put overwrites: sending it again is idempotent
            } else if (r.resultCode != com.aerospike.client.ResultCode.OK) {
                throw new IOException("the segment " + segment + " was not written: " + com.aerospike.client.ResultCode.getResultString(r.resultCode)
                        + " (record " + r.key.userKey + ")");
            }
        }
        return again;
    }

    /** One directory record, sent again while the server's write queue is full (the put overwrites: it is idempotent). */
    private void putDirectory(WritePolicy wp, Chunk c) {
        long until = System.nanoTime() + OVERLOAD_PATIENCE_NANOS;
        long pause = OVERLOAD_FIRST_PAUSE_MS;
        while (true) {
            try {
                client.put(wp, new Key(ns, set, AsNames.directory(tally.id(), c.index)), new Bin("first", c.first), new Bin("ids", c.ids));
                return;
            } catch (AerospikeException e) {
                if (e.getResultCode() != com.aerospike.client.ResultCode.DEVICE_OVERLOAD || System.nanoTime() > until) {
                    throw e;
                }
            }
            try {
                Thread.sleep(pause);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new AerospikeException("interrupted while the server's write queue was full", ie);
            }
            pause = Math.min(pause * 2, OVERLOAD_MAX_PAUSE_MS);
        }
    }

    /** Sends the rest: the segment's rows are now in the namespace. Returns its descriptor (the log lists it later). */
    Segment finish() throws IOException {
        flush();
        done = true;
        return tally.finish();
    }

    /** Gives the segment up: what was sent stays for the sweep (the registry and directory records name it). */
    void abort() {
        if (!done) {
            pending.clear();
            done = true;
        }
    }
}
