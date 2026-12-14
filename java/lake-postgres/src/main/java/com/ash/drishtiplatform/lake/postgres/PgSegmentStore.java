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
import com.ash.drishtiplatform.lake.rowstore.SegmentStore;
import java.io.IOException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The rows of one table as the shared maintenance reaches them ({@link SegmentStore}): a segment written again from others (compact, sort,
 * an undo of a load that shares a segment with others), a dead segment's rows deleted, and the segments the registry lists. A rewrite reads
 * the source rows through a server-side cursor and streams them into new segments with the same COPY path a load uses, so its memory is
 * the cursor's fetch size and one buffer, never the date.
 */
final class PgSegmentStore implements SegmentStore {

    private static final int FETCH = 5000;

    private final PgConnect connect;
    private final String key;
    private final String relation;

    PgSegmentStore(PgConnect connect, String key, String relation) {
        this.connect = connect;
        this.key = key;
        this.relation = relation;
    }

    @Override
    public List<Segment> rewrite(Supplier<String> ids, List<Segment> from, Predicate<String> keepLoad, boolean sorted, long targetBytes,
            java.util.function.BiPredicate<String, Long> keepRow) throws IOException {
        if (from.isEmpty()) {
            return List.of();
        }
        Segment first = from.get(0);
        LocalDate date = first.date();
        Map<String, String> physical = PgTables.physical(connect, relation);
        List<String> columns = new ArrayList<>(physical.keySet());
        Set<String> sliceColumns = new LinkedHashSet<>();
        from.forEach(s -> sliceColumns.addAll(s.slice().keySet()));
        List<String> ranked = from.stream().map(Segment::id).toList();
        StringBuilder sql = new StringBuilder("SELECT ");
        columns.forEach(c -> sql.append(PgNames.q(c)).append(", "));
        sql.append("array_position(?::text[], ").append(PgNames.q(PgNames.SEGMENT)).append(") AS _pos, ").append(PgNames.q(PgNames.SEGMENT)).append(" AS _seg, ").append(PgNames.q(PgNames.ROW)).append(" AS _rowno FROM ")
                .append(PgNames.q(connect.schema(), relation)).append(" WHERE business_date = ? AND ").append(PgNames.q(PgNames.SEGMENT)).append(" = ANY(?)")
                .append(" ORDER BY ").append(sorted ? "id COLLATE \"C\", " : "").append("_pos, ").append(PgNames.q(PgNames.ROW));
        List<Segment> out = new ArrayList<>();
        int loadAt = columns.indexOf("_load_id");
        PgCopySegment sink = null;
        try (PgConnect.Lease read = connect.lease(); PreparedStatement s = read.get().prepareStatement(sql.toString())) {
            Connection c = read.get();
            c.setAutoCommit(false);                              // a cursor needs a transaction
            s.setFetchSize(FETCH);
            Array order = c.createArrayOf("text", ranked.toArray());
            s.setArray(1, order);
            s.setObject(2, date);
            s.setArray(3, order);
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    String load = null;
                    if (loadAt >= 0) {
                        load = r.getString(loadAt + 1);
                    }
                    if (!keepLoad.test(load == null ? "" : load) || !keepRow.test(r.getString(columns.size() + 2), r.getLong(columns.size() + 3))) {
                        continue;
                    }
                    if (sink == null) {
                        sink = new PgCopySegment(connect, key, relation, columns, new SegmentPlan.Tally(date, first.partition().toArray(new String[0]), ids.get()));
                    }
                    sink.startRow();
                    Map<String, String> slice = new LinkedHashMap<>();
                    for (int i = 0; i < columns.size(); i++) {
                        String col = columns.get(i);
                        copyField(sink, r, i + 1, physical.get(col));
                        if (sliceColumns.contains(col) && r.getString(i + 1) != null) {
                            slice.put(col, r.getString(i + 1));
                        }
                    }
                    sink.endRow(load, slice);
                    if (sink.length() >= targetBytes) {
                        out.add(sink.finish());
                        sink = null;
                    }
                }
            }
            if (sink != null) {
                out.add(sink.finish());
                sink = null;
            }
            return out;
        } catch (SQLException e) {
            throw new IOException(key + ": a segment could not be written again: " + e.getMessage(), e);
        } finally {
            if (sink != null) {
                sink.abort();
            }
        }
    }

    private static void copyField(PgCopySegment sink, ResultSet r, int at, String udt) throws SQLException {
        switch (udt) {
            case "float8" -> {
                double v = r.getDouble(at);
                sink.float8(r.wasNull() ? null : v);
            }
            case "date" -> {
                LocalDate d = r.getObject(at, LocalDate.class);
                if (d == null) {
                    sink.nul();
                } else {
                    sink.date(d);
                }
            }
            case "_text" -> {
                Array a = r.getArray(at);
                sink.textArray(a == null ? null : java.util.Arrays.asList((String[]) a.getArray()));
            }
            case "_float8" -> {
                Array a = r.getArray(at);
                sink.vector(a == null ? null : vector((Double[]) a.getArray()), false);
            }
            case "_float4" -> {
                Array a = r.getArray(at);
                sink.vector(a == null ? null : vector((Float[]) a.getArray()), true);
            }
            default -> sink.text(r.getString(at));
        }
    }

    private static double[] vector(Number[] v) {
        double[] out = new double[v.length];
        for (int i = 0; i < out.length; i++) {
            out[i] = v[i] == null ? Double.NaN : v[i].doubleValue();
        }
        return out;
    }

    @Override
    public void drop(Segment segment) throws IOException {
        dropOrphan(segment.id());
    }

    @Override
    public void dropOrphan(String id) throws IOException {
        LocalDate date = dateOf(id);
        try (PgConnect.Lease l = connect.lease()) {
            Connection c = l.get();
            c.setAutoCommit(false);
            if (date != null) {
                try (PreparedStatement s = c.prepareStatement("DELETE FROM " + PgNames.q(connect.schema(), relation) + " WHERE business_date = ? AND "
                        + PgNames.q(PgNames.SEGMENT) + " = ?")) {
                    s.setObject(1, date);
                    s.setString(2, id);
                    s.executeUpdate();
                } catch (SQLException e) {
                    if (!"42P01".equals(e.getSQLState())) {      // the table is not there: no rows to delete
                        throw e;
                    }
                    c.rollback();
                }
            }
            try (PreparedStatement s = c.prepareStatement("DELETE FROM " + PgNames.q(connect.schema(), PgNames.SEGMENTS) + " WHERE tbl = ? AND id = ?")) {
                s.setString(1, key);
                s.setString(2, id);
                s.executeUpdate();
            }
            c.commit();
        } catch (SQLException e) {
            throw new IOException(key + ": the rows of segment " + id + " were not deleted: " + e.getMessage(), e);
        }
    }

    /** The business date a segment id starts with ({@link SegmentPlan#newId}), or null for an id of no such form. */
    private static LocalDate dateOf(String id) {
        try {
            return LocalDate.parse(id.substring(0, 8), java.time.format.DateTimeFormatter.BASIC_ISO_DATE);
        } catch (RuntimeException e) {
            return null;
        }
    }

    @Override
    public Map<String, Instant> listSegments() throws IOException {
        Map<String, Instant> out = new LinkedHashMap<>();
        try (PgConnect.Lease l = connect.lease(); PreparedStatement s = l.get().prepareStatement(
                "SELECT id, written_at FROM " + PgNames.q(connect.schema(), PgNames.SEGMENTS) + " WHERE tbl = ? ORDER BY id")) {
            s.setString(1, key);
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    out.put(r.getString(1), r.getTimestamp(2).toInstant());
                }
            }
        } catch (SQLException e) {
            throw new IOException(key + ": the segment registry is not readable: " + e.getMessage(), e);
        }
        return out;
    }
}
