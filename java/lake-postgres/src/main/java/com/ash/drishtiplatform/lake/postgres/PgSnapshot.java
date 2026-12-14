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

import com.ash.drishtiplatform.lake.io.read.Problems;
import com.ash.drishtiplatform.lake.read.ColumnAsk;
import com.ash.drishtiplatform.lake.read.ColumnBlock;
import com.ash.drishtiplatform.lake.read.DataFile;
import com.ash.drishtiplatform.lake.read.DayFiles;
import com.ash.drishtiplatform.lake.read.DocumentSink;
import com.ash.drishtiplatform.lake.read.FileFormat;
import com.ash.drishtiplatform.lake.read.IdMap;
import com.ash.drishtiplatform.lake.read.RowSink;
import com.ash.drishtiplatform.lake.read.TableSnapshot;
import com.ash.drishtiplatform.lake.read.VectorRequest;
import com.ash.drishtiplatform.lake.read.VectorSink;
import com.ash.drishtiplatform.lake.rows.IdText;
import com.ash.drishtiplatform.lake.rows.ListValues;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.Snapshot;
import com.ash.drishtiplatform.lake.spi.Column;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.Expr;
import com.ash.drishtiplatform.lake.spi.Row;
import com.ash.drishtiplatform.lake.spi.TableRef;
import java.io.IOException;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One version of a PostgreSQL table behind the read API. The version is a snapshot of the table's log, taken first: every read is then of
 * the segments that version lists ({@code business_date} and {@code _segment = ANY(live)}), never of the date alone, so rows of a load
 * that has not committed, of a segment a rewrite replaced or of a replaced date are never seen. A date's segments are in the log's order
 * (their file index in {@link #day}), and the newest copy of an id is the one in the latest segment, in its greatest {@code _row}; an
 * id written more than once is read only from that copy. Rows are streamed through a cursor, a segment at a time, so no read holds a date
 * in memory beyond what its answer is (the arrays of {@link #columns}, the ids of {@link #ids}). The columns are the log's, not the
 * database's: a column a load added and never committed exists in the table and is not read. Ids compare in {@code COLLATE "C"} (byte order).
 */
final class PgSnapshot implements TableSnapshot {

    /** Rows per round trip of a cursor holding only small values (ids, numbers, short texts). */
    private static final int FETCH = 5000;
    /** Rows per round trip when a document or a vector is read: a row may be kilobytes, so the batch stays small. */
    private static final int FETCH_WIDE = 100;

    private final PgLakeReader lake;
    private final String name;
    private final TableRef ref;
    private final String relation;
    private final Snapshot snap;
    private final Columns columns;
    private final Map<String, String> promoted;
    private final Set<String> vectors;
    private final Map<LocalDate, DayFiles> dayFiles = new ConcurrentHashMap<>();
    private final Map<LocalDate, Dead> shadows = new ConcurrentHashMap<>();

    PgSnapshot(PgLakeReader lake, String name, TableRef ref, Snapshot snap, Columns columns) {
        this.lake = lake;
        this.name = name;
        this.ref = ref;
        this.relation = PgNames.relation(ref);
        this.snap = snap;
        this.columns = columns;
        this.promoted = columns.promoted("id");
        this.vectors = columns.vectors();
    }

    private <T> T read(LocalDate date, Problems.Read<T> body) {
        return lake.problems.read(name, date, snap.version(), () -> {
            T out = body.run();
            held();
            return out;
        });
    }

    /**
     * Fails when a sweep has cut past this version while it was read: the sweep logs its cut before it deletes any row, so a check after
     * the read is exact, and a read of rows that were removed is never taken for an empty answer.
     */
    private void held() throws IOException {
        if (lake.store.log(ref).sweptThrough() > snap.version()) {
            throw new IOException(name + ": version " + snap.version() + " is no longer held: the sweep removed its rows (time travel reaches back the retention)");
        }
    }

    @Override
    public java.util.Optional<com.ash.drishtiplatform.lake.read.SqlRelation> sqlRelation() {
        return java.util.Optional.of(pushdown());
    }

    /** This version as one SQL relation ({@link PgPushdown}). */
    PgPushdown pushdown() {
        return pushdown(PgPushdown.MAX_LISTED);
    }

    /** As {@link #pushdown()}, listing at most {@code maxListed} shadowed rows (more: a window finds the newest copies). */
    PgPushdown pushdown(long maxListed) {
        Map<String, Set<Long>> dead = new java.util.HashMap<>();
        long listed = 0;
        try {
            for (LocalDate d : snap.dates()) {
                List<Segment> segs = snap.segments(d);
                if (!severalLoads(segs)) {
                    continue;                                     // one load: no id twice, nothing shadowed
                }
                for (Map.Entry<String, Set<Long>> e : shadow(d).rows().entrySet()) {
                    dead.computeIfAbsent(e.getKey(), k -> new java.util.HashSet<>()).addAll(e.getValue());
                    listed += e.getValue().size();
                }
            }
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new PgPushdown(lake.connect, table(), snap, columns, promoted, listed <= maxListed ? dead : null);
    }

    private String table() {
        return PgNames.q(lake.connect.schema(), relation);
    }

    // ---- the version

    @Override
    public long version() {
        return snap.version();
    }

    @Override
    public Instant committed() {
        return Instant.ofEpochMilli(snap.at());
    }

    @Override
    public long sequence() {
        return snap.version();
    }

    @Override
    public Columns columns() {
        return columns;
    }

    @Override
    public String idColumn() {
        return "id";
    }

    @Override
    public Map<String, String> promoted() {
        return promoted;
    }

    @Override
    public Set<String> vectorColumns() {
        return vectors;
    }

    @Override
    public boolean deletes() {
        return false;                                         // a delete is a log entry that removes segments: no row is marked deleted
    }

    @Override
    public NavigableSet<LocalDate> dates() {
        return Collections.unmodifiableNavigableSet(new TreeSet<>(snap.dates()));
    }

    /** One file per live segment, in the log's order: its rows and bytes as the writer counted them, its constant partition values. */
    @Override
    public Optional<DayFiles> day(LocalDate date) {
        List<Segment> segs = snap.segments(date);
        if (segs.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(dayFiles.computeIfAbsent(date, d -> {
            List<DataFile> files = new ArrayList<>(segs.size());
            for (Segment s : segs) {
                files.add(new DataFile("postgres://" + lake.connect.schema() + "/" + relation + "#" + s.id(), s.bytes(), FileFormat.ROWS, s.rows(), false,
                        partition(s), Map.of()));
            }
            return DayFiles.of(d, files);
        }));
    }

    /** A segment's constant partition values by column (the columns right after {@code doc}, one per value); null where the rows of the segment have none. */
    private Map<String, String> partition(Segment s) {
        Map<String, String> out = new LinkedHashMap<>();
        List<String> values = s.partition();
        for (int i = 0; i < values.size() && 3 + i < columns.size(); i++) {
            out.put(columns.get(3 + i).name(), values.get(i));
        }
        return out;
    }

    // ---- the queries

    /** A column's value as the read API gives it in a row ({@link Row}): a number as Double, a list as its elements, a NaN vector element as null. */
    private static Object cell(ResultSet r, int at, ColumnType type) throws SQLException {
        switch (type) {
            case DOUBLE -> {
                double v = r.getDouble(at);
                return r.wasNull() ? null : (Object) v;
            }
            case DATE -> {
                return r.getObject(at, LocalDate.class);
            }
            case STRING_LIST -> {
                Array a = r.getArray(at);
                return a == null ? null : new ArrayList<>(Arrays.asList((String[]) a.getArray()));
            }
            case DOUBLE_LIST -> {
                Array a = r.getArray(at);
                return a == null ? null : new ArrayList<>(Arrays.asList((Double[]) a.getArray()));
            }
            case FLOAT_LIST -> {
                Array a = r.getArray(at);
                if (a == null) {
                    return null;
                }
                List<Double> out = new ArrayList<>();
                for (Float f : (Float[]) a.getArray()) {
                    out.add(f == null ? null : (double) f);      // widened exactly
                }
                return out;
            }
            default -> {
                return r.getString(at);
            }
        }
    }

    /** A column's value as text, as the Parquet stores give it: a number keeps its digits, a list its JSON text. */
    @SuppressWarnings("unchecked")
    private static String text(Object v) {
        if (v == null) {
            return null;
        }
        if (v instanceof Double d) {
            return IdText.of(d);
        }
        if (v instanceof List<?> l) {
            return ListValues.json((List<Object>) l);
        }
        return v.toString();
    }

    /** Streams the rows of the segments {@code indices} (indices into the date's live segments, in this order) through {@code each}. */
    private interface Rows {
        void row(int segment, long rowNo, ResultSet r) throws SQLException, IOException;
    }

    /**
     * Runs {@code select} (the columns, already quoted) over each of the date's segments in {@code indices}, in the segment's row order
     * ({@code _row}, by the index on {@code (business_date, _segment, _row)}), one cursor at a time; {@code extra} is an added condition
     * with its {@code params}. The columns follow {@code _row} in the result (1-based: 1 is {@code _row}).
     */
    private void stream(LocalDate date, List<Integer> indices, String select, String extra, List<Object> params, int fetch, Rows each) throws IOException {
        List<Segment> segs = snap.segments(date);
        try (PgConnect.Lease l = lake.connect.lease()) {
            Connection c = l.get();
            c.setAutoCommit(false);
            try (PreparedStatement s = c.prepareStatement("SELECT " + PgNames.q(PgNames.ROW) + (select.isEmpty() ? "" : ", " + select) + " FROM " + table()
                    + " WHERE business_date = ? AND " + PgNames.q(PgNames.SEGMENT) + " = ?" + (extra == null ? "" : " AND " + extra) + " ORDER BY "
                    + PgNames.q(PgNames.ROW))) {
                s.setFetchSize(fetch);
                for (int i : indices) {
                    s.setObject(1, date);
                    s.setString(2, segs.get(i).id());
                    for (int p = 0; p < params.size(); p++) {
                        Object v = params.get(p);
                        if (v instanceof String[] a) {
                            s.setArray(3 + p, c.createArrayOf("text", a));
                        } else {
                            s.setObject(3 + p, v);
                        }
                    }
                    try (ResultSet r = s.executeQuery()) {
                        while (r.next()) {
                            each.row(i, r.getLong(1), r);
                        }
                    }
                }
            } finally {
                c.rollback();                                     // read only: nothing to keep, and the cursor's transaction ends here
            }
        } catch (SQLException e) {
            throw new IOException(name + " " + date + ": the rows could not be read: " + e.getMessage(), e);
        }
    }

    private List<Integer> all(LocalDate date) {
        List<Integer> out = new ArrayList<>();
        for (int i = 0; i < snap.segments(date).size(); i++) {
            out.add(i);
        }
        return out;
    }

    /** The rows of a date that readers do not see: older copies of an id (see {@link #dead}), by segment id and row ordinal; the segments' ids in order. */
    private record Dead(String[] segments, Map<String, Set<Long>> rows) {
        boolean live(int segment, long row) {
            if (rows.isEmpty()) {
                return true;
            }
            Set<Long> d = rows.get(segments[segment]);
            return d == null || !d.contains(row);
        }
    }

    /** Whether the segments come from more than one load (the only way a date holds an id twice). A segment without its loads counted counts as unknown: yes. */
    static boolean severalLoads(List<Segment> segs) {
        Set<String> loads = new java.util.HashSet<>();
        for (Segment s : segs) {
            if (s.loadRows().isEmpty()) {
                return true;
            }
            loads.addAll(s.loadRows().keySet());
            if (loads.size() > 1) {
                return true;
            }
        }
        return false;
    }

    private Dead shadow(LocalDate date) throws IOException {
        Dead d = shadows.get(date);
        if (d == null) {
            d = new Dead(snap.segments(date).stream().map(Segment::id).toArray(String[]::new), dead(date));
            shadows.put(date, d);
        }
        return d;
    }

    /**
     * The rows of the date that are not what a reader sees of an id held more than once: the copies of the newest load (the greatest
     * segment in the log's order, and in it the load of the id's last row) are kept, every row of it, as Delta keeps the whole of the winning
     * file; the rest are dead. A date written by one load has none (a load writes an id once), so no query is made for it.
     */
    private Map<String, Set<Long>> dead(LocalDate date) throws IOException {
        Map<String, Set<Long>> out = new HashMap<>();
        List<Segment> segs = snap.segments(date);
        if (!severalLoads(segs)) {
            return out;
        }
        String[] ids = segs.stream().map(Segment::id).toArray(String[]::new);
        try (PgConnect.Lease l = lake.connect.lease()) {
            Connection c = l.get();
            c.setAutoCommit(false);
            String seg = PgNames.q(PgNames.SEGMENT);
            String row = PgNames.q(PgNames.ROW);
            try (PreparedStatement p = c.prepareStatement("SELECT " + seg + ", " + row + " FROM (SELECT " + seg + ", " + row + ", array_position(?::text[], " + seg
                    + ") AS pos, _load_id, first_value(array_position(?::text[], " + seg + ")) OVER w AS wpos, first_value(_load_id) OVER w AS wload FROM " + table()
                    + " WHERE business_date = ? AND " + seg + " = ANY(?) WINDOW w AS (PARTITION BY id COLLATE \"C\" ORDER BY array_position(?::text[], " + seg + ") DESC, " + row
                    + " DESC)) x WHERE pos <> wpos OR _load_id IS DISTINCT FROM wload")) {
                Array order = c.createArrayOf("text", ids);
                p.setFetchSize(FETCH);
                p.setArray(1, order);
                p.setArray(2, order);
                p.setObject(3, date);
                p.setArray(4, order);
                p.setArray(5, order);
                try (ResultSet r = p.executeQuery()) {
                    while (r.next()) {
                        out.computeIfAbsent(r.getString(1), k -> new java.util.HashSet<>()).add(r.getLong(2));
                    }
                }
            } finally {
                c.rollback();
            }
        } catch (SQLException e) {
            throw new IOException(name + " " + date + ": the repeated ids could not be read: " + e.getMessage(), e);
        }
        return out;
    }

    // ---- the read API

    @Override
    public IdMap ids(LocalDate date) {
        return read(date, () -> {
            List<Segment> segs = snap.segments(date);
            if (segs.isEmpty()) {
                return IdMap.of(new String[0], new int[0]);
            }
            String[] seg = segs.stream().map(Segment::id).toArray(String[]::new);
            List<String> ids = new ArrayList<>((int) Math.min(Integer.MAX_VALUE - 8, snap.rows(date)));
            List<Integer> files = new ArrayList<>(ids.size());
            try (PgConnect.Lease l = lake.connect.lease()) {
                Connection c = l.get();
                c.setAutoCommit(false);
                try (PreparedStatement p = c.prepareStatement("SELECT DISTINCT ON (id COLLATE \"C\") id, array_position(?::text[], " + PgNames.q(PgNames.SEGMENT)
                        + ") - 1 AS pos FROM " + table() + " WHERE business_date = ? AND " + PgNames.q(PgNames.SEGMENT) + " = ANY(?) ORDER BY id COLLATE \"C\", pos DESC, "
                        + PgNames.q(PgNames.ROW) + " DESC")) {
                    Array order = c.createArrayOf("text", seg);
                    held(c, date, order, segs);
                    p.setFetchSize(FETCH);
                    p.setArray(1, order);
                    p.setObject(2, date);
                    p.setArray(3, order);
                    try (ResultSet r = p.executeQuery()) {
                        while (r.next()) {
                            ids.add(r.getString(1));
                            files.add(r.getInt(2));
                        }
                    }
                } finally {
                    c.rollback();
                }
            }
            int[] f = new int[files.size()];
            for (int i = 0; i < f.length; i++) {
                f[i] = files.get(i);
            }
            return IdMap.of(ids.toArray(new String[0]), f);
        });
    }

    /**
     * Fails when the table holds fewer rows for the date's live segments than the log counted (a partition detached or rows deleted behind
     * the log's back): such a date is reported, never read as a shorter one.
     */
    private void held(Connection c, LocalDate date, Array order, List<Segment> segs) throws SQLException, IOException {
        held();                                   // a sweep took the rows: that is the answer, not damage
        long expected = 0;
        for (Segment s : segs) {
            expected += s.rows();
        }
        try (PreparedStatement p = c.prepareStatement("SELECT count(*) FROM " + table() + " WHERE business_date = ? AND " + PgNames.q(PgNames.SEGMENT) + " = ANY(?)")) {
            p.setObject(1, date);
            p.setArray(2, order);
            try (ResultSet r = p.executeQuery()) {
                r.next();
                if (r.getLong(1) != expected) {
                    throw new IOException(name + " " + date + ": the table holds " + r.getLong(1) + " rows of the segments the log lists, which counted " + expected
                            + " (rows were removed outside the lake)");
                }
            }
        }
    }

    /** A document by id in one file of the date: the last copy of the id in that segment. */
    @Override
    public Optional<String> document(LocalDate date, int file, String id) {
        return read(date, () -> {
            List<Segment> segs = snap.segments(date);
            if (file < 0 || file >= segs.size()) {
                return Optional.<String>empty();
            }
            try (PgConnect.Lease l = lake.connect.lease(); PreparedStatement p = l.get().prepareStatement("SELECT doc FROM " + table()
                    + " WHERE business_date = ? AND " + PgNames.q(PgNames.SEGMENT) + " = ? AND id COLLATE \"C\" = ? ORDER BY " + PgNames.q(PgNames.ROW) + " DESC LIMIT 1")) {
                p.setObject(1, date);
                p.setString(2, segs.get(file).id());
                p.setString(3, id);
                try (ResultSet r = p.executeQuery()) {
                    return r.next() ? Optional.ofNullable(r.getString(1)) : Optional.<String>empty();
                }
            } catch (SQLException e) {
                throw new IOException(name + " " + date + ": " + id + " could not be read: " + e.getMessage(), e);
            }
        });
    }

    @Override
    public void documents(LocalDate date, DocumentSink callerSink) {
        DocumentSink sink = Problems.caller(callerSink);        // the caller's refusal stays its own, never a read problem
        read(date, () -> {
            Dead shadow = shadow(date);
            stream(date, all(date), "id, doc", null, List.of(), FETCH_WIDE, (seg, row, r) -> {
                String id = r.getString(2);
                if (id != null && shadow.live(seg, row)) {
                    sink.document(id, r.getString(3));
                }
            });
            return null;
        });
    }

    @Override
    public ColumnBlock columns(LocalDate date, List<ColumnAsk> asks) {
        return read(date, () -> {
            Dead shadow = shadow(date);
            int[] at = new int[asks.size()];
            StringBuilder select = new StringBuilder("id");
            List<ColumnType> types = new ArrayList<>();
            for (int i = 0; i < at.length; i++) {
                int ci = columns.indexOf(asks.get(i).column());
                at[i] = ci;
                types.add(ci < 0 ? null : columns.get(ci).type());
                if (ci >= 0) {
                    select.append(", ").append(PgNames.q(asks.get(i).column()));
                }
            }
            List<String> ids = new ArrayList<>();
            double[][] nums = new double[asks.size()][];
            String[][] strs = new String[asks.size()][];
            for (int c = 0; c < nums.length; c++) {
                if (asks.get(c).numeric()) {
                    nums[c] = new double[1024];
                } else {
                    strs[c] = new String[1024];
                }
            }
            Map<String, String>[] pools = new Map[asks.size()];
            for (int c = 0; c < pools.length; c++) {
                pools[c] = new HashMap<>();
            }
            stream(date, all(date), select.toString(), null, List.of(), FETCH, (seg, row, r) -> {
                String id = r.getString(2);
                if (id == null || !shadow.live(seg, row)) {
                    return;
                }
                int n = ids.size();
                ids.add(id);
                int col = 3;
                for (int i = 0; i < at.length; i++) {
                    Object v = at[i] < 0 ? null : cell(r, col++, types.get(i));
                    if (nums[i] != null) {
                        if (n == nums[i].length) {
                            nums[i] = Arrays.copyOf(nums[i], n * 2);
                        }
                        nums[i][n] = v instanceof Double d ? d : Double.NaN;
                    } else {
                        if (n == strs[i].length) {
                            strs[i] = Arrays.copyOf(strs[i], n * 2);
                        }
                        String t = text(v);
                        strs[i][n] = t == null || pools[i].size() > 200_000 ? t : pools[i].computeIfAbsent(t, x -> x);      // repeated texts share one String
                    }
                }
            });
            Map<String, double[]> numbers = new LinkedHashMap<>();
            Map<String, String[]> texts = new LinkedHashMap<>();
            for (int c = 0; c < asks.size(); c++) {
                ColumnAsk a = asks.get(c);
                if (nums[c] != null) {
                    numbers.put(a.path(), Arrays.copyOf(nums[c], ids.size()));
                } else {
                    texts.put(a.path(), Arrays.copyOf(strs[c], ids.size()));
                }
            }
            return new ColumnBlock(ids.toArray(new String[0]), numbers, texts);
        });
    }

    /** A vector column's elements into {@code buf} (a null element NaN), the length; -1 for a null vector. */
    private static int vector(ResultSet r, int at, boolean single, double[][] buf) throws SQLException {
        Array a = r.getArray(at);
        if (a == null) {
            return -1;
        }
        Object[] items = (Object[]) a.getArray();
        if (items.length > buf[0].length) {
            buf[0] = new double[Math.max(items.length, buf[0].length * 2)];
        }
        for (int i = 0; i < items.length; i++) {
            buf[0][i] = items[i] == null ? Double.NaN : ((Number) items[i]).doubleValue();       // a real widened to double exactly
        }
        return items.length;
    }

    @Override
    public void vectors(VectorRequest request, VectorSink callerSink) {
        VectorSink sink = Problems.caller(callerSink);          // the caller's refusal stays its own, never a read problem
        LocalDate date = request.date();
        read(date, () -> {
            Optional<DayFiles> day = day(date);
            int vi = columns.indexOf(request.column());
            if (day.isEmpty() || vi < 0) {
                return null;
            }
            boolean single = columns.get(vi).type() == ColumnType.FLOAT_LIST;
            List<Integer> kept = new ArrayList<>();
            for (int i = 0; i < day.get().files().size(); i++) {
                if (request.keep().test(day.get().files().get(i))) {
                    kept.add(i);
                }
            }
            Dead shadow = shadow(date);
            StringBuilder select = new StringBuilder("id, " + PgNames.q(request.column()));
            List<ColumnType> types = new ArrayList<>();
            for (String t : request.texts()) {
                int ci = columns.indexOf(t);
                types.add(ci < 0 ? null : columns.get(ci).type());
                select.append(", ").append(ci < 0 ? "NULL" : PgNames.q(t));
            }
            double[][] buf = {new double[512]};
            String[] texts = new String[request.texts().size()];
            stream(date, kept, select.toString(), null, List.of(), FETCH_WIDE, (seg, row, r) -> {
                String id = r.getString(2);
                if (id == null || !shadow.live(seg, row)) {
                    return;
                }
                int len = vector(r, 3, single, buf);
                for (int i = 0; i < texts.length; i++) {
                    texts[i] = types.get(i) == null ? null : text(cell(r, 4 + i, types.get(i)));
                }
                sink.row(id, buf[0], len, texts);
            });
            return null;
        });
    }

    @Override
    public Map<String, Map<String, double[]>> vectorsOf(LocalDate date, int file, Set<String> ids, List<String> cols) {
        return read(date, () -> {
            Map<String, Map<String, double[]>> out = new HashMap<>();
            List<Segment> segs = snap.segments(date);
            if (file < 0 || file >= segs.size() || ids.isEmpty() || cols.isEmpty()) {
                return out;
            }
            List<String> have = new ArrayList<>();
            List<Boolean> single = new ArrayList<>();
            for (String c : cols) {
                int ci = columns.indexOf(c);
                if (ci >= 0 && columns.get(ci).type().vector()) {
                    have.add(c);
                    single.add(columns.get(ci).type() == ColumnType.FLOAT_LIST);
                }
            }
            if (have.isEmpty()) {
                return out;
            }
            StringBuilder select = new StringBuilder("id");
            have.forEach(c -> select.append(", ").append(PgNames.q(c)));
            double[][] buf = {new double[512]};
            List<String> wanted = new ArrayList<>(ids);
            try (PgConnect.Lease l = lake.connect.lease()) {
                for (int from = 0; from < wanted.size(); from += FETCH) {
                    List<String> chunk = wanted.subList(from, Math.min(wanted.size(), from + FETCH));
                    try (PreparedStatement p = l.get().prepareStatement("SELECT " + select + " FROM " + table() + " WHERE business_date = ? AND "
                            + PgNames.q(PgNames.SEGMENT) + " = ? AND id COLLATE \"C\" = ANY(?) ORDER BY " + PgNames.q(PgNames.ROW))) {     // the last copy of an id wins
                        p.setObject(1, date);
                        p.setString(2, segs.get(file).id());
                        p.setArray(3, l.get().createArrayOf("text", chunk.toArray()));
                        try (ResultSet r = p.executeQuery()) {
                            while (r.next()) {
                                Map<String, double[]> vs = new LinkedHashMap<>();
                                for (int i = 0; i < have.size(); i++) {
                                    int len = vector(r, 2 + i, single.get(i), buf);
                                    if (len >= 0) {
                                        vs.put(have.get(i), Arrays.copyOf(buf[0], len));
                                    }
                                }
                                out.put(r.getString(1), vs);
                            }
                        }
                    }
                }
            } catch (SQLException e) {
                throw new IOException(name + " " + date + ": vectors could not be read: " + e.getMessage(), e);
            }
            return out;
        });
    }

    @Override
    public void scanFile(LocalDate date, int file, List<String> wanted, Expr where, RowSink callerSink) {
        scan(date, file, wanted, where, callerSink, true);
    }

    /** The rows of the date a reader does not see ({@link #dead}), by segment id and row ordinal: a relayout leaves them out. */
    Map<String, Set<Long>> olderCopies(LocalDate date) throws IOException {
        return read(date, () -> shadow(date).rows());
    }

    /** What the retention asks of each row the version's segments hold. */
    interface Ages {
        void age(String segmentId, long row, Instant age);
    }

    /**
     * The age {@code retention} gives every row of the date's live segments (each copy of an id: what the table holds), streamed: from the
     * promoted column it names, else the document, as the other stores do ({@link com.ash.drishtiplatform.lake.common.RowRetention#ageOfRow}).
     */
    void ages(LocalDate date, com.ash.drishtiplatform.lake.common.RowRetention retention, Instant fallback, Ages out) throws IOException {
        read(date, () -> {
            String on = retention.byArrival() ? com.ash.drishtiplatform.lake.common.RowRetention.ARRIVED : retention.on();
            int ci = columns.indexOf(on);
            ColumnType type = ci < 0 ? null : columns.get(ci).type();
            String select = "doc" + (ci < 0 ? "" : ", " + PgNames.q(on));
            List<Segment> segs = snap.segments(date);
            stream(date, all(date), select, null, List.of(), FETCH_WIDE, (seg, row, r) -> {
                Object v = ci < 0 ? null : cell(r, 3, type);
                out.age(segs.get(seg).id(), row, retention.ageOfRow(r.getString(2), n -> n.equals(on) ? v : null, fallback));
            });
            return null;
        });
    }

    /** Every row of the segment, shadowed copies of an id included: what the table holds in the version's segments (a dump, a check), not what a reader sees. */
    void copies(LocalDate date, int file, List<String> wanted, RowSink sink) {
        scan(date, file, wanted, Expr.TRUE, sink, false);
    }

    private void scan(LocalDate date, int file, List<String> wanted, Expr where, RowSink callerSink, boolean newestOnly) {
        RowSink sink = Problems.caller(callerSink);             // the caller's refusal stays its own, never a read problem
        read(date, () -> {
            if (file < 0 || file >= snap.segments(date).size()) {
                return null;
            }
            int[] pick = new int[wanted.size()];
            for (int i = 0; i < pick.length; i++) {
                pick[i] = columns.indexOf(wanted.get(i));
                if (pick[i] < 0) {
                    throw new IllegalArgumentException("no column " + wanted.get(i) + " in " + name + " (it has " + columns.names() + ")");
                }
            }
            Set<String> need = new LinkedHashSet<>(wanted);               // the columns the answer and the filter need; the others stay null
            need.add("id");
            need.addAll(PgFilter.columns(where));
            List<Integer> fetch = new ArrayList<>();
            boolean wide = false;
            StringBuilder select = new StringBuilder();
            for (int i = 0; i < columns.size(); i++) {
                if (need.contains(columns.get(i).name())) {
                    fetch.add(i);
                    wide |= columns.get(i).type().vector();
                    select.append(select.length() == 0 ? "" : ", ").append(PgNames.q(columns.get(i).name()));
                }
            }
            List<Object> params = new ArrayList<>();
            String pushed = PgFilter.sql(where, columns, params);
            Dead shadow = newestOnly ? shadow(date) : new Dead(new String[0], Map.of());
            int idAt = columns.indexOf("id");
            Object[] out = new Object[pick.length];
            stream(date, List.of(file), select.toString(), pushed, params, wide ? FETCH_WIDE : FETCH, (seg, rowNo, r) -> {
                Object[] v = new Object[columns.size()];
                for (int k = 0; k < fetch.size(); k++) {
                    v[fetch.get(k)] = cell(r, 2 + k, columns.get(fetch.get(k)).type());
                }
                if (!shadow.live(seg, rowNo) || !where.test(new Row(columns, v))) {
                    return;
                }
                for (int k = 0; k < pick.length; k++) {
                    out[k] = v[pick[k]];
                }
                sink.row(out);
            });
            return null;
        });
    }
}
