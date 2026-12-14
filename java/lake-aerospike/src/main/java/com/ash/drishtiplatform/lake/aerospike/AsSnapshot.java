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
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.policy.BatchPolicy;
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
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.Expr;
import com.ash.drishtiplatform.lake.spi.Row;
import com.ash.drishtiplatform.lake.spi.TableRef;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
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
 * One version of an Aerospike table behind the read API. The version is a snapshot of the table's log, taken first: every read is of the
 * segments that version lists, found through their directory records (the ids of a segment's rows, in row order) and the rows' own keys, never
 * by a scan of the set, so rows of a load that has not committed, of a segment a rewrite replaced or of a replaced date are never seen. A
 * date's segments are in the log's order (their file index in {@link #day}), and the newest copy of an id is the one in the latest segment, in
 * its greatest row; an id written by more than one load is read only from the newest load's copies (every row of that load, as Delta keeps the whole
 * of the winning file), and an id repeated inside one load is read as often as it was written. Reads are bounded: a directory record (at most
 * a few thousand ids) and one batch of rows at a time, so a date is never in memory beyond what the answer is (the ids of {@link #ids}, the arrays
 * of {@link #columns}). The columns are the log's, not the namespace's: a bin a load added and never committed is not read. Ids compare by
 * their UTF-8 bytes (code point order), as the other stores', and a filter is tested here on every row, never pushed (a row is a record fetched by
 * its key: there is nothing for a server-side filter to skip).
 */
final class AsSnapshot implements TableSnapshot {

    /** Rows per batch get holding only small values (numbers, short texts): at most 500 keys a batch. */
    private static final int FETCH = 500;
    /** Rows per batch get when a document or a vector is read: a row may be kilobytes, so the batch stays small. */
    private static final int FETCH_WIDE = 100;
    /** The most ids the per-segment id indexes of {@link #document} keep, all segments together. */
    private static final long INDEX_IDS = 400_000;

    private final AsLakeReader lake;
    private final String name;
    private final TableRef ref;
    private final String set;
    private final Snapshot snap;
    private final Columns columns;
    private final Map<String, String> promoted;
    private final Set<String> vectors;
    private final Map<LocalDate, DayFiles> dayFiles = new ConcurrentHashMap<>();
    private final Map<LocalDate, Dead> shadows = new ConcurrentHashMap<>();
    private final LinkedHashMap<String, Map<String, Long>> indexes = new LinkedHashMap<>(16, 0.75f, true);
    private long indexed;

    AsSnapshot(AsLakeReader lake, String name, TableRef ref, Snapshot snap, Columns columns) {
        this.lake = lake;
        this.name = name;
        this.ref = ref;
        this.set = AsNames.set(ref);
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
     * Fails when a sweep has cut past this version while it was read: the sweep logs its cut before it deletes any record, so a check after
     * the read is exact, and a read of records that were removed is never taken for an empty answer.
     */
    private void held() throws IOException {
        if (lake.store.log(ref).sweptThrough() > snap.version()) {
            throw new IOException(name + ": version " + snap.version() + " is no longer held: the sweep removed its rows (time travel reaches back the retention)");
        }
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
                files.add(new DataFile("aerospike://" + lake.connect.namespace() + "/" + set + "#" + s.id(), s.bytes(), FileFormat.ROWS, s.rows(), false,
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

    // ---- cells

    /** A column's value as the read API gives it in a row ({@link Row}): a number as Double, a list as its elements (a number in it as Double). */
    private Object cell(Record r, int ci, LocalDate date) {
        if (ci == 1) {
            return date;                                      // business_date is the segment's, not stored in the record
        }
        Object v = r == null ? null : r.getValue(AsNames.bin(ci));
        if (v == null) {
            return null;
        }
        return switch (columns.get(ci).type()) {
            case DOUBLE -> v instanceof Number n ? (Object) n.doubleValue() : null;
            case STRING_LIST -> new ArrayList<>((List<?>) v);
            case DOUBLE_LIST, FLOAT_LIST -> {
                List<Object> out = new ArrayList<>(((List<?>) v).size());
                for (Object o : (List<?>) v) {
                    out.add(o instanceof Number n ? (Object) n.doubleValue() : null);
                }
                yield out;
            }
            default -> v.toString();
        };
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

    /** The bins that hold the columns {@code at} (the business date is not stored), without repeats. */
    private static String[] bins(Iterable<Integer> at) {
        Set<String> out = new LinkedHashSet<>();
        for (int ci : at) {
            if (ci >= 0 && ci != 1) {
                out.add(AsNames.bin(ci));
            }
        }
        return out.toArray(new String[0]);
    }

    // ---- the rows

    /** One row of a segment: its segment's place in the date, its ordinal, its id (from the directory) and the bins asked for (null when none were). */
    private interface Rows {
        void row(int segment, long row, String id, Record record) throws IOException;
    }

    private IOException damaged(LocalDate date, String detail) {
        try {
            held();                                           // a sweep took the records: that is the answer, not damage
        } catch (IOException swept) {
            return swept;
        }
        return new IOException(name + " " + date + ": " + detail + " (records were removed outside the lake)");
    }

    /**
     * Streams the rows of the date's segments {@code indices} (indices into its live segments, in this order), each segment in row order: the
     * ids come from its directory records, one at a time, and the {@code bins} of the rows from batch gets of {@code fetch} keys. With no bins
     * only the directories are read. A directory or a row that is not there is reported, never read as a shorter segment.
     */
    private void stream(LocalDate date, List<Integer> indices, String[] bins, int fetch, Rows each) throws IOException {
        List<Segment> segs = snap.segments(date);
        IAerospikeClient c = lake.connect.client();
        String ns = lake.connect.namespace();
        BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
        try {
            for (int i : indices) {
                Segment sg = segs.get(i);
                long seen = 0;
                for (int n = 0; seen < sg.rows(); n++) {
                    Record dir = c.get(null, new Key(ns, set, AsNames.directory(sg.id(), n)), "first", "ids");
                    if (dir == null) {
                        throw damaged(date, "segment " + sg.id() + " has " + seen + " of its " + sg.rows() + " rows in the directory");
                    }
                    long first = dir.getLong("first");
                    List<?> ids = dir.getList("ids");
                    for (int from = 0; from < ids.size(); from += fetch) {
                        int to = Math.min(ids.size(), from + fetch);
                        Record[] got = null;
                        if (bins.length > 0) {
                            Key[] keys = new Key[to - from];
                            for (int k = 0; k < keys.length; k++) {
                                keys[k] = new Key(ns, set, AsNames.row(sg.id(), first + from + k));
                            }
                            got = c.get(bp, keys, bins);
                        }
                        for (int k = from; k < to; k++) {
                            Record r = got == null ? null : got[k - from];
                            if (got != null && r == null) {
                                throw damaged(date, "row " + ids.get(k) + " of segment " + sg.id() + " is not in the namespace");
                            }
                            each.row(i, first + k, (String) ids.get(k), r);
                        }
                    }
                    seen += ids.size();
                }
                if (seen != sg.rows()) {
                    throw damaged(date, "segment " + sg.id() + " has " + seen + " rows, the log counted " + sg.rows());
                }
            }
        } catch (AerospikeException e) {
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

    /** The rows of a date that readers do not see (see {@link #dead}), by segment id and row ordinal; the segments' ids in order. */
    private record Dead(String[] segments, Map<String, Set<Long>> rows) {
        boolean live(int segment, long row) {
            if (rows.isEmpty()) {
                return true;
            }
            Set<Long> d = rows.get(segments[segment]);
            return d == null || !d.contains(row);
        }
    }

    private Dead shadow(LocalDate date) throws IOException {
        Dead d = shadows.get(date);
        if (d == null) {
            d = new Dead(snap.segments(date).stream().map(Segment::id).toArray(String[]::new), dead(date));
            shadows.put(date, d);
        }
        return d;
    }

    private static final long ROW_MASK = (1L << 40) - 1;

    /**
     * The rows of the date that are not what a reader sees of an id written by more than one load: the copies of the newest load (the greatest
     * segment in the log's order, and in it the load of the id's last row) are kept, every row of it, as Delta keeps the whole of the winning
     * file; the rest are dead. A date written by one load has none (a load's ids stand as written), so nothing is read for it. Only the ids are
     * read (the directories), then the load of the rows of the ids that repeat.
     */
    private Map<String, Set<Long>> dead(LocalDate date) throws IOException {
        Map<String, Set<Long>> out = new HashMap<>();
        List<Segment> segs = snap.segments(date);
        if (!Segment.severalLoads(segs)) {
            return out;
        }
        Map<String, Object> seen = new HashMap<>();                  // id -> the packed (segment, row) of its only copy, or the list of them
        stream(date, all(date), new String[0], FETCH, (seg, row, id, r) -> {
            long packed = ((long) seg << 40) | row;
            Object was = seen.get(id);
            if (was == null) {
                seen.put(id, packed);
            } else if (was instanceof Long first) {
                List<Long> two = new ArrayList<>(2);
                two.add(first);
                two.add(packed);
                seen.put(id, two);
            } else {
                @SuppressWarnings("unchecked")
                List<Long> more = (List<Long>) was;
                more.add(packed);
            }
        });
        int loadAt = columns.indexOf(AerospikeStore.LOAD_ID);
        Map<Long, String> loads = new HashMap<>();
        List<Long> repeated = new ArrayList<>();
        seen.values().forEach(v -> {
            if (v instanceof List<?> l) {
                l.forEach(p -> repeated.add((Long) p));
            }
        });
        if (loadAt >= 0 && !repeated.isEmpty()) {
            IAerospikeClient c = lake.connect.client();
            BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
            String bin = AsNames.bin(loadAt);
            try {
                for (int from = 0; from < repeated.size(); from += FETCH) {
                    List<Long> part = repeated.subList(from, Math.min(repeated.size(), from + FETCH));
                    Key[] keys = new Key[part.size()];
                    for (int i = 0; i < keys.length; i++) {
                        long p = part.get(i);
                        keys[i] = new Key(lake.connect.namespace(), set, AsNames.row(segs.get((int) (p >>> 40)).id(), p & ROW_MASK));
                    }
                    Record[] got = c.get(bp, keys, bin);
                    for (int i = 0; i < keys.length; i++) {
                        if (got[i] == null) {
                            throw damaged(date, "a row of segment " + segs.get((int) (part.get(i) >>> 40)).id() + " is not in the namespace");
                        }
                        loads.put(part.get(i), got[i].getString(bin));
                    }
                }
            } catch (AerospikeException e) {
                throw new IOException(name + " " + date + ": the repeated ids could not be read: " + e.getMessage(), e);
            }
        }
        for (Object v : seen.values()) {
            if (!(v instanceof List<?> l)) {
                continue;
            }
            long win = 0;
            for (Object p : l) {
                win = Math.max(win, (Long) p);                       // the greatest (segment, row): the id's last copy
            }
            long wseg = win >>> 40;
            String wload = loads.get(win);
            for (Object o : l) {
                long p = (Long) o;
                if ((p >>> 40) != wseg || !java.util.Objects.equals(loads.get(p), wload)) {
                    out.computeIfAbsent(segs.get((int) (p >>> 40)).id(), k -> new HashSet<>()).add(p & ROW_MASK);
                }
            }
        }
        return out;
    }

    // ---- the read API

    /** Code point order, which is the order of the UTF-8 bytes. */
    private static int byBytes(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int x = a.codePointAt(i);
            int y = b.codePointAt(j);
            if (x != y) {
                return Integer.compare(x, y);
            }
            i += Character.charCount(x);
            j += Character.charCount(y);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }

    @Override
    public IdMap ids(LocalDate date) {
        return read(date, () -> {
            if (snap.segments(date).isEmpty()) {
                return IdMap.of(new String[0], new int[0]);
            }
            Map<String, Integer> newest = new HashMap<>((int) Math.min(1 << 20, snap.rows(date) * 4 / 3 + 16));
            stream(date, all(date), new String[0], FETCH, (seg, row, id, r) -> newest.put(id, seg));      // a later segment overwrites: the newest copy's file
            String[] ids = newest.keySet().toArray(new String[0]);
            Arrays.sort(ids, AsSnapshot::byBytes);
            int[] files = new int[ids.length];
            for (int i = 0; i < ids.length; i++) {
                files[i] = newest.get(ids[i]);
            }
            return IdMap.of(ids, files);
        });
    }

    /** The last row of each id in a segment (an id repeated inside one load: its last copy, as the reader of a file gives it); kept for a few segments. */
    private synchronized Map<String, Long> index(LocalDate date, int file) throws IOException {
        Segment sg = snap.segments(date).get(file);
        Map<String, Long> m = indexes.get(sg.id());
        if (m == null) {
            Map<String, Long> built = new HashMap<>();
            stream(date, List.of(file), new String[0], FETCH, (seg, row, id, r) -> built.put(id, row));
            m = built;
            indexes.put(sg.id(), m);
            indexed += m.size();
            while (indexed > INDEX_IDS && indexes.size() > 1) {
                var eldest = indexes.entrySet().iterator();
                indexed -= eldest.next().getValue().size();
                eldest.remove();
            }
        }
        return m;
    }

    /** A document by id in one file of the date: the last copy of the id in that segment. */
    @Override
    public Optional<String> document(LocalDate date, int file, String id) {
        return read(date, () -> {
            List<Segment> segs = snap.segments(date);
            if (file < 0 || file >= segs.size()) {
                return Optional.<String>empty();
            }
            Long row = index(date, file).get(id);
            if (row == null) {
                return Optional.<String>empty();
            }
            try {
                Record r = lake.connect.client().get(null, new Key(lake.connect.namespace(), set, AsNames.row(segs.get(file).id(), row)), AsNames.bin(2));
                if (r == null) {
                    throw damaged(date, "row " + id + " of segment " + segs.get(file).id() + " is not in the namespace");
                }
                return Optional.ofNullable(r.getString(AsNames.bin(2)));
            } catch (AerospikeException e) {
                throw new IOException(name + " " + date + ": " + id + " could not be read: " + e.getMessage(), e);
            }
        });
    }

    @Override
    public void documents(LocalDate date, DocumentSink callerSink) {
        DocumentSink sink = Problems.caller(callerSink);        // the caller's refusal stays its own, never a read problem
        read(date, () -> {
            Dead shadow = shadow(date);
            stream(date, all(date), new String[] {AsNames.bin(2)}, FETCH_WIDE, (seg, row, id, r) -> {
                if (id != null && shadow.live(seg, row)) {
                    sink.document(id, r.getString(AsNames.bin(2)));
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
            for (int i = 0; i < at.length; i++) {
                at[i] = columns.indexOf(asks.get(i).column());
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
            List<Integer> want = new ArrayList<>();
            for (int ci : at) {
                want.add(ci);
            }
            stream(date, all(date), bins(want), FETCH, (seg, row, id, r) -> {
                if (id == null || !shadow.live(seg, row)) {
                    return;
                }
                int n = ids.size();
                ids.add(id);
                for (int i = 0; i < at.length; i++) {
                    Object v = at[i] < 0 ? null : cell(r, at[i], date);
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
    private static int vector(Object value, double[][] buf) {
        if (!(value instanceof List<?> items)) {
            return -1;
        }
        if (items.size() > buf[0].length) {
            buf[0] = new double[Math.max(items.size(), buf[0].length * 2)];
        }
        for (int i = 0; i < items.size(); i++) {
            buf[0][i] = items.get(i) instanceof Number n ? n.doubleValue() : Double.NaN;
        }
        return items.size();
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
            List<Integer> kept = new ArrayList<>();
            for (int i = 0; i < day.get().files().size(); i++) {
                if (request.keep().test(day.get().files().get(i))) {
                    kept.add(i);
                }
            }
            Dead shadow = shadow(date);
            List<Integer> want = new ArrayList<>();
            want.add(vi);
            int[] textAt = new int[request.texts().size()];
            for (int i = 0; i < textAt.length; i++) {
                textAt[i] = columns.indexOf(request.texts().get(i));
                want.add(textAt[i]);
            }
            double[][] buf = {new double[512]};
            String[] texts = new String[textAt.length];
            stream(date, kept, bins(want), FETCH_WIDE, (seg, row, id, r) -> {
                if (id == null || !shadow.live(seg, row)) {
                    return;
                }
                int len = vector(r.getValue(AsNames.bin(vi)), buf);
                for (int i = 0; i < texts.length; i++) {
                    texts[i] = textAt[i] < 0 ? null : text(cell(r, textAt[i], date));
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
            List<Integer> haveAt = new ArrayList<>();
            for (String c : cols) {
                int ci = columns.indexOf(c);
                if (ci >= 0 && columns.get(ci).type().vector()) {
                    have.add(c);
                    haveAt.add(ci);
                }
            }
            if (have.isEmpty()) {
                return out;
            }
            Map<String, Long> index = index(date, file);
            List<String> wanted = new ArrayList<>();
            for (String id : ids) {
                if (index.containsKey(id)) {
                    wanted.add(id);
                }
            }
            String[] bins = bins(haveAt);
            IAerospikeClient c = lake.connect.client();
            BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
            double[][] buf = {new double[512]};
            try {
                for (int from = 0; from < wanted.size(); from += FETCH_WIDE) {
                    List<String> chunk = wanted.subList(from, Math.min(wanted.size(), from + FETCH_WIDE));
                    Key[] keys = new Key[chunk.size()];
                    for (int i = 0; i < keys.length; i++) {
                        keys[i] = new Key(lake.connect.namespace(), set, AsNames.row(segs.get(file).id(), index.get(chunk.get(i))));
                    }
                    Record[] got = c.get(bp, keys, bins);
                    for (int i = 0; i < keys.length; i++) {
                        if (got[i] == null) {
                            throw damaged(date, "row " + chunk.get(i) + " of segment " + segs.get(file).id() + " is not in the namespace");
                        }
                        Map<String, double[]> vs = new LinkedHashMap<>();
                        for (int k = 0; k < have.size(); k++) {
                            int len = vector(got[i].getValue(AsNames.bin(haveAt.get(k))), buf);
                            if (len >= 0) {
                                vs.put(have.get(k), Arrays.copyOf(buf[0], len));
                            }
                        }
                        out.put(chunk.get(i), vs);
                    }
                }
            } catch (AerospikeException e) {
                throw new IOException(name + " " + date + ": vectors could not be read: " + e.getMessage(), e);
            }
            return out;
        });
    }

    @Override
    public void scanFile(LocalDate date, int file, List<String> wanted, Expr where, RowSink callerSink) {
        scan(date, file, wanted, where, callerSink, true);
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
            List<Integer> want = new ArrayList<>(List.of(2));
            if (ci >= 0) {
                want.add(ci);
            }
            List<Segment> segs = snap.segments(date);
            stream(date, all(date), bins(want), FETCH_WIDE, (seg, row, id, r) -> {
                Object v = ci < 0 ? null : cell(r, ci, date);
                out.age(segs.get(seg).id(), row, retention.ageOfRow((String) r.getValue(AsNames.bin(2)), n -> n.equals(on) ? v : null, fallback));
            });
            return null;
        });
    }

    /** Every row of the segment, shadowed copies of an id included: what the namespace holds in the version's segments (a dump, a check), not what a reader sees. */
    void copies(LocalDate date, int file, List<String> wanted, RowSink sink) {
        scan(date, file, wanted, Expr.TRUE, sink, false);
    }

    /** The rows of the date a reader does not see ({@link #dead}), by segment id and row ordinal: a relayout leaves them out. */
    Map<String, Set<Long>> olderCopies(LocalDate date) throws IOException {
        return read(date, () -> shadow(date).rows());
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
            need.addAll(filterColumns(where));
            List<Integer> fetch = new ArrayList<>();
            boolean wide = false;
            for (int i = 0; i < columns.size(); i++) {
                if (need.contains(columns.get(i).name())) {
                    fetch.add(i);
                    wide |= columns.get(i).type().vector() || i == 2;
                }
            }
            Dead shadow = newestOnly ? shadow(date) : new Dead(new String[0], Map.of());
            int idAt = columns.indexOf("id");
            Object[] out = new Object[pick.length];
            stream(date, List.of(file), bins(fetch), wide ? FETCH_WIDE : FETCH, (seg, rowNo, id, r) -> {
                Object[] v = new Object[columns.size()];
                for (int ci : fetch) {
                    v[ci] = ci == idAt ? id : cell(r, ci, date);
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

    /** Every column the filter names (what a row must carry for the test). */
    private static Set<String> filterColumns(Expr e) {
        Set<String> out = new LinkedHashSet<>();
        collect(e, out);
        return out;
    }

    private static void collect(Expr e, Set<String> out) {
        switch (e) {
            case Expr.Eq q -> out.add(q.column());
            case Expr.In in -> out.add(in.column());
            case Expr.Between b -> out.add(b.column());
            case Expr.IsNull n -> out.add(n.column());
            case Expr.And a -> a.all().forEach(x -> collect(x, out));
            case Expr.Or o -> o.any().forEach(x -> collect(x, out));
            case Expr.Not n -> collect(n.e(), out);
            case Expr.All x -> { }
        }
    }
}
