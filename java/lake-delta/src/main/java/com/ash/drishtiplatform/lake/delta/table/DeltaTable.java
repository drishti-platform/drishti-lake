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
package com.ash.drishtiplatform.lake.delta.table;

import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

/**
 * One Delta table of entities: a row per entity per business date, {@code (id STRING, doc STRING)} with the
 * date as the partition column. Reads go through Delta Kernel (no Spark): the snapshot's file list is grouped by
 * partition, and a partition's Parquet files are read on demand. Immutable per snapshot; thread-safe.
 */
final class DeltaTable {

    /**
     * A snapshot's files by business date.
     *
     * @param schema the table's columns (promoted ones beside id and doc)
     * @param deletionVectors true when a file carries a deletion vector (column reads then go through documents)
     * @param idScanState the scan state for reading the id column alone, with deletion vectors applied
     * @param snapshot the Kernel's snapshot the layout is of
     */
    record Layout(long version, long timestamp, Row scanState, NavigableMap<LocalDate, List<Row>> files, StructType schema,
            boolean deletionVectors, Row idScanState, Map<String, String> physicalNames, Snapshot snapshot) {

        /**
         * A column's name in the data files, in the add actions' {@code partitionValues} and in their statistics: its
         * {@code delta.columnMapping.physicalName} on a column-mapped table (mode {@code name} or {@code id}, as Databricks writes
         * {@code col-<uuid>}), else the column's own name.
         */
        String phys(String logical) {
            return physicalNames.getOrDefault(logical, logical);
        }

        /** A read schema of logical names as the data files name its columns (the read's batches carry the same columns in order). */
        StructType physical(StructType logical) {
            if (physicalNames.isEmpty()) {
                return logical;
            }
            StructType out = new StructType();
            for (io.delta.kernel.types.StructField f : logical.fields()) {
                out = out.add(phys(f.getName()), f.getDataType(), f.isNullable());
            }
            return out;
        }
    }

    /** Logical to physical column names of a column-mapped table (empty when the table maps none: names are the columns). */
    static Map<String, String> physicalNames(Snapshot s) {
        Map<String, String> config = ((io.delta.kernel.internal.SnapshotImpl) s).getMetadata().getConfiguration();
        if (!io.delta.kernel.internal.util.ColumnMapping.isColumnMappingModeEnabled(
                io.delta.kernel.internal.util.ColumnMapping.getColumnMappingMode(config))) {
            return Map.of();
        }
        Map<String, String> out = new java.util.HashMap<>();
        for (io.delta.kernel.types.StructField f : s.getSchema().fields()) {
            out.put(f.getName(), io.delta.kernel.internal.util.ColumnMapping.getPhysicalName(f));
        }
        return Map.copyOf(out);
    }

    /**
     * The files a business date is read from, as one short text (their paths, sorted, hashed): a date restated, or a table removed and
     * written again, has new files; a date untouched by a later commit keeps its stamp. {@code none} when the date has no files.
     */
    static String filesStamp(Layout layout, LocalDate date) {
        List<Row> files = layout.files().get(date);
        if (files == null || files.isEmpty()) {
            return "none";
        }
        List<String> paths = new java.util.ArrayList<>();
        for (Row r : files) {
            FileStatus fs = InternalScanFileUtils.getAddFileStatus(r);
            paths.add(fs.getPath() + ":" + fs.getSize());
        }
        java.util.Collections.sort(paths);
        String text = "files in load order\n" + String.join("\n", paths);         // the order changed with newest-last: older id maps rebuilt
        return com.ash.drishtiplatform.tools.codec.Hashes.sha256Hex(text).substring(0, 16);
    }

    private final Engine engine;
    private final String path;
    private final String idColumn;
    private final String docColumn;
    private final String dateColumn;

    /** The column every row carries: the load that wrote it ({@code <run>.<file>}, in time order; DATA_LAKE_GUIDE.md). */
    static final String LOAD_ID = "_load_id";

    /**
     * Per layout version and date: the ids that more than one load wrote, each with the index of the file whose copy wins (the newest
     * load: the latest commit, then {@link com.ash.drishtiplatform.lake.rows.LoadOrder}'s rule within a commit); empty when no id was written twice.
     * Kept for a few dates.
     */
    private final Map<String, Map<String, Integer>> shadows = java.util.Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true));   // at most 64, the least used first out

    DeltaTable(Engine engine, String path, String idColumn, String docColumn, String dateColumn) {
        this.engine = engine;
        this.path = path;
        this.idColumn = idColumn;
        this.docColumn = docColumn;
        this.dateColumn = dateColumn;
    }

    String path() {
        return path;
    }

    String idColumn() {
        return idColumn;
    }

    private volatile String identity;

    private static String host() {
        try {
            return java.net.InetAddress.getLocalHost().getHostName();
        } catch (java.io.IOException e) {
            return "localhost";
        }
    }
    private static final java.util.regex.Pattern META_ID = java.util.regex.Pattern.compile("\"metaData\"\\s*:\\s*\\{[^}]*?\"id\"\\s*:\\s*\"([^\"]+)\"");

    /**
     * The same for every server that reads this table (Drishti*net's replicas): the table's id from the {@code metaData} of its first
     * commit when the log is on a local disk and still holds it, else its location. Read once.
     */
    String identity() {
        String id = identity;
        if (id != null) {
            return id;
        }
        // an object store's address names the data wherever it is read from; a local path only on this machine (the same path on
        // another machine is another table), so it carries the host: two servers are taken for replicas only when they surely are
        boolean remote = path.matches("^[a-zA-Z][a-zA-Z0-9+.-]*://.*") && !path.startsWith("file:");
        id = "location:" + (remote ? "" : host() + ":") + path.replaceAll("/+$", "");
        try {
            java.nio.file.Path root = path.startsWith("file:") ? java.nio.file.Path.of(java.net.URI.create(path)) : java.nio.file.Path.of(path);
            java.nio.file.Path first = root.resolve("_delta_log").resolve("00000000000000000000.json");
            if (java.nio.file.Files.isRegularFile(first)) {
                var m = META_ID.matcher(java.nio.file.Files.readString(first));
                if (m.find()) {
                    id = "delta:" + m.group(1);
                }
            }
        } catch (java.io.IOException | RuntimeException e) {
            // an object store or an unreadable log: the location says it
        }
        identity = id;
        return id;
    }

    /** The table's id from the snapshot's metadata ({@code metaData.id}): the same on every storage and replica (D2). */
    static String metadataId(Snapshot s) {
        return ((io.delta.kernel.internal.SnapshotImpl) s).getMetadata().getId();
    }

    Engine engine() {
        return engine;
    }

    /** The rows of a file its deletion vector removes (row indexes in the file), or null when it has none (D1). */
    io.delta.kernel.internal.deletionvectors.RoaringBitmapArray deleted(Row fileRow) {
        io.delta.kernel.internal.actions.DeletionVectorDescriptor dv = InternalScanFileUtils.getDeletionVectorDescriptorFromRow(fileRow);
        return dv == null ? null : io.delta.kernel.internal.deletionvectors.DeletionVectorUtils.loadNewDvAndBitmap(engine, path, dv)._2;
    }

    /** {@code read} with the row index column last when {@code deleted} is not null (a raw read that must leave deleted rows out). */
    static StructType withRowIndex(StructType read, Object deleted) {
        return deleted == null ? read : read.add(io.delta.kernel.types.StructField.DEFAULT_ROW_INDEX_COLUMN);
    }

    /** Whether row {@code r} of a batch read with {@link #withRowIndex} is live. */
    static boolean live(io.delta.kernel.internal.deletionvectors.RoaringBitmapArray deleted, io.delta.kernel.data.ColumnVector rowIndex, int r) {
        return deleted == null || !deleted.contains(rowIndex.getLong(r));
    }

    /**
     * The snapshot as known at {@code knownAt}: null when the table did not exist yet (nothing was known then), and
     * the latest snapshot when the time is after the latest commit (what is known now was known then too).
     */
    private Snapshot asOf(Table t, Instant knownAt) {
        try {
            return t.getSnapshotAsOfTimestamp(engine, knownAt.toEpochMilli());
        } catch (io.delta.kernel.exceptions.KernelException e) {
            String m = String.valueOf(e.getMessage());
            if (m.contains("before the earliest available version")) {
                return null;
            }
            if (m.contains("after the latest")) {
                return t.getLatestSnapshot(engine);
            }
            throw e;
        }
    }

    /**
     * One business date's size from the add actions of a snapshot (no data file is read).
     *
     * @param records         the sum of {@code numRecords} of the files whose statistics carry it
     * @param bytes           the bytes of those files
     * @param bytesUncounted  the bytes of the files without a record count
     * @param filesUncounted  how many files have no record count
     */
    record DayCount(long records, long bytes, long bytesUncounted, int filesUncounted) {}

    private static final java.util.regex.Pattern NUM_RECORDS = java.util.regex.Pattern.compile("\"numRecords\"\\s*:\\s*(\\d+)");

    /**
     * Every business date's size at a snapshot version, from the log's add actions and their statistics (docs/architecture/ARCHITECTURE.md §28 › BI runs: every BI query as a bounded, visible job (built in 2.6.7), section
     * 4.1: {@code SourcePlugin.rowEstimate}). Reads the log only, as {@link #layout} does, with the statistics column asked for.
     */
    NavigableMap<LocalDate, DayCount> counts(long version) {
        Snapshot s;
        try {
            s = Table.forPath(engine, path).getSnapshotAsOfVersion(engine, version);
        } catch (TableNotFoundException e) {
            return new TreeMap<>();
        }
        Scan scan = s.getScanBuilder().withReadSchema(new StructType().add(idColumn, StringType.STRING)).build();
        String datePhys = physicalNames(s).getOrDefault(dateColumn, dateColumn);
        NavigableMap<LocalDate, long[]> sums = new TreeMap<>();
        CloseableIterator<FilteredColumnarBatch> files = scan instanceof io.delta.kernel.internal.ScanImpl si ? si.getScanFiles(engine, true) : scan.getScanFiles(engine);
        try (CloseableIterator<FilteredColumnarBatch> it = files) {
            while (it.hasNext()) {
                try (CloseableIterator<Row> rows = it.next().getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        String d = InternalScanFileUtils.getPartitionValues(r).get(datePhys);
                        LocalDate date = d == null ? LocalDate.MIN : LocalDate.parse(d);
                        long size = InternalScanFileUtils.getAddFileStatus(r).getSize();
                        long[] sum = sums.computeIfAbsent(date, k -> new long[4]);
                        Long n = numRecords(r);
                        if (n == null) {
                            sum[2] += size;
                            sum[3]++;
                        } else {
                            sum[0] += n;
                            sum[1] += size;
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        NavigableMap<LocalDate, DayCount> out = new TreeMap<>();
        sums.forEach((d, v) -> out.put(d, new DayCount(v[0], v[1], v[2], (int) v[3])));
        return out;
    }

    /**
     * A text column's statistics in a scan file's add action ({@code minValues}, {@code maxValues}, {@code nullCount}): {min, max, nulls},
     * each null when not stated. A value of 32 characters or more may be cut by the writer: not used (not stated).
     */
    static String[] textBounds(Row scanFile, String physical) {
        return textBounds(scanFile, physical, 32);
    }

    /**
     * As above, a value of {@code cut} characters or more not stated. The load order uses every stated value (no cut): a load id
     * ({@code <run>.<file>}) is 32 characters or more with a 7-digit process id and a tenth run in one process, and a writer that cuts
     * keeps its first characters, the run's time, which is what orders two loads.
     */
    static String[] textBounds(Row scanFile, String physical, int cut) {
        String[] out = new String[3];
        try {
            Row add = scanFile.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
            int at = add.getSchema().indexOf("stats");
            if (at < 0 || add.isNullAt(at)) {
                return out;
            }
            try (com.fasterxml.jackson.core.JsonParser p = new com.fasterxml.jackson.core.JsonFactory().createParser(add.getString(at))) {
                String section = null;
                int depth = 0;
                for (com.fasterxml.jackson.core.JsonToken t = p.nextToken(); t != null; t = p.nextToken()) {
                    if (t == com.fasterxml.jackson.core.JsonToken.START_OBJECT) {
                        depth++;
                    } else if (t == com.fasterxml.jackson.core.JsonToken.END_OBJECT) {
                        depth--;
                        if (depth <= 1) {
                            section = null;
                        }
                    } else if (t == com.fasterxml.jackson.core.JsonToken.FIELD_NAME && depth == 1) {
                        section = p.currentName();
                    } else if (t == com.fasterxml.jackson.core.JsonToken.FIELD_NAME && depth == 2 && physical.equals(p.currentName())) {
                        p.nextToken();
                        String v = p.getValueAsString();
                        if ("minValues".equals(section) && v != null && v.length() < cut) {
                            out[0] = v;
                        } else if ("maxValues".equals(section) && v != null && v.length() < cut) {
                            out[1] = v;
                        } else if ("nullCount".equals(section)) {
                            out[2] = p.getValueAsString();
                        }
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            return new String[3];                                      // no statistics to go by: the file is read
        }
        return out;
    }

    /**
     * A date's files in load order, the newest last: by the largest {@code _load_id} each holds (its statistics) in the one load order
     * ({@link com.ash.drishtiplatform.lake.rows.LoadOrder}: the commit, then a file of older copies (its add action's tag {@code lake.copies: older})
     * before the commit's other files, then the run's time, then the id), then the time the file was added, then the path. A reader that keeps the last copy of an id keeps the newest load's. {@code loadColumn} is the load
     * id column's name in the statistics (its physical name on a column-mapped table); {@code commits}
     * gives the version that added each of the files when the date holds two runs (null: none known).
     */
    static void newestLast(List<Row> files, String loadColumn, java.util.function.Function<List<Row>, Map<String, Long>> commits) {
        Map<Row, String> max = new java.util.IdentityHashMap<>();
        for (Row f : files) {
            String m = textBounds(f, loadColumn, Integer.MAX_VALUE)[1];
            max.put(f, m == null ? "" : m);
        }
        Map<String, Long> version = commits != null && com.ash.drishtiplatform.lake.rows.LoadOrder.needsCommits(max.values()) ? commits.apply(files) : Map.of();
        java.util.function.ToLongFunction<Row> v = f -> version.getOrDefault(fileName(f), 0L);
        Map<Row, Boolean> older = new java.util.IdentityHashMap<>();
        files.forEach(f -> older.put(f, olderCopies(f)));
        files.sort(((java.util.Comparator<Row>) (a, b) -> com.ash.drishtiplatform.lake.rows.LoadOrder.compare(max.get(a), v.applyAsLong(a), older.get(a),
                        max.get(b), v.applyAsLong(b), older.get(b)))
                .thenComparingLong(f -> InternalScanFileUtils.getAddFileStatus(f).getModificationTime())
                .thenComparing(f -> InternalScanFileUtils.getAddFileStatus(f).getPath()));
    }

    /** Whether a scan file's add action carries the tag of a file of older copies ({@link com.ash.drishtiplatform.lake.rows.LoadOrder#OLDER_TAG}). */
    static boolean olderCopies(Row scanFile) {
        Row add = scanFile.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
        int at = add.getSchema().indexOf("tags");
        if (at < 0 || add.isNullAt(at)) {
            return false;
        }
        io.delta.kernel.data.MapValue m = add.getMap(at);
        io.delta.kernel.data.ColumnVector keys = m.getKeys();
        io.delta.kernel.data.ColumnVector values = m.getValues();
        for (int i = 0; i < m.getSize(); i++) {
            if (!keys.isNullAt(i) && com.ash.drishtiplatform.lake.rows.LoadOrder.OLDER_TAG.equals(keys.getString(i))) {
                return !values.isNullAt(i) && com.ash.drishtiplatform.lake.rows.LoadOrder.OLDER_VALUE.equals(values.getString(i));
            }
        }
        return false;
    }

    /** A data file's name (the last part of its path, decoded): unique in a table, the same in the log's add action and a scan file. */
    private static String fileName(Row scanFile) {
        return fileName(InternalScanFileUtils.getAddFileStatus(scanFile).getPath());
    }

    private static String fileName(String path) {
        String last = path.substring(path.lastIndexOf('/') + 1);
        return java.net.URLDecoder.decode(last.replace("+", "%2B"), java.nio.charset.StandardCharsets.UTF_8);
    }

    /** The commits a commit-range read takes at a time, newest first. */
    private static final int COMMITS_PER_READ = 64;

    /**
     * The version that added each of {@code files} (by file name): the table's commits read newest first through the Kernel's commit
     * range (add actions only), until every file is found or the log holds no older commit (a file not found: 0, the oldest).
     */
    private Map<String, Long> addedAt(Snapshot s, List<Row> files) {
        java.util.Set<String> wanted = new java.util.HashSet<>();
        files.forEach(f -> wanted.add(fileName(f)));
        Map<String, Long> out = new java.util.HashMap<>();
        for (long end = s.getVersion(); end >= 0 && out.size() < wanted.size(); end -= COMMITS_PER_READ) {
            long start = Math.max(0, end - COMMITS_PER_READ + 1);
            try {
                io.delta.kernel.CommitRange range = io.delta.kernel.TableManager.loadCommitRange(path,
                        io.delta.kernel.CommitRangeBuilder.CommitBoundary.atVersion(start))
                        .withEndBoundary(io.delta.kernel.CommitRangeBuilder.CommitBoundary.atVersion(end)).build(engine);
                try (CloseableIterator<io.delta.kernel.CommitActions> commits = range.getCommitActions(engine,
                        java.util.Set.of(io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction.ADD))) {
                    while (commits.hasNext()) {
                        try (io.delta.kernel.CommitActions c = commits.next();
                             CloseableIterator<ColumnarBatch> batches = c.getActions()) {
                            while (batches.hasNext()) {
                                ColumnarBatch b = batches.next();
                                int addAt = b.getSchema().indexOf("add");
                                try (CloseableIterator<Row> rows = b.getRows()) {
                                    while (rows.hasNext()) {
                                        Row r = rows.next();
                                        if (addAt >= 0 && !r.isNullAt(addAt)) {
                                            String name = fileName(r.getStruct(addAt).getString(r.getStruct(addAt).getSchema().indexOf("path")));
                                            if (wanted.contains(name)) {
                                                out.merge(name, c.getVersion(), Math::max);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } catch (io.delta.kernel.exceptions.KernelException | IllegalArgumentException gone) {
                break;                                           // the log no longer holds older commits (retention)
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } catch (Exception e) {
                throw new IllegalStateException(e.getMessage(), e);
            }
        }
        return out;
    }

    /**
     * Whether more than one load may have written the date's files: {@code _load_id} statistics of two runs, or a file without them
     * (then the ids are read to know). Only then can an id be there twice.
     */
    static boolean severalLoads(List<Row> files) {
        return severalLoads(files, LOAD_ID);
    }

    /** As above, the load id column named {@code loadColumn} in the statistics. */
    static boolean severalLoads(List<Row> files, String loadColumn) {
        String run = null;
        for (Row f : files) {
            String[] b = textBounds(f, loadColumn, Integer.MAX_VALUE);
            if (b[0] == null || b[1] == null) {
                return true;
            }
            for (String v : new String[] {b[0], b[1]}) {
                String r = v.contains(".") ? v.substring(0, v.lastIndexOf('.')) : v;
                if (run == null) {
                    run = r;
                } else if (!run.equals(r)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The ids written by more than one load on the date, each with its winning file ({@link #shadows}); computed by {@link #ids}. */
    Map<String, Integer> shadow(Layout layout, LocalDate date) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        if (files.size() < 2 || layout.schema() == null || layout.schema().indexOf(LOAD_ID) < 0 || !severalLoads(files, layout.phys(LOAD_ID))) {
            return Map.of();                                     // one load, or a table from before load ids: no id twice
        }
        Map<String, Integer> s = shadows.get(layout.version() + "|" + date);
        if (s == null) {
            ids(layout, date);
            s = shadows.getOrDefault(layout.version() + "|" + date, Map.of());
        }
        return s;
    }

    /** Whether the row of {@code id} in file {@code file} is the one readers see (not shadowed by a newer load's copy). */
    static boolean seen(Map<String, Integer> shadow, String id, int file) {
        if (shadow.isEmpty()) {
            return true;
        }
        Integer w = shadow.get(id);
        return w == null || w == file;
    }

    /** {@code numRecords} of a scan file's add action statistics, or null when it has none. */
    static Long numRecords(Row scanFile) {
        try {
            Row add = scanFile.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
            int at = add.getSchema().indexOf("stats");
            if (at < 0 || add.isNullAt(at)) {
                return null;
            }
            java.util.regex.Matcher m = NUM_RECORDS.matcher(add.getString(at));
            return m.find() ? Long.parseLong(m.group(1)) : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The latest snapshot's layout, or the one as known at {@code knownAt}; empty if the table does not exist. */
    Optional<Layout> layout(Instant knownAt) {
        Snapshot s;
        try {
            Table t = Table.forPath(engine, path);
            s = knownAt == null ? t.getLatestSnapshot(engine) : asOf(t, knownAt);
        } catch (TableNotFoundException e) {
            return Optional.empty();
        }
        if (s == null) {
            return Optional.empty();                     // nothing had been written yet at that time
        }
        return Optional.of(layout(s));
    }

    /** The layout of the Kernel's snapshot {@code s}: its files by business date, newest load last. */
    Layout layout(Snapshot s) {
        Scan scan = s.getScanBuilder().withReadSchema(new StructType().add(idColumn, StringType.STRING).add(docColumn, StringType.STRING)).build();
        NavigableMap<LocalDate, List<Row>> byDate = new TreeMap<>();
        boolean dvs = false;
        Map<String, String> names = physicalNames(s);
        String datePhys = names.getOrDefault(dateColumn, dateColumn);
        // with the statistics: a date's rows and the files' bounds come from the log alone (the read API's DayFiles)
        CloseableIterator<FilteredColumnarBatch> scanFiles = scan instanceof io.delta.kernel.internal.ScanImpl si ? si.getScanFiles(engine, true)
                : scan.getScanFiles(engine);
        try (CloseableIterator<FilteredColumnarBatch> it = scanFiles) {
            while (it.hasNext()) {
                try (CloseableIterator<Row> rows = it.next().getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        String d = InternalScanFileUtils.getPartitionValues(r).get(datePhys);
                        LocalDate date = d == null ? LocalDate.MIN : LocalDate.parse(d);
                        byDate.computeIfAbsent(date, k -> new ArrayList<>()).add(r);
                        dvs |= InternalScanFileUtils.getDeletionVectorDescriptorFromRow(r) != null;
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        String loadPhys = names.getOrDefault(LOAD_ID, LOAD_ID);
        byDate.values().forEach(files -> newestLast(files, loadPhys, f -> addedAt(s, f)));
        Row idScanState = s.getScanBuilder().withReadSchema(new StructType().add(idColumn, StringType.STRING)).build().getScanState(engine);
        return new Layout(s.getVersion(), s.getTimestamp(engine), scan.getScanState(engine), byDate, s.getSchema(), dvs,
                idScanState, names, s);
    }

    /**
     * The date's ids, read from the id column alone (no document is read), sorted, with the file each is in. A file
     * with a deletion vector is read through Kernel so its deleted rows are left out (type-ahead must not offer them).
     */
    com.ash.drishtiplatform.lake.read.IdMap ids(Layout layout, LocalDate date) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        List<String> ids = new ArrayList<>();
        List<Integer> fileOf = new ArrayList<>();
        StructType schema = new StructType().add(idColumn, StringType.STRING);
        for (int f = 0; f < files.size(); f++) {
            int file = f;
            java.util.function.Consumer<FilteredColumnarBatch> sink = batch -> {
                int at = batch.getData().getSchema().indexOf(idColumn);      // a raw read of a column-mapped file names it physically
                io.delta.kernel.data.ColumnVector v = batch.getData().getColumnVector(at < 0 ? 0 : at);
                Optional<io.delta.kernel.data.ColumnVector> selected = batch.getSelectionVector();
                for (int r = 0; r < batch.getData().getSize(); r++) {
                    boolean live = selected.isEmpty() || (!selected.get().isNullAt(r) && selected.get().getBoolean(r));
                    if (live && !v.isNullAt(r)) {
                        ids.add(v.getString(r));
                        fileOf.add(file);
                    }
                }
            };
            Row fileRow = files.get(f);
            if (InternalScanFileUtils.getDeletionVectorDescriptorFromRow(fileRow) == null) {
                raw(fileRow, layout.physical(schema), Optional.empty(), batch -> sink.accept(new FilteredColumnarBatch(batch, Optional.empty())));
            } else {
                live(layout.idScanState(), fileRow, sink);
            }
        }
        Integer[] order = new Integer[ids.size()];
        for (int i = 0; i < order.length; i++) {
            order[i] = i;
        }
        java.util.Arrays.sort(order, java.util.Comparator.comparing(ids::get));        // stable: an id's copies stay in file (load) order
        List<String> sortedIds = new ArrayList<>(order.length);
        List<Integer> sortedFiles = new ArrayList<>(order.length);
        Map<String, Integer> shadow = new java.util.HashMap<>();
        for (int i = 0; i < order.length; i++) {
            String id = ids.get(order[i]);
            int n = sortedIds.size();
            if (n > 0 && sortedIds.get(n - 1).equals(id)) {             // a newer load's copy of the id: it wins (newest last)
                sortedFiles.set(n - 1, fileOf.get(order[i]));
                shadow.put(id, fileOf.get(order[i]));
                continue;
            }
            sortedIds.add(id);
            sortedFiles.add(fileOf.get(order[i]));
        }
        synchronized (shadows) {                              // a plain map (no subclass: nothing here is Serializable), trimmed by hand
            shadows.put(layout.version() + "|" + date, shadow.isEmpty() ? Map.of() : shadow);
            var eldest = shadows.keySet().iterator();
            while (shadows.size() > 64 && eldest.hasNext()) {
                eldest.next();
                eldest.remove();
            }
        }
        return com.ash.drishtiplatform.lake.read.IdMap.of(sortedIds.toArray(new String[0]), sortedFiles.stream().mapToInt(Integer::intValue).toArray());
    }

    /**
     * One entity's document from one file: the reader is given {@code id = …}, so Parquet skips the row groups whose
     * statistics cannot hold it (a table sorted by id reads one small row group). Deletion vectors are honoured.
     */
    Optional<String> doc(Layout layout, LocalDate date, int fileIndex, String id) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        if (fileIndex < 0 || fileIndex >= files.size()) {
            return Optional.empty();
        }
        Row fileRow = files.get(fileIndex);
        StructType physical = ScanStateRow.getPhysicalDataReadSchema(layout.scanState());
        io.delta.kernel.expressions.Predicate eq = new io.delta.kernel.expressions.Predicate("=",
                new io.delta.kernel.expressions.Column(layout.phys(idColumn)), io.delta.kernel.expressions.Literal.ofString(id));
        FileStatus fs = InternalScanFileUtils.getAddFileStatus(fileRow);
        try (CloseableIterator<FileReadResult> raw = engine.getParquetHandler()
                .readParquetFiles(Utils.singletonCloseableIterator(fs), physical, Optional.of(eq));
             CloseableIterator<FilteredColumnarBatch> data = Scan.transformPhysicalData(engine, layout.scanState(), fileRow,
                     raw.map(FileReadResult::getData))) {
            while (data.hasNext()) {
                FilteredColumnarBatch b = data.next();
                ColumnarBatch cols = b.getData();
                int idIx = cols.getSchema().indexOf(idColumn);
                int docIx = cols.getSchema().indexOf(docColumn);
                try (CloseableIterator<Row> rows = b.getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        if (!r.isNullAt(idIx) && id.equals(r.getString(idIx)) && !r.isNullAt(docIx)) {
                            return Optional.of(r.getString(docIx));
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return Optional.empty();
    }

    /** Most files of a date whose columns are read at once ({@link #columns}): the machine's cores, at most 8. */
    static final int COLUMN_THREADS = Math.max(1, Math.min(8, Runtime.getRuntime().availableProcessors()));

    /**
     * Columns of the date's rows, read without documents: the id and each named column ({@code physical} name to
     * whether it is a number). Repeated text values (books, desks, currencies) share one string. The date's files are read
     * at once, one a thread ({@link #COLUMN_THREADS}), and joined in file order: the rows and their order are those of a read
     * one file after the other.
     */
    com.ash.drishtiplatform.lake.rows.ColumnSet columns(Layout layout, LocalDate date, Map<String, String> pathToColumn, Map<String, Boolean> numeric) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        StructType schema = new StructType().add(idColumn, StringType.STRING);
        List<String> paths = new ArrayList<>(pathToColumn.keySet());
        for (String p : paths) {
            // a text column is read in the type the table has (an old table's TRADE_ID may be a number) and turned into its text
            io.delta.kernel.types.DataType have = layout.schema() == null || layout.schema().indexOf(pathToColumn.get(p)) < 0 ? null
                    : layout.schema().get(pathToColumn.get(p)).getDataType();
            schema = schema.add(pathToColumn.get(p), numeric.get(p) ? io.delta.kernel.types.DoubleType.DOUBLE
                    : have instanceof io.delta.kernel.types.StringType || have == null || !isScalar(have) ? StringType.STRING : have);
        }
        Map<String, java.util.concurrent.ConcurrentHashMap<String, String>> interned = new java.util.HashMap<>();   // shared by the files' threads
        paths.stream().filter(p -> !numeric.get(p)).forEach(p -> interned.put(p, new java.util.concurrent.ConcurrentHashMap<>()));
        Map<String, Integer> shadow = shadow(layout, date);
        StructType asked = schema;
        FileColumns[] parts = new FileColumns[files.size()];
        eachFile(files.size(), fi -> parts[fi] = fileColumns(layout, files.get(fi), fi, asked, paths, pathToColumn, numeric, shadow, interned));
        int rows = 0;
        for (FileColumns f : parts) {
            rows += f.ids.size();
        }
        String[] ids = new String[rows];
        Map<String, double[]> numbers = new LinkedHashMap<>();
        Map<String, String[]> text = new LinkedHashMap<>();
        for (String p : paths) {
            if (numeric.get(p)) {
                numbers.put(p, new double[rows]);
            } else {
                text.put(p, new String[rows]);
            }
        }
        int at = 0;
        for (FileColumns f : parts) {
            int n = f.ids.size();
            for (int r = 0; r < n; r++) {
                ids[at + r] = f.ids.get(r);
            }
            int base = at;
            f.nums.forEach((p, chunks) -> {
                double[] all = numbers.get(p);
                int w = base;
                for (double[] c : chunks) {
                    System.arraycopy(c, 0, all, w, c.length);
                    w += c.length;
                }
            });
            f.texts.forEach((p, list) -> {
                String[] all = text.get(p);
                for (int r = 0; r < list.size(); r++) {
                    all[base + r] = list.get(r);
                }
            });
            at += n;
        }
        return new com.ash.drishtiplatform.lake.rows.ColumnSet(ids, numbers, text, date == LocalDate.MIN ? null : date);
    }

    /** One file's part of {@link #columns}: its kept rows' ids and columns, in the file's row order. */
    private static final class FileColumns {
        final List<String> ids = new ArrayList<>();
        final Map<String, List<double[]>> nums = new LinkedHashMap<>();
        final Map<String, List<String>> texts = new LinkedHashMap<>();
    }

    private FileColumns fileColumns(Layout layout, Row file, int fileIndex, StructType schema, List<String> paths, Map<String, String> pathToColumn,
            Map<String, Boolean> numeric, Map<String, Integer> shadow, Map<String, java.util.concurrent.ConcurrentHashMap<String, String>> interned) {
        FileColumns out = new FileColumns();
        paths.forEach(p -> {
            if (numeric.get(p)) {
                out.nums.put(p, new ArrayList<>());
            } else {
                out.texts.put(p, new ArrayList<>());
            }
        });
        // a partition column (PRODUCT_TYPE=Cash/) is not in the Parquet file: its one value for the file is in the log
        Map<String, String> partition = InternalScanFileUtils.getPartitionValues(file);
        var deleted = deleted(file);
        int rowIndexAt = paths.size() + 1;
        raw(file, withRowIndex(layout.physical(schema), deleted), Optional.empty(), batch -> {
            int n = batch.getSize();
            io.delta.kernel.data.ColumnVector idv = batch.getColumnVector(0);
            io.delta.kernel.data.ColumnVector rix = deleted == null ? null : batch.getColumnVector(rowIndexAt);
            boolean[] keep = new boolean[n];
            int kept = 0;
            for (int r = 0; r < n; r++) {
                String id = idv.isNullAt(r) ? "" : idv.getString(r);
                keep[r] = live(deleted, rix, r) && seen(shadow, id, fileIndex);                  // an older load's copy of an id a newer load wrote: not seen
                if (keep[r]) {
                    out.ids.add(id);
                    kept++;
                }
            }
            for (int c = 0; c < paths.size(); c++) {
                String p = paths.get(c);
                io.delta.kernel.data.ColumnVector v = batch.getColumnVector(c + 1);
                String fixed = partition.get(layout.phys(pathToColumn.get(p)));
                if (numeric.get(p)) {
                    double[] chunk = new double[kept];
                    double whole = fixed == null ? Double.NaN : partitionNumber(fixed);
                    int k = 0;
                    for (int r = 0; r < n; r++) {
                        if (keep[r]) {
                            chunk[k++] = fixed != null ? whole : v.isNullAt(r) ? Double.NaN : v.getDouble(r);
                        }
                    }
                    out.nums.get(p).add(chunk);
                } else {
                    java.util.concurrent.ConcurrentHashMap<String, String> pool = interned.get(p);
                    List<String> to = out.texts.get(p);
                    for (int r = 0; r < n; r++) {
                        if (!keep[r]) {
                            continue;
                        }
                        String s = fixed != null ? fixed : v.isNullAt(r) ? null : text(v, r);
                        to.add(s == null ? null : shared(pool, s));
                    }
                }
            }
        });
        return out;
    }

    /** {@code s}, or the equal string the column already holds (at most 200,000 kept a column: past that each row keeps its own). */
    private static String shared(java.util.concurrent.ConcurrentHashMap<String, String> pool, String s) {
        String had = pool.get(s);
        if (had != null || pool.size() > 200_000) {
            return had == null ? s : had;
        }
        had = pool.putIfAbsent(s, s);
        return had == null ? s : had;
    }

    /**
     * Runs {@code read} for files {@code 0..n-1}: one after the other on this thread when there is one file or one core, else at most
     * {@link #COLUMN_THREADS} at once; the first failure in file order is the one thrown, and the reads still running are stopped.
     */
    static void eachFile(int n, java.util.function.IntConsumer read) {
        int threads = Math.min(COLUMN_THREADS, n);
        if (threads <= 1) {
            for (int i = 0; i < n; i++) {
                read.accept(i);
            }
            return;
        }
        int pool = COLUMN_POOLS.incrementAndGet();
        java.util.concurrent.atomic.AtomicInteger t = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.ExecutorService ex = java.util.concurrent.Executors.newFixedThreadPool(threads, r -> {
            Thread th = new Thread(r, "drishti-column-read-" + pool + "-" + t.incrementAndGet());
            th.setDaemon(true);
            return th;
        });
        try {
            List<java.util.concurrent.Future<?>> done = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                int file = i;
                done.add(ex.submit(() -> read.accept(file)));
            }
            for (java.util.concurrent.Future<?> f : done) {
                f.get();
            }
        } catch (java.util.concurrent.ExecutionException e) {
            Throwable c = e.getCause();
            if (c instanceof RuntimeException re) {
                throw re;
            }
            if (c instanceof Error er) {
                throw er;
            }
            throw new IllegalStateException(c.getMessage(), c);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("the read was interrupted", e);
        } finally {
            ex.shutdownNow();
        }
    }

    private static final java.util.concurrent.atomic.AtomicInteger COLUMN_POOLS = new java.util.concurrent.atomic.AtomicInteger();

    /**
     * The date's rows with one vector column ({@code list<double>}, or {@code list<float>}: exposure paths may be float32,
     * EXPOSURE_GUIDE.md section 15.3) and some text columns, streamed to {@code sink} batch by batch (VAR_GUIDE.md section 29.3): one
     * buffer a file, reused for every row, so a date of millions of vectors is never held here; several files decode at once when
     * {@code sink} came from {@link com.ash.drishtiplatform.lake.rows.VectorReads#parallel}, delivered in file order. A float32 element is widened to a
     * double exactly. A deletion vector leaves its rows out (the row index read beside the columns); partition values come from the log.
     */
    void vectors(Layout layout, LocalDate date, String vectorColumn, List<String> textColumns, com.ash.drishtiplatform.lake.rows.VectorSink sink) {
        vectors(layout, date, vectorColumn, textColumns, f -> true, sink);
    }

    /** As above, only the files {@code keep} accepts (a VaR shard's read skips those its statistics show hold none of its keys). */
    void vectors(Layout layout, LocalDate date, String vectorColumn, List<String> textColumns, java.util.function.Predicate<Row> keep,
            com.ash.drishtiplatform.lake.rows.VectorSink sink) {
        List<Row> files = layout.files().getOrDefault(date, List.of()).stream().filter(keep).toList();
        StructType schema = new StructType().add(idColumn, StringType.STRING).add(vectorColumn, vectorType(layout, vectorColumn));
        for (String c : textColumns) {
            // read in the type the table has (QUANTITY is a double): its value comes back as text (a number keeps its digits)
            io.delta.kernel.types.DataType have = layout.schema() == null || layout.schema().indexOf(c) < 0 ? null
                    : layout.schema().get(c).getDataType();
            schema = schema.add(c, have != null && isScalar(have) ? have : StringType.STRING);
        }
        StructType read = layout.physical(schema);
        List<String> partitionKeys = textColumns.stream().map(layout::phys).toList();
        Map<String, Integer> shadow = shadow(layout, date);
        List<Row> all = layout.files().getOrDefault(date, List.of());
        List<Piece> pieces = pieces(files, sink);
        int[] order = new int[pieces.size()];
        for (int i = 0; i < order.length; i++) {
            order[i] = i;
        }
        // piece by piece in file order; several decode at once when the reader asked for it (VectorReads, VAR_GUIDE.md 27a.6)
        com.ash.drishtiplatform.lake.rows.VectorReads.inFileOrder(order, sink, (i, to) -> fileVectors(pieces.get(i), read, partitionKeys, to, shadow,
                all.indexOf(pieces.get(i).file())));
    }

    /** A file, or the row groups {@code [from, to)} of one: what one decoding thread reads. */
    record Piece(Row file, int from, int to) {
        static final int WHOLE = Integer.MAX_VALUE;
    }

    /**
     * The files cut into pieces for {@code sink}'s decoding threads: whole files on one thread or another engine than the native one;
     * else each file's row groups in runs of about {@link com.ash.drishtiplatform.lake.rows.VectorReads#partBytes} uncompressed bytes (at least one
     * group), so a date of a few large files still decodes on every thread and a piece decodes whole while the ones before it are taken.
     * A file whose footer cannot be read is one piece: its read says what is wrong.
     */
    List<Piece> pieces(List<Row> files, com.ash.drishtiplatform.lake.rows.VectorSink sink) {
        List<Piece> whole = files.stream().map(f -> new Piece(f, 0, Piece.WHOLE)).toList();
        if (com.ash.drishtiplatform.lake.rows.VectorReads.threads(sink) <= 1 || !(engine instanceof com.ash.drishtiplatform.lake.delta.NativeEngine ne)) {
            return whole;
        }
        long part = com.ash.drishtiplatform.lake.rows.VectorReads.partBytes(sink);
        List<Piece> out = new ArrayList<>();
        for (int i = 0; i < files.size(); i++) {
            long[] groups;
            try {
                groups = ne.rowGroups(InternalScanFileUtils.getAddFileStatus(files.get(i)));
            } catch (IOException | RuntimeException e) {
                groups = new long[0];
            }
            if (groups.length <= 1 || java.util.Arrays.stream(groups).sum() <= part) {
                out.add(whole.get(i));
                continue;
            }
            int from = 0;
            long bytes = 0;
            for (int g = 0; g < groups.length; g++) {
                if (g > from && bytes + groups[g] > part) {
                    out.add(new Piece(files.get(i), from, g));
                    from = g;
                    bytes = 0;
                }
                bytes += groups[g];
            }
            out.add(new Piece(files.get(i), from, groups.length));
        }
        return out;
    }

    /** One piece's rows into {@code sink}: buffers of its own, so pieces may decode on several threads at once. */
    private void fileVectors(Piece piece, StructType read, List<String> textColumns, com.ash.drishtiplatform.lake.rows.VectorSink sink, Map<String, Integer> shadow,
            int fileIndex) {
        Row file = piece.file();
        double[][] buf = {new double[512]};
        String[] texts = new String[textColumns.size()];
        Map<String, String> partition = InternalScanFileUtils.getPartitionValues(file);
        String[] fixed = new String[texts.length];
        for (int c = 0; c < texts.length; c++) {
            fixed[c] = partition.get(textColumns.get(c));
        }
        var deleted = deleted(file);
        StructType schema = withRowIndex(read, deleted);
        int rowIndexAt = texts.length + 2;
        java.util.function.Consumer<ColumnarBatch> each = batch -> {
            int n = batch.getSize();
            io.delta.kernel.data.ColumnVector idv = batch.getColumnVector(0);
            io.delta.kernel.data.ColumnVector vec = batch.getColumnVector(1);
            io.delta.kernel.data.ColumnVector rix = deleted == null ? null : batch.getColumnVector(rowIndexAt);
            io.delta.kernel.data.ColumnVector[] tvs = new io.delta.kernel.data.ColumnVector[texts.length];
            for (int c = 0; c < texts.length; c++) {
                tvs[c] = batch.getColumnVector(c + 2);
            }
            for (int r = 0; r < n; r++) {
                for (int c = 0; c < texts.length; c++) {
                    texts[c] = fixed[c] != null ? fixed[c] : tvs[c].isNullAt(r) ? null : text(tvs[c], r);
                }
                String id = idv.isNullAt(r) ? "" : idv.getString(r);
                if (!live(deleted, rix, r) || !seen(shadow, id, fileIndex)) {
                    continue;                                           // deleted, or an older load's copy of an id a newer load wrote
                }
                if (vec.isNullAt(r)) {
                    sink.row(id, buf[0], -1, texts);
                    continue;
                }
                int len = copy(vec.getArray(r), buf);
                sink.row(id, buf[0], len, texts);
            }
        };
        if (piece.to() == Piece.WHOLE) {
            raw(file, schema, Optional.empty(), each);
            return;
        }
        com.ash.drishtiplatform.lake.delta.NativeEngine ne = (com.ash.drishtiplatform.lake.delta.NativeEngine) engine;
        try (CloseableIterator<ColumnarBatch> batches = ne.readRowGroups(InternalScanFileUtils.getAddFileStatus(file), schema, piece.from(),
                piece.to())) {
            while (batches.hasNext()) {
                each.accept(batches.next());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One entity's vector columns on one date (a document's page puts them back in place of their markers); empty when none. */
    Map<String, double[]> vectorsOf(Layout layout, LocalDate date, int fileIndex, String id, List<String> vectorColumns) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        if (fileIndex < 0 || fileIndex >= files.size() || vectorColumns.isEmpty()) {
            return Map.of();
        }
        StructType schema = new StructType().add(idColumn, StringType.STRING);
        for (String c : vectorColumns) {
            schema = schema.add(c, vectorType(layout, c));
        }
        io.delta.kernel.expressions.Predicate eq = new io.delta.kernel.expressions.Predicate("=",
                new io.delta.kernel.expressions.Column(layout.phys(idColumn)), io.delta.kernel.expressions.Literal.ofString(id));
        Map<String, double[]> out = new LinkedHashMap<>();
        var deleted = deleted(files.get(fileIndex));
        int rowIndexAt = vectorColumns.size() + 1;
        raw(files.get(fileIndex), withRowIndex(layout.physical(schema), deleted), deleted == null ? Optional.of(eq) : Optional.empty(), batch -> {
            io.delta.kernel.data.ColumnVector idv = batch.getColumnVector(0);
            io.delta.kernel.data.ColumnVector rix = deleted == null ? null : batch.getColumnVector(rowIndexAt);
            for (int r = 0; r < batch.getSize() && out.isEmpty(); r++) {
                if (idv.isNullAt(r) || !id.equals(idv.getString(r)) || !live(deleted, rix, r)) {
                    continue;
                }
                for (int c = 0; c < vectorColumns.size(); c++) {
                    io.delta.kernel.data.ColumnVector v = batch.getColumnVector(c + 1);
                    if (!v.isNullAt(r)) {
                        double[][] one = {new double[0]};
                        int len = copy(v.getArray(r), one);
                        out.put(vectorColumns.get(c), java.util.Arrays.copyOf(one[0], len));
                    }
                }
            }
        });
        return out;
    }

    /**
     * Several entities' vector columns from one file of a date in one read (a page of records: one decode of the file's vector columns
     * instead of one per record); an id the file does not hold is absent.
     */
    Map<String, Map<String, double[]>> vectorsOf(Layout layout, LocalDate date, int fileIndex, java.util.Set<String> ids, List<String> vectorColumns) {
        List<Row> files = layout.files().getOrDefault(date, List.of());
        if (fileIndex < 0 || fileIndex >= files.size() || vectorColumns.isEmpty() || ids.isEmpty()) {
            return Map.of();
        }
        if (ids.size() == 1) {
            String id = ids.iterator().next();
            Map<String, double[]> one = vectorsOf(layout, date, fileIndex, id, vectorColumns);
            return one.isEmpty() ? Map.of() : Map.of(id, one);
        }
        StructType schema = new StructType().add(idColumn, StringType.STRING);
        for (String c : vectorColumns) {
            schema = schema.add(c, vectorType(layout, c));
        }
        Map<String, Map<String, double[]>> out = new java.util.HashMap<>();
        var deleted = deleted(files.get(fileIndex));
        int rowIndexAt = vectorColumns.size() + 1;
        raw(files.get(fileIndex), withRowIndex(layout.physical(schema), deleted), Optional.empty(), batch -> {
            io.delta.kernel.data.ColumnVector idv = batch.getColumnVector(0);
            io.delta.kernel.data.ColumnVector rix = deleted == null ? null : batch.getColumnVector(rowIndexAt);
            for (int r = 0; r < batch.getSize() && out.size() < ids.size(); r++) {
                if (idv.isNullAt(r) || !ids.contains(idv.getString(r)) || !live(deleted, rix, r)) {
                    continue;
                }
                Map<String, double[]> vs = new LinkedHashMap<>();
                for (int c = 0; c < vectorColumns.size(); c++) {
                    io.delta.kernel.data.ColumnVector v = batch.getColumnVector(c + 1);
                    if (!v.isNullAt(r)) {
                        double[][] one = {new double[0]};
                        int len = copy(v.getArray(r), one);
                        vs.put(vectorColumns.get(c), java.util.Arrays.copyOf(one[0], len));
                    }
                }
                out.putIfAbsent(idv.getString(r), vs);
            }
        });
        return out;
    }

    /** A vector column's read type: the table's own element type when it is {@code float} (float32), else {@code list<double>}. */
    static io.delta.kernel.types.ArrayType vectorType(Layout layout, String column) {
        if (layout.schema() != null && layout.schema().indexOf(column) >= 0
                && layout.schema().get(column).getDataType() instanceof io.delta.kernel.types.ArrayType at
                && at.getElementType() instanceof io.delta.kernel.types.FloatType) {
            return new io.delta.kernel.types.ArrayType(io.delta.kernel.types.FloatType.FLOAT, true);
        }
        return new io.delta.kernel.types.ArrayType(io.delta.kernel.types.DoubleType.DOUBLE, true);
    }

    /** An array cell's values into {@code buf[0]} (grown when short): doubles, or floats widened; a null element is NaN. Returns the length. */
    private static int copy(io.delta.kernel.data.ArrayValue a, double[][] buf) {
        int len = a.getSize();
        if (buf[0].length < len) {
            buf[0] = new double[Math.max(len, buf[0].length * 2)];
        }
        io.delta.kernel.data.ColumnVector el = a.getElements();
        double[] b = buf[0];
        boolean f32 = el.getDataType() instanceof io.delta.kernel.types.FloatType;
        for (int i = 0; i < len; i++) {
            b[i] = el.isNullAt(i) ? Double.NaN : f32 ? el.getFloat(i) : el.getDouble(i);
        }
        return len;
    }

    /** A column read in its own type and handed over as text: a scalar, or a list attribute ({@code array<string>}, its JSON text). */
    private static boolean isScalar(io.delta.kernel.types.DataType t) {
        if (t instanceof io.delta.kernel.types.ArrayType a) {
            return a.getElementType() instanceof StringType || isScalar(a.getElementType()) && !(a.getElementType() instanceof io.delta.kernel.types.ArrayType);
        }
        return t instanceof io.delta.kernel.types.LongType || t instanceof io.delta.kernel.types.IntegerType
                || t instanceof io.delta.kernel.types.ShortType || t instanceof io.delta.kernel.types.ByteType
                || t instanceof io.delta.kernel.types.DoubleType || t instanceof io.delta.kernel.types.FloatType
                || t instanceof io.delta.kernel.types.DecimalType || t instanceof io.delta.kernel.types.BooleanType;
    }

    /** A cell as text: a number keeps its digits (1000008, never 1000008.0), so an id written as a number reads as the id. */
    static String text(io.delta.kernel.data.ColumnVector v, int r) {
        io.delta.kernel.types.DataType t = v.getDataType();
        if (t instanceof io.delta.kernel.types.ArrayType) {
            // a list attribute: its JSON text, as a column of text held it before (com.ash.drishtiplatform.lake.rows.ListValues reads both)
            io.delta.kernel.data.ArrayValue a = v.getArray(r);
            io.delta.kernel.data.ColumnVector el = a.getElements();
            List<Object> items = new ArrayList<>(a.getSize());
            for (int i = 0; i < a.getSize(); i++) {
                items.add(el.isNullAt(i) ? null : el.getDataType() instanceof StringType ? el.getString(i) : text(el, i));
            }
            return com.ash.drishtiplatform.lake.rows.ListValues.json(items);
        }
        if (t instanceof io.delta.kernel.types.LongType) {
            return Long.toString(v.getLong(r));
        }
        if (t instanceof io.delta.kernel.types.IntegerType) {
            return Integer.toString(v.getInt(r));
        }
        if (t instanceof io.delta.kernel.types.ShortType) {
            return Short.toString(v.getShort(r));
        }
        if (t instanceof io.delta.kernel.types.ByteType) {
            return Byte.toString(v.getByte(r));
        }
        if (t instanceof io.delta.kernel.types.DoubleType) {
            return com.ash.drishtiplatform.lake.rows.IdText.of(v.getDouble(r));
        }
        if (t instanceof io.delta.kernel.types.FloatType) {
            return com.ash.drishtiplatform.lake.rows.IdText.of(v.getFloat(r));
        }
        if (t instanceof io.delta.kernel.types.DecimalType) {
            return v.getDecimal(r).stripTrailingZeros().toPlainString();
        }
        if (t instanceof io.delta.kernel.types.BooleanType) {
            return Boolean.toString(v.getBoolean(r));
        }
        return v.getString(r);
    }

    private static double partitionNumber(String text) {
        try {
            return Double.parseDouble(text);
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    /** Reads a file's Parquet columns as they are stored (no deletion vectors, no partition values). */
    private void raw(Row fileRow, StructType schema, Optional<io.delta.kernel.expressions.Predicate> filter,
            java.util.function.Consumer<ColumnarBatch> sink) {
        FileStatus fs = InternalScanFileUtils.getAddFileStatus(fileRow);
        try (CloseableIterator<FileReadResult> raw = engine.getParquetHandler().readParquetFiles(Utils.singletonCloseableIterator(fs), schema, filter)) {
            while (raw.hasNext()) {
                sink.accept(raw.next().getData());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Reads a file's rows as the table holds them ({@code scanState}'s columns, deletion vectors applied). */
    private void live(Row scanState, Row fileRow, java.util.function.Consumer<FilteredColumnarBatch> sink) {
        StructType physical = ScanStateRow.getPhysicalDataReadSchema(scanState);
        FileStatus fs = InternalScanFileUtils.getAddFileStatus(fileRow);
        try (CloseableIterator<FileReadResult> raw = engine.getParquetHandler()
                .readParquetFiles(Utils.singletonCloseableIterator(fs), physical, Optional.empty());
             CloseableIterator<FilteredColumnarBatch> data = Scan.transformPhysicalData(engine, scanState, fileRow,
                     raw.map(FileReadResult::getData))) {
            while (data.hasNext()) {
                sink.accept(data.next());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Every entity in one business date's partition: id to JSON text. */
    Map<String, String> read(Layout layout, LocalDate date) {
        Map<String, String> out = new LinkedHashMap<>();
        forEachDoc(layout, date, out::put);
        return out;
    }

    /**
     * Every (id, document) of the date, file by file and batch by batch, kept nowhere: one pass over the files, each row
     * group decoded once (a whole day for derived pages, without holding the day in memory).
     */
    void forEachDoc(Layout layout, LocalDate date, java.util.function.BiConsumer<String, String> sink) {
        List<Row> files = layout.files().get(date);
        if (files == null) {
            return;
        }
        Map<String, Integer> shadow = shadow(layout, date);
        for (int fi = 0; fi < files.size(); fi++) {
            int file = fi;
            live(layout.scanState(), files.get(fi), b -> {
                ColumnarBatch cols = b.getData();
                int idIx = cols.getSchema().indexOf(idColumn);
                int docIx = cols.getSchema().indexOf(docColumn);
                try (CloseableIterator<Row> rows = b.getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        if (!r.isNullAt(idIx) && !r.isNullAt(docIx) && seen(shadow, r.getString(idIx), file)) {
                            sink.accept(r.getString(idIx), r.getString(docIx));
                        }
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }
}
