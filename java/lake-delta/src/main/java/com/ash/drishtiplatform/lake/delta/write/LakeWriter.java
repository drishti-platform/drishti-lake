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
package com.ash.drishtiplatform.lake.delta.write;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionBuilder;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.hook.PostCommitHook;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntConsumer;

/**
 * Drishti's own Delta Lake writer: writes the staged files of a {@link LakeManifest} as Parquet through Delta Kernel and commits
 * them, with the files of the replaced business dates (or partitions) removed, as ONE version: a reader sees the whole load or
 * none of it. Local tables ({@link LocalWriteFileIO}) and, through {@link #forTable}, tables in S3 ({@link StorageWriteFileIO}); no Hadoop
 * file system is used.
 *
 * <p>Rows are read from the staged files a batch at a time and handed to the Parquet writer as they are read, so memory holds
 * one batch, the open Parquet row group and the commit's file list, whatever the size of the load. A staged row is one JSON object a line,
 * {@code {"id": ..., "doc": "<the document as JSON text>", "columns": {<promoted column>: value}}} (2.9.4, docs/guides/DATA_GUIDE.md);
 * the earlier form, one JSON array a line ({@code [id, doc, {columns}]}), is still read.
 *
 * <p>The table is created with the manifest's schema and partitioning on the first write. An existing table keeps its own: a
 * column the table does not have is left out (and reported), a column the load does not have is written as null.
 */
public final class LakeWriter {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ENGINE_INFO = "Drishti Lake writer";
    /*
     * The most bytes one Parquet row group holds: lake.parquet.row-group-kb (default 256), or lake.parquet.row-group-mb. A single
     * entity's read decodes at most its row group (its page, with the page index), so small groups make first reads cheap. The most
     * bytes one Parquet page holds: lake.parquet.page-kb (default 64), the unit the page index can skip to. Both from the runtime's options.
     */

    /** What a write did. */
    public record Result(long version, int files, long rows, int removed, List<String> leftOut) {}

    private final Engine engine;

    public LakeWriter(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        // SNAPPY as delta-rs writes (Kernel writes uncompressed otherwise); small row groups and pages (Parquet's defaults are 128 MB
        // and 1 MB): a single entity's read decodes its row group, or with the page index only the page that holds it
        this(DefaultEngine.create(new LocalWriteFileIO(runtime, parquetConf(runtime))));
    }

    LakeWriter(Engine engine) {
        this.engine = engine;
    }

    /**
     * A table in memory favours bytes over speed (docs/architecture/DATA_ARCHITECTURE.md section 5): ZSTD at level 3 by default ({@code codec}: zstd, lz4,
     * snappy; {@code zstd-level}), the same small row groups and pages as on disk.
     */
    static Map<String, String> memoryConf(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> settings) {
        String codec = settings.getOrDefault("codec", "zstd").trim().toUpperCase(java.util.Locale.ROOT);
        if (codec.equals("LZ4")) {
            codec = "LZ4_RAW";                                   // the LZ4 Parquet readers agree on (the old LZ4 framing is deprecated)
        }
        if (!List.of("ZSTD", "LZ4_RAW", "SNAPPY", "UNCOMPRESSED").contains(codec)) {
            throw new IllegalArgumentException("codec " + settings.get("codec") + " is not one of zstd, lz4, snappy, uncompressed");
        }
        return Map.of("parquet.compression", codec, "parquet.compression.codec.zstd.level", settings.getOrDefault("zstd-level", "3"),
                "parquet.block.size", String.valueOf(runtime.options().rowGroupBytes()), "parquet.page.size", String.valueOf(runtime.options().pageBytes()));
    }

    private static Map<String, String> parquetConf(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        return Map.of("parquet.compression", "SNAPPY", "parquet.block.size", String.valueOf(runtime.options().rowGroupBytes()),
                "parquet.page.size", String.valueOf(runtime.options().pageBytes()));
    }

    /**
     * The writer for a table wherever it is (2.9.5): a local folder as {@link #LakeWriter(com.ash.drishtiplatform.lake.LakeRuntime)}, an object store ({@code s3://}, {@code s3a://})
     * through drishti-lakeio with its commits as exclusive creates ({@link StorageWriteFileIO}); {@code settings} are the S3 settings
     * ({@code s3.endpoint}, {@code s3.region}, {@code s3.access-key}, {@code s3.secret-key}; none: the AWS default chain).
     */
    public static LakeWriter forTable(com.ash.drishtiplatform.lake.LakeRuntime runtime, String table, Map<String, String> settings) {
        return new LakeWriter(engineFor(runtime, table, settings));
    }

    /**
     * The Delta Kernel engine this writer commits with for {@code table}: a local folder ({@link LocalWriteFileIO}) or an object store
     * ({@link StorageWriteFileIO}, commits as exclusive creates). Other writers that commit through Kernel use it too (the parallel lake
     * loader, 2.9.6, which writes its Parquet files itself and hands Kernel their statuses).
     */
    public static Engine engineFor(com.ash.drishtiplatform.lake.LakeRuntime runtime, String table, Map<String, String> settings) {
        if (com.ash.drishtiplatform.lake.io.LocalPaths.isLocal(table)) {
            return DefaultEngine.create(new LocalWriteFileIO(runtime, parquetConf(runtime)));
        }
        if (runtime.memoryOnly(table)) {
            return DefaultEngine.create(new StorageWriteFileIO(runtime, com.ash.drishtiplatform.lake.io.S3Settings.from(runtime, Map.of()), memoryConf(runtime, settings)));
        }
        return DefaultEngine.create(new StorageWriteFileIO(runtime, com.ash.drishtiplatform.lake.io.S3Settings.from(runtime, settings), parquetConf(runtime)));
    }

    /** The load columns (as the loader's RowPlan names them): a table made before them gains them. */
    static final String LOAD_ID = "_load_id";
    static final String SOURCE_FILE = "_source_file";

    /**
     * The table with the columns of {@code wanted} it lacks added, each nullable, at the end (schema evolution, as the Iceberg and files
     * stores add them: a promoted or vector column first sent by a later load, the load columns of a table made before them): one commit
     * of a {@code metaData} action whose schema is the table's grown (what Delta's merge-schema writes; Kernel itself evolves a schema only
     * under column mapping). No file is rewritten: the rows written before read the new column as null. Written with put-if-absent through
     * the engine; when another writer took the version, read again. A table under column mapping or in-commit timestamps (written by
     * another engine) is not grown here: a data column it lacks refuses the load, naming it (never written and dropped); the load
     * columns are left out, reported.
     */
    public static Snapshot withColumns(Engine engine, String path, Snapshot snap, StructType wanted) throws IOException {
        for (int attempt = 0; ; attempt++) {
            StructType s = snap.getSchema();
            List<io.delta.kernel.types.StructField> add = new ArrayList<>();
            for (io.delta.kernel.types.StructField f : wanted.fields()) {
                if (s.indexOf(f.getName()) < 0) {
                    add.add(f);
                }
            }
            if (add.isEmpty()) {
                return snap;
            }
            io.delta.kernel.internal.SnapshotImpl si = (io.delta.kernel.internal.SnapshotImpl) snap;
            io.delta.kernel.internal.actions.Metadata meta = si.getMetadata();
            Map<String, String> conf = meta.getConfiguration();
            if (io.delta.kernel.internal.util.ColumnMapping.isColumnMappingModeEnabled(io.delta.kernel.internal.util.ColumnMapping.getColumnMappingMode(conf))
                    || "true".equalsIgnoreCase(conf.get("delta.enableInCommitTimestamps"))) {
                List<String> data = new ArrayList<>();
                add.forEach(f -> {
                    if (!f.getName().equals(LOAD_ID) && !f.getName().equals(SOURCE_FILE)) {
                        data.add(f.getName());
                    }
                });
                if (!data.isEmpty()) {
                    throw new IllegalStateException(path + " has no column " + String.join(", ", data) + " and is a table under column mapping "
                            + "or in-commit timestamps, which the loader does not widen: add the column with the engine that wrote the table, "
                            + "or leave it out of promote and vectors; nothing was written");
                }
                return snap;                                            // the load columns: left out by open(), the report lists them
            }
            StructType grown = s;
            for (io.delta.kernel.types.StructField f : add) {
                grown = grown.add(f.getName(), f.getDataType(), true);
            }
            Row action = io.delta.kernel.internal.actions.SingleAction.createMetadataSingleAction(meta.withNewSchema(grown).toRow());
            String file = io.delta.kernel.internal.util.FileNames.deltaFile(si.getLogPath(), si.getVersion() + 1);
            try {
                engine.getJsonHandler().writeJsonFileAtomically(file, io.delta.kernel.internal.util.Utils.singletonCloseableIterator(action), false);
            } catch (java.nio.file.FileAlreadyExistsException e) {
                if (attempt >= 10) {
                    throw new IOException(path + ": the columns " + add.stream().map(io.delta.kernel.types.StructField::getName).toList() + " could not be added "
                            + "(the table changed ten times meanwhile)", e);
                }
            }
            snap = Table.forPath(engine, path).getLatestSnapshot(engine);
        }
    }

    /** Writes the manifest's parts; {@code partsDone} is told after each part. */
    public Result write(LakeManifest m, IntConsumer partsDone) throws IOException {
        return write(m, partsDone, p -> false);
    }

    /**
     * As {@link #write(LakeManifest, IntConsumer)}, the files of the parts {@code older} accepts tagged as files of older copies (their add
     * actions' tag {@code lake.copies: older}, {@link com.ash.drishtiplatform.lake.rows.LoadOrder#OLDER_TAG}): a rewrite of a date that keeps an id's
     * older copies beside the rows readers see, in the same commit, so the readers' order still puts them first.
     */
    public Result write(LakeManifest m, IntConsumer partsDone, java.util.function.Predicate<LakeManifest.Part> older) throws IOException {
        if (com.ash.drishtiplatform.lake.io.LocalPaths.isLocal(m.table())) {
            Files.createDirectories(LocalWriteFileIO.local(m.table()));
        }
        Table table = Table.forPath(engine, m.table());
        Snapshot before;
        try {
            before = table.getLatestSnapshot(engine);
        } catch (TableNotFoundException e) {
            before = null;
        }
        StructType wanted = schema(m);
        TransactionBuilder tb;
        if (before == null) {
            tb = table.createTransactionBuilder(engine, ENGINE_INFO, Operation.CREATE_TABLE)
                    .withSchema(engine, wanted).withPartitionColumns(engine, m.partitionColumns());
            if (!m.properties().isEmpty()) {
                tb = tb.withTableProperties(engine, m.properties());        // retention (7 years for the risk lake), append-only
            }
        } else {
            if (!before.getPartitionColumnNames().equals(m.partitionColumns())) {
                throw new IllegalStateException(m.table() + " is partitioned by " + before.getPartitionColumnNames() + ", this load by "
                        + m.partitionColumns());
            }
            before = withColumns(engine, m.table(), before, wanted);     // a column the manifest adds: the table grows, never drops it
            tb = Table.forPath(engine, m.table()).createTransactionBuilder(engine, ENGINE_INFO, Operation.WRITE);
        }
        Transaction txn = tb.build(engine);
        StructType schema = txn.getSchema(engine);
        List<String> leftOut = new ArrayList<>();
        for (StructField f : wanted.fields()) {
            if (schema.indexOf(f.getName()) < 0) {
                leftOut.add(f.getName());
            }
        }
        Row state = txn.getTransactionState(engine);
        List<Row> actions = new ArrayList<>();
        if (before != null && !m.mode().equals("append")) {
            actions.addAll(removals(before, m));
        }
        int removed = actions.size();
        long rows = 0;
        int files = 0;
        int done = 0;
        for (LakeManifest.Part part : m.parts()) {
            Map<String, Literal> pv = partitionValues(m, part, schema);
            DataWriteContext ctx = Transaction.getWriteContext(engine, state, pv);
            List<Column> stats = new ArrayList<>();
            for (Column c : ctx.getStatisticsColumns()) {
                if (m.statsColumns().contains(c.getNames()[0])) {
                    stats.add(c);
                }
            }
            try (Batches data = new Batches(m, part, schema);
                 CloseableIterator<FilteredColumnarBatch> physical = Transaction.transformLogicalData(engine, state, data, pv);
                 CloseableIterator<DataFileStatus> written = engine.getParquetHandler().writeParquetFiles(targetDirectory(ctx), physical, stats);
                 CloseableIterator<Row> adds = Transaction.generateAppendActions(engine, state, written, ctx)) {
                boolean mark = older.test(part);
                while (adds.hasNext()) {
                    actions.add(mark ? olderCopies(adds.next()) : adds.next());
                    files++;
                }
                rows += data.rows;
            }
            partsDone.accept(++done);
        }
        TransactionCommitResult result = txn.commit(engine, CloseableIterable.inMemoryIterable(toIterator(actions)));
        for (PostCommitHook hook : result.getPostCommitHooks()) {
            try {
                hook.threadSafeInvoke(engine);                  // a checkpoint every so many versions keeps the log short to read
            } catch (IOException | RuntimeException e) {
                // a hook that fails leaves the commit as it is; the next write or lake maintenance does it
            }
        }
        return new Result(result.getVersion(), files, rows, removed, leftOut);
    }

    /** An add action (a single action row) with the tag of a file of older copies added to its tags. */
    static Row olderCopies(Row single) {
        int at = single.getSchema().indexOf("add");
        Row add = single.getStruct(at);
        StructType s = add.getSchema();
        Map<Integer, Object> values = new HashMap<>();
        for (int i = 0; i < s.length(); i++) {
            if (add.isNullAt(i)) {
                continue;
            }
            io.delta.kernel.types.DataType t = s.at(i).getDataType();
            values.put(i, t instanceof StringType ? add.getString(i) : t instanceof LongType ? (Object) add.getLong(i)
                    : t instanceof io.delta.kernel.types.IntegerType ? (Object) add.getInt(i)
                    : t instanceof io.delta.kernel.types.BooleanType ? (Object) add.getBoolean(i)
                    : t instanceof io.delta.kernel.types.MapType ? add.getMap(i) : t instanceof StructType ? add.getStruct(i)
                    : t instanceof ArrayType ? add.getArray(i) : null);
            if (values.get(i) == null) {
                throw new IllegalStateException("an add action's field " + s.at(i).getName() + " of type " + t + " is not carried");
            }
        }
        Map<String, String> tags = new java.util.LinkedHashMap<>();
        int ti = s.indexOf("tags");
        if (ti < 0) {
            throw new IllegalStateException("Delta Kernel's add action has no tags field");
        }
        if (!add.isNullAt(ti)) {
            tags.putAll(io.delta.kernel.internal.util.VectorUtils.toJavaMap(add.getMap(ti)));
        }
        tags.put(com.ash.drishtiplatform.lake.rows.LoadOrder.OLDER_TAG, com.ash.drishtiplatform.lake.rows.LoadOrder.OLDER_VALUE);
        values.put(ti, io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(tags));
        return io.delta.kernel.internal.actions.SingleAction.createAddFileSingleAction(new io.delta.kernel.internal.data.GenericRow(s, values));
    }

    /** The table's columns: id, doc, business_date, the partition columns, the promoted columns. */
    static StructType schema(LakeManifest m) {
        StructType s = new StructType();
        for (LakeManifest.Column c : m.columns()) {
            s = s.add(c.name(), type(c.type()), true);
        }
        return s;
    }

    /** A vector column's type: Parquet LIST of DOUBLE, elements nullable (a missing scenario value is null, never zero). */
    static final ArrayType VECTOR = new ArrayType(DoubleType.DOUBLE, true);
    /** A float32 vector column (exposure paths may be stored so, EXPOSURE_GUIDE.md section 15.3): Parquet LIST of FLOAT. */
    static final ArrayType VECTOR32 = new ArrayType(io.delta.kernel.types.FloatType.FLOAT, true);

    /** A list attribute's type (promoted lists of simple values): Parquet LIST of STRING, a number kept as its text. */
    static final ArrayType LIST = new ArrayType(StringType.STRING, true);

    static DataType type(String t) {
        return switch (t) {
            case "double" -> DoubleType.DOUBLE;
            case "long" -> LongType.LONG;
            case "date" -> DateType.DATE;
            case "vector" -> VECTOR;            // a P&L vector: list<double> (VAR_GUIDE.md section 29.3)
            case "vector32" -> VECTOR32;        // exposure paths in float32: list<float>
            case "list" -> LIST;                // a list attribute: array<string> (DATA_LAKE_GUIDE.md section 2.4)
            default -> StringType.STRING;
        };
    }

    /**
     * The folder a write context's files go to, as a plain path: Delta Kernel hands it as a URI ({@code DataWriteContext#getTargetDirectory}
     * is {@code Path.toUri()}: {@code file:/lake/t/PRODUCT_GROUP=100%2525}) while every other path it hands is unencoded, so it is decoded
     * here, once, to the Hive-escaped folder Spark and Databricks write ({@code PRODUCT_GROUP=100%25}). The written files' paths are then
     * plain too, and Kernel encodes each once into {@code add.path} (the Delta protocol: a relative URI).
     */
    public static String targetDirectory(io.delta.kernel.DataWriteContext ctx) {
        String dir = ctx.getTargetDirectory();
        try {
            java.net.URI u = new java.net.URI(dir);
            if (u.getScheme() == null) {
                return u.getPath();
            }
            return u.getScheme() + ":" + (u.getRawAuthority() == null ? "" : "//" + u.getAuthority()) + u.getPath();
        } catch (java.net.URISyntaxException e) {
            throw new IllegalStateException("Delta Kernel's target directory is not a URI: " + dir, e);
        }
    }

    private static Map<String, Literal> partitionValues(LakeManifest m, LakeManifest.Part part, StructType schema) {
        Map<String, Literal> out = new HashMap<>();
        for (String name : m.partitionColumns()) {
            String v = part.values().get(name);
            DataType t = schema.get(name).getDataType();
            if (v == null) {
                out.put(name, Literal.ofNull(t));
            } else if (t instanceof DateType) {
                out.put(name, Literal.ofDate((int) LocalDate.parse(v).toEpochDay()));
            } else {
                out.put(name, Literal.ofString(v));
            }
        }
        return out;
    }

    /** Remove actions for the files of the dates (or the exact partitions) this load replaces. */
    private List<Row> removals(Snapshot s, LakeManifest m) throws IOException {
        Set<String> dates = new HashSet<>();
        Set<Map<String, String>> partitions = new HashSet<>();
        for (LakeManifest.Part p : m.parts()) {
            dates.add(p.values().get("business_date"));
            partitions.add(p.values());
        }
        boolean same = m.mode().equals("rearrange-dates");        // the same rows: no data change (LakeManifest.MODES)
        boolean byDate = m.mode().equals("overwrite-dates") || same;
        if (m.mode().equals("replace")) {
            return removals(engine, s, pv -> true);             // the whole table: every file of the version before goes
        }
        return removals(engine, s, pv -> {
            Map<String, String> mine = new HashMap<>();
            m.partitionColumns().forEach(c -> mine.put(c, pv.get(c)));
            return byDate ? dates.contains(pv.get("business_date")) : partitions.contains(mine);
        }, !same);
    }

    /**
     * Remove actions for every file of {@code s} whose partition values ({@code business_date} as yyyy-MM-dd and the partition columns)
     * {@code replaced} accepts: what a commit that replaces those dates or partitions adds beside its new files.
     */
    public static List<Row> removals(Engine engine, Snapshot s, java.util.function.Predicate<Map<String, String>> replaced) throws IOException {
        return removals(engine, s, replaced, true);
    }

    /** As {@link #removals(Engine, Snapshot, java.util.function.Predicate)}; {@code dataChange} false for a commit of the same rows. */
    public static List<Row> removals(Engine engine, Snapshot s, java.util.function.Predicate<Map<String, String>> replaced, boolean dataChange)
            throws IOException {
        long now = System.currentTimeMillis();
        List<Row> out = new ArrayList<>();
        Scan scan = s.getScanBuilder().build();
        try (CloseableIterator<FilteredColumnarBatch> it = scan.getScanFiles(engine)) {
            while (it.hasNext()) {
                try (CloseableIterator<Row> rows = it.next().getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        if (replaced.test(InternalScanFileUtils.getPartitionValues(r))) {
                            Row add = r.getStruct(r.getSchema().indexOf("add"));
                            out.add(SingleAction.createRemoveFileSingleAction(new AddFile(add).toRemoveFileRow(dataChange, Optional.of(now))));
                        }
                    }
                }
            }
        }
        return out;
    }

    /**
     * The live files of {@code s} whose partition values {@code picked} takes, each as its path with its deletion vector's id
     * ({@code path#dv}): two snapshots give equal sets exactly when no writer added, removed or deleted rows of those partitions between them.
     */
    public static java.util.Set<String> liveFiles(Engine engine, Snapshot s, java.util.function.Predicate<Map<String, String>> picked) throws IOException {
        java.util.Set<String> out = new java.util.HashSet<>();
        Scan scan = s.getScanBuilder().build();
        try (CloseableIterator<FilteredColumnarBatch> it = scan.getScanFiles(engine)) {
            while (it.hasNext()) {
                try (CloseableIterator<Row> rows = it.next().getRows()) {
                    while (rows.hasNext()) {
                        Row r = rows.next();
                        if (picked.test(InternalScanFileUtils.getPartitionValues(r))) {
                            AddFile add = new AddFile(r.getStruct(r.getSchema().indexOf("add")));
                            out.add(add.getPath() + "#" + add.getDeletionVector().map(d -> d.getUniqueId()).orElse(""));
                        }
                    }
                }
            }
        }
        return out;
    }

    private static <T> CloseableIterator<T> toIterator(List<T> list) {
        java.util.Iterator<T> it = list.iterator();
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public T next() {
                return it.next();
            }

            @Override
            public void close() {}
        };
    }

    /** A staged file read as column batches of the table's schema, one batch at a time. */
    private static final class Batches implements CloseableIterator<FilteredColumnarBatch> {
        private final LakeManifest m;
        private final LakeManifest.Part part;
        private final StructType schema;
        private final BufferedReader in;
        private FilteredColumnarBatch next;
        private boolean eof;
        long rows;

        Batches(LakeManifest m, LakeManifest.Part part, StructType schema) throws IOException {
            this.m = m;
            this.part = part;
            this.schema = schema;
            this.in = part.source() != null ? new BufferedReader(part.source().get())
                    : Files.newBufferedReader(part.file(), StandardCharsets.UTF_8);
        }

        @Override
        public boolean hasNext() {
            if (next == null && !eof) {
                next = read();
            }
            return next != null;
        }

        @Override
        public FilteredColumnarBatch next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            FilteredColumnarBatch b = next;
            next = null;
            return b;
        }

        private FilteredColumnarBatch read() {
            int n = schema.length();
            List<JsonNode> batch = new ArrayList<>();
            try {
                String line;
                while (batch.size() < m.batchRows() && (line = in.readLine()) != null) {
                    if (!line.isBlank()) {
                        batch.add(JSON.readTree(line));
                    }
                }
                if (batch.isEmpty()) {
                    eof = true;
                    return null;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            ColumnVector[] vectors = new ColumnVector[n];
            for (int c = 0; c < n; c++) {
                StructField f = schema.at(c);
                Object[] values = new Object[batch.size()];
                for (int r = 0; r < batch.size(); r++) {
                    values[r] = value(f, batch.get(r));
                }
                vectors[c] = new Vector(f.getDataType(), values);
            }
            rows += batch.size();
            return new FilteredColumnarBatch(new DefaultColumnarBatch(batch.size(), schema, vectors), Optional.empty());
        }

        private Object value(StructField f, JsonNode row) {
            String name = f.getName();
            DataType t = f.getDataType();
            JsonNode v;
            boolean object = row.isObject();                   // {id, doc, columns}; an array [id, doc, columns] before 2.9.4
            if (name.equals("id")) {
                v = object ? row.get("id") : row.get(0);
            } else if (name.equals("doc")) {
                v = object ? row.get("doc") : row.get(1);
            } else if (part.values().containsKey(name)) {
                String pv = part.values().get(name);
                return pv == null ? null : t instanceof DateType ? (int) LocalDate.parse(pv).toEpochDay() : pv;
            } else {
                v = (object ? row.path("columns") : row.path(2)).get(name);
            }
            if (v == null || v.isNull()) {
                return null;
            }
            if (t instanceof DoubleType) {
                return v.isNumber() ? v.asDouble() : null;
            }
            if (t instanceof LongType) {
                return v.isNumber() ? v.asLong() : null;
            }
            if (t instanceof ArrayType at && at.getElementType() instanceof StringType) {
                return texts(v);
            }
            if (t instanceof ArrayType) {
                if (!v.isArray()) {
                    return null;
                }
                double[] out = new double[v.size()];
                for (int i = 0; i < out.length; i++) {
                    JsonNode x = v.get(i);
                    out[i] = x != null && x.isNumber() ? x.asDouble() : Double.NaN;
                }
                return out;
            }
            if (t instanceof DateType) {
                return (int) LocalDate.parse(v.asText().substring(0, 10)).toEpochDay();
            }
            return v.isTextual() ? v.asText() : v.toString();
        }

        /** A list attribute's values as texts: a list's simple values (a null left out), a single value as a list of one. */
        private static String[] texts(JsonNode v) {
            JsonNode items = v;
            if (v.isTextual() && v.asText().startsWith("[")) {
                java.util.List<String> parsed = com.ash.drishtiplatform.lake.rows.ListValues.of(v.asText());
                if (parsed != null) {
                    return parsed.toArray(new String[0]);
                }
            }
            if (!items.isArray()) {
                return new String[] {v.isTextual() ? v.asText() : v.toString()};
            }
            List<String> out = new ArrayList<>(items.size());
            for (JsonNode x : items) {
                if (x != null && !x.isNull()) {
                    out.add(x.isTextual() ? x.asText() : x.isNumber() ? com.ash.drishtiplatform.lake.rows.ListValues.text(x.numberValue()) : x.toString());
                }
            }
            return out.toArray(new String[0]);
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /**
     * One column of a batch over plain values: String, Double, Long, Integer (days since the epoch) for a date, or double[] for a vector
     * (NaN elements written as null).
     */
    private record Vector(DataType type, Object[] values) implements ColumnVector {
        @Override
        public DataType getDataType() {
            return type;
        }

        @Override
        public int getSize() {
            return values.length;
        }

        @Override
        public void close() {}

        @Override
        public boolean isNullAt(int rowId) {
            return values[rowId] == null;
        }

        @Override
        public String getString(int rowId) {
            return (String) values[rowId];
        }

        @Override
        public double getDouble(int rowId) {
            return (Double) values[rowId];
        }

        @Override
        public int getInt(int rowId) {
            return (Integer) values[rowId];
        }

        @Override
        public long getLong(int rowId) {
            return (Long) values[rowId];
        }

        @Override
        public io.delta.kernel.data.ArrayValue getArray(int rowId) {
            if (values[rowId] instanceof String[] texts) {
                return new io.delta.kernel.data.ArrayValue() {
                    @Override
                    public int getSize() {
                        return texts.length;
                    }

                    @Override
                    public ColumnVector getElements() {
                        return new Vector(StringType.STRING, texts);
                    }
                };
            }
            double[] a = (double[]) values[rowId];
            DataType el = type instanceof ArrayType at ? at.getElementType() : DoubleType.DOUBLE;
            return new io.delta.kernel.data.ArrayValue() {
                @Override
                public int getSize() {
                    return a.length;
                }

                @Override
                public ColumnVector getElements() {
                    return new Elements(a, el);
                }
            };
        }
    }

    /** A vector's elements as a column: doubles, or floats (a float32 vector column). */
    private record Elements(double[] a, DataType type) implements ColumnVector {
        @Override
        public DataType getDataType() {
            return type;
        }

        @Override
        public float getFloat(int rowId) {
            return (float) a[rowId];
        }

        @Override
        public int getSize() {
            return a.length;
        }

        @Override
        public void close() {}

        @Override
        public boolean isNullAt(int rowId) {
            return Double.isNaN(a[rowId]);
        }

        @Override
        public double getDouble(int rowId) {
            return a[rowId];
        }
    }
}
