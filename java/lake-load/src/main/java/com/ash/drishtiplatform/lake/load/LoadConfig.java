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
package com.ash.drishtiplatform.lake.load;

import com.ash.drishtiplatform.lake.common.ArchiveCaps;
import com.ash.drishtiplatform.lake.config.Lake;
import com.ash.drishtiplatform.lake.config.LakeTable;
import com.ash.drishtiplatform.lake.config.Lakes;
import com.ash.drishtiplatform.lake.config.PackEntry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Everything one load does, from a YAML file (docs/guides/CLI_REFERENCE.md section 4.13 lists every key): where the JSON Lines are, what a row
 * is (the same words as {@code lake build} and a pack's connector: {@code id} is {@code --key} and the ingest key, {@code date},
 * {@code promote} is {@code layout.<kind>.columns}, {@code vectors} is {@code layout.<kind>.vectors}, {@code flatten},
 * {@code partition-by}), where the table is ({@code lake}, {@code domain}, {@code kind}, {@code table}, or {@code path}), how it is laid
 * out and how many threads do the work. When {@code target.lake} names a lake file ({@code config/lakes/<lake>.yaml},
 * docs/guides/DATA_LAKE_GUIDE.md) the table is the lake file's entry for {@code target.kind}: its location, format, partitioning, promoted
 * columns, vectors, id, date, latest-by, sort, file layout and load mode all come from there, and a key of this file that says
 * otherwise is refused with both values named. A lake that has no entry for the kind is refused: a writer never creates a table its lake
 * file does not describe. {@code --set key.path=value} overrides any key. A value may name an environment variable
 * ({@code ${MINIO_ENDPOINT}}); keys and secrets are never taken from the file: S3 credentials come from the AWS default chain.
 */
record LoadConfig(Source source, Target target, Parallel parallel, Memory memory, Rejects rejects, Report report, boolean lock, Archive archive,
        Guard guard, Map<String, LoadConfig> datasets, String datasetsSummary, ObjectNode tree, com.ash.drishtiplatform.lake.LakeRuntime runtime) {

    /**
     * Archives in the input (DATA_GUIDE.md section 2.7): the name of a folderless archive's dataset ({@code source.dataset}), the caps
     * ({@code source.archive.max-mb}, {@code max-ratio}, {@code max-members}, {@code max-member-mb}, {@code max-line-mb}) and, with several datasets, whether every dataset's rows
     * are read and checked before the first commit ({@code validate: rows}, the default) or only the archives' structure
     * ({@code structure}).
     */
    record Archive(String dataset, ArchiveCaps limits, String validate) {}

    /** The input files and what a row is. */
    record Source(List<String> files, boolean recursive, Map<String, String> storage, String id, String date, LocalDate asOf,
            List<String> promote, List<String> vectors, Map<String, String> flatten, List<String> partitionBy, String latestBy, String dateFrom,
            Map<String, String> set, Map<String, String> slice, String loaderRowsOf) {
        Source(List<String> files, boolean recursive, Map<String, String> storage, String id, String date, LocalDate asOf, List<String> promote,
                List<String> vectors, Map<String, String> flatten, List<String> partitionBy, String latestBy, String dateFrom) {
            this(files, recursive, storage, id, date, asOf, promote, vectors, flatten, partitionBy, latestBy, dateFrom, Map.of(), Map.of(), null);
        }

        /**
         * {@code set}: the connector's constants, stamped into rows that lack the field; {@code slice}: those of them that split a table
         * several connectors write (by column), so a replace takes out only this load's slice of a date ({@link #withSlice}); empty: the
         * table is the load's alone and a replace takes the whole date. {@code loaderRowsOf}: null for documents (one entity a line); for
         * {@code format: loader-rows}, the {@code <domain>/<kind>} the rows must name (each line {@code {domain, kind, id, date, doc,
         * columns}}: the document is {@code doc}, the id {@code id}, the row's own date {@code date}, a promoted value missing from the
         * document taken from {@code columns}).
         */
        Source {
            slice = slice == null ? Map.of() : Map.copyOf(slice);
        }
    }

    /** The load mode that replaces, of each date, only the partitions the input brings ({@code WriteSpec#partitionsOnly}). */
    static final String OVERWRITE_PARTITIONS = "overwrite-partitions";

    record Target(String format, String path, String lake, String domain, String kind, String table, Map<String, String> storage,
            Map<String, String> properties, Map<String, String> iceberg, Layout layout, String loadMode, String batchId, String modeFrom,
            com.ash.drishtiplatform.lake.contract.Contract contract, boolean partitionsOnly) {

        /** Where the load mode came from, in words (the report's {@code modeFrom}). */
        String modeWords() {
            return switch (modeFrom == null ? "rules" : modeFrom) {
                case "given" -> "given (--mode or the .ready file)";
                case "lake" -> "the lake file's entry";
                case "default" -> "the inbox's default-mode";
                default -> "the load rules' default";
            };
        }

        /** The mode as the summary names it: append, overwrite-dates or overwrite-partitions. */
        String modeName() {
            return appends() ? "append" : partitionsOnly ? OVERWRITE_PARTITIONS : "overwrite-dates";
        }

        /** Whether the load adds its rows (load-mode append, each batch committed once) rather than replacing its dates. */
        boolean appends() {
            return LakeTable.APPEND.equals(loadMode);
        }
    }

    /**
     * How a date's rows are laid out: sorted by {@code sortBy} ({@code id} is the row id), cut into files of about {@code fileBytes},
     * row groups of {@code rowGroupBytes} (0: the format's own default), the codecs, and with {@code shardAligned} a new file at a group
     * boundary (the sort columns but the id) once a file holds a quarter of its size.
     */
    record Layout(List<String> sortBy, long fileBytes, long rowGroupBytes, String compression, String vectorCompression, boolean byteStreamSplit,
            boolean shardAligned, boolean float32Vectors) {}

    /** Threads, and how large a range of a plain file one reader takes. */
    record Parallel(int readers, int parsers, int writers, long splitBytes) {}

    /**
     * The memory a load may use, whatever the size of its input: {@code budget} (memory.budget-mb, default half the heap) shared by the
     * reader queue (15%), the parsers' sort buffers (55%) and the writers (30%: merge buffers and open Parquet row groups), unless
     * parallel.queue-mb and memory.sort-buffer-mb say otherwise (within the budget). Rows beyond the sort buffers are spilled to
     * {@code spillDir} as sorted runs; {@code checkSpace} compares the spill folder's free space with an estimate before reading.
     */
    record Memory(long budget, long queueBytes, long sortBytes, long writeBytes, String spillDir, boolean checkSpace) {}

    record Rejects(String file, double maxPct, int keep) {}

    /**
     * The accuracy guards (LOADER.md "Guards"): the date guard, no business date after today in {@code zone} (null: the runtime's
     * business zone) plus {@code futureDays} (0); the drop guard, when {@code maxDropShare} is set, a replace that would leave a date
     * (this load's slice of it) with fewer rows than {@code 1 - maxDropShare} of what it held is refused before anything is written,
     * unless {@code forceDrop}.
     */
    record Guard(int futureDays, java.time.ZoneId zone, Double maxDropShare, boolean forceDrop) {

        static final Guard NONE = new Guard(0, null, null, false);

        /** Today in the guard's business zone (the runtime's when none is given). */
        LocalDate today(com.ash.drishtiplatform.lake.LakeRuntime rt) {
            return zone != null ? com.ash.drishtiplatform.lake.common.FileDates.today(zone) : rt.options().today();
        }
    }

    record Report(String summary, String manifest, String progress, boolean runLog, boolean dryRun) {}

    /** The timestamp field that decides which of an id's records on one date is kept (CLI_REFERENCE.md section 4.13); blank: the last read. */
    static final String DEFAULT_LATEST_BY = "COMPUTED_AT";
    /** {@code source.format} of rows already wrapped with their table: {@code {domain, kind, id, date, doc, columns}} a line. */
    static final String LOADER_ROWS = "loader-rows";
    static final List<String> DEFAULT_SORT = List.of("LEGAL_ENTITY", "DESK", "id");
    private static final Set<String> SECRETS = Set.of("access-key", "secret-key", "s3.access-key", "s3.secret-key", "session-token",
            "s3.session-token", "credential", "token", "password");
    /** The keys every target has; each store adds its own block ({@link com.ash.drishtiplatform.lake.spi.StoreOptions#block}). */
    private static final Set<String> TARGET_COMMON = Set.of("format", "path", "lake", "domain", "kind", "table", "storage-options", "mode", "properties", "layout",
            "batch-id", "default-mode", "contract");
    private static final Map<String, Set<String>> KEYS = Map.of(
            "", Set.of("source", "target", "parallel", "memory", "rejects", "report", "lock", "datasets", "guard"),
            "guard", Set.of("future-days", "zone", "max-drop-share", "force-drop"),
            "source", Set.of("files", "recursive", "storage-options", "format", "id", "date", "as-of", "date-from", "promote", "vectors", "vector", "flatten",
                    "partition-by", "pack", "connector", "latest-by", "dataset", "archive"),
            "source.archive", Set.of("max-mb", "max-ratio", "max-members", "max-member-mb", "max-line-mb", "validate"),
            "target", TARGET_COMMON,
            "target.layout", Set.of("sort-by", "file-size-mb", "row-group-mb", "compression", "vector-compression", "byte-stream-split",
                    "shard-aligned", "vector-type"),
            "parallel", Set.of("readers", "parsers", "writers", "queue-mb", "split-mb"),
            "memory", Set.of("budget-mb", "sort-buffer-mb", "spill-dir", "check-spill-space"),
            "rejects", Set.of("file", "max-pct", "keep"),
            "report", Set.of("summary", "manifest", "progress", "run-log", "dry-run"));

    /** Reads {@code file} (YAML or JSON) and applies {@code overrides} ({@code key.path=value}). */
    static LoadConfig read(com.ash.drishtiplatform.lake.LakeRuntime rt, Path file, List<String> overrides) throws IOException {
        JsonNode root = file == null ? JsonNodeFactory.instance.objectNode() : new YAMLMapper().readTree(Files.readString(file));
        if (root == null || root.isMissingNode() || root.isNull()) {
            root = JsonNodeFactory.instance.objectNode();
        }
        if (!root.isObject()) {
            throw new IllegalArgumentException(file + ": a load configuration is a mapping (source:, target:, ...)");
        }
        ObjectNode tree = (ObjectNode) root;
        for (String o : overrides) {
            set(tree, o);
        }
        return of(rt, tree);
    }

    /** {@code a.b.c=value}: the value read as YAML ({@code [A, B]} is a list, {@code 8} a number). */
    static void set(ObjectNode tree, String kv) throws IOException {
        int eq = kv.indexOf('=');
        if (eq <= 0) {
            throw new IllegalArgumentException("--set " + kv + ": give KEY.PATH=VALUE");
        }
        String[] path = kv.substring(0, eq).trim().split("\\.");
        String text = kv.substring(eq + 1);
        JsonNode value = text.isEmpty() ? JsonNodeFactory.instance.nullNode() : new YAMLMapper().readTree("v: " + text).get("v");
        ObjectNode at = tree;
        for (int i = 0; i < path.length - 1; i++) {
            JsonNode next = at.get(path[i]);
            if (!(next instanceof ObjectNode)) {
                next = at.putObject(path[i]);
            }
            at = (ObjectNode) next;
        }
        at.set(path[path.length - 1], value);
    }

    static LoadConfig of(com.ash.drishtiplatform.lake.LakeRuntime rt, ObjectNode tree) {
        check(rt, "", tree);
        JsonNode ds = tree.get("datasets");
        if (ds != null && !ds.isNull()) {
            Map<String, LoadConfig> each = datasets(rt, tree, ds);
            LoadConfig first = each.values().iterator().next();
            return new LoadConfig(first.source, first.target, first.parallel, first.memory, first.rejects, first.report, first.lock, first.archive,
                    first.guard, each, new Reader(rt).text(tree.path("report"), "summary", null), tree, rt);
        }
        return single(rt, tree);
    }

    /**
     * {@code datasets:} (a list of names, or a mapping of name to its own {@code source:}, {@code target:} and {@code rejects:} keys over
     * the file's): each a table {@code <lake>/<domain>/<name>} (its {@code target.kind} the name unless it gives a kind or table), each
     * configuration read and checked now, before anything is read. A dataset's summary, manifest, progress and rejects files get its
     * name ({@code summary-trade.json}); the summary named is the run's, over every dataset.
     */
    private static Map<String, LoadConfig> datasets(com.ash.drishtiplatform.lake.LakeRuntime rt, ObjectNode tree, JsonNode ds) {
        Map<String, JsonNode> named = new java.util.TreeMap<>(Archives.BY_NAME);
        if (ds.isArray()) {
            ds.forEach(n -> named.put(n.asText().trim(), JsonNodeFactory.instance.objectNode()));
        } else if (ds.isObject()) {
            ds.fields().forEachRemaining(e -> named.put(e.getKey(), e.getValue()));
        } else {
            for (String n : ds.asText().split(",")) {
                if (!n.isBlank()) {
                    named.put(n.trim(), JsonNodeFactory.instance.objectNode());
                }
            }
        }
        if (named.isEmpty()) {
            throw new IllegalArgumentException("datasets: name at least one (a list of names, or name: {target: ...} for each)");
        }
        if (tree.path("target").has("path")) {
            throw new IllegalArgumentException("datasets: each dataset is a table of the lake file target.lake names (its entry for the "
                    + "dataset's name): give target.lake, not target.path");
        }
        Map<String, LoadConfig> out = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> e : named.entrySet()) {
            String name = e.getKey();
            if (!Archives.validName(name)) {
                throw new IllegalArgumentException("datasets." + name + ": a dataset is a table's folder (letters, digits, '.', '_' and '-')");
            }
            ObjectNode own = tree.deepCopy();
            own.remove("datasets");
            ObjectNode t = own.with("target");
            t.remove("kind");
            t.remove("table");
            JsonNode over = e.getValue();
            if (over != null && !over.isNull()) {
                if (!over.isObject()) {
                    throw new IllegalArgumentException("datasets." + name + ": a mapping (source:, target:, rejects:) or nothing");
                }
                over.fieldNames().forEachRemaining(k -> {
                    if (!Set.of("source", "target", "rejects").contains(k)) {
                        throw new IllegalArgumentException("datasets." + name + "." + k + ": a dataset sets source:, target: and rejects: only");
                    }
                });
                merge(own, (ObjectNode) over);
            }
            t = own.with("target");
            if (!t.has("kind") && !t.has("table")) {
                t.put("kind", name);
            }
            ObjectNode rp = own.with("report");
            for (String k : List.of("summary", "manifest", "progress")) {
                if (rp.hasNonNull(k)) {
                    rp.put(k, named(rp.get(k).asText(), name));
                }
            }
            if (own.path("rejects").hasNonNull("file")) {
                own.with("rejects").put("file", named(own.path("rejects").get("file").asText(), name));
            }
            try {
                out.put(name, single(rt, own));
            } catch (IllegalArgumentException x) {
                throw new IllegalArgumentException("datasets." + name + ": " + x.getMessage());
            }
        }
        return out;
    }

    /** {@code /x/summary.json} -> {@code /x/summary-trade.json}. */
    static String named(String file, String dataset) {
        int slash = Math.max(file.lastIndexOf('/'), file.lastIndexOf('\\'));
        int dot = file.lastIndexOf('.');
        return dot > slash ? file.substring(0, dot) + "-" + dataset + file.substring(dot) : file + "-" + dataset;
    }

    private static void merge(ObjectNode into, ObjectNode over) {
        over.fields().forEachRemaining(e -> {
            JsonNode mine = into.get(e.getKey());
            if (mine instanceof ObjectNode m && e.getValue() instanceof ObjectNode o) {
                merge(m, o);
            } else {
                into.set(e.getKey(), e.getValue().deepCopy());
            }
        });
    }

    /** This configuration as a dry run (read and checked, nothing written, no run log). */
    LoadConfig dryRun() {
        Report r = new Report(report.summary(), report.manifest(), report.progress(), false, true);
        return new LoadConfig(source, target, parallel, memory, rejects, r, lock, archive, guard, datasets, datasetsSummary, tree, runtime);
    }

    /**
     * The load's slice of a shared table (DATA_LAKE_GUIDE.md section 5.1): when other connectors of the pack (a module's templates, a
     * site's {@code lake-tables:} over them) write the same table as this load (WSS, SwapOne and ICI into {@code trading.trades_shared}),
     * the connector's {@code set:} constants that are a partition column (Delta) or a promoted column (Iceberg, partitioned by date alone;
     * files)
     * split it, and a replace takes out only this load's slice of each date. A shared table with no such column refuses a replace: it would
     * take out the other connectors' rows of the date.
     */
    static Source withSlice(com.ash.drishtiplatform.lake.LakeRuntime rt, Source src, String packDir, String connector, String kind, String table, String format, String loadMode) {
        if (packDir == null || connector == null || kind == null || src.set().isEmpty()) {
            return src;
        }
        List<String> sharing = new ArrayList<>();
        try {
            Map<String, String> tableOf = new LinkedHashMap<>();
            for (PackEntry.PackTable x : PackEntry.tables(rt, Path.of(packDir))) {
                if (x.kind().equals(kind)) {
                    tableOf.put(x.connector(), siteTable(rt, x.connector(), x.table()));
                }
            }
            String mine = table != null ? table.substring(table.lastIndexOf('.') + 1) : tableOf.get(connector);
            if (mine == null) {
                return src;
            }
            tableOf.forEach((c, t) -> {
                if (t.equals(mine) || c.equals(connector)) {
                    sharing.add(c);
                }
            });
        } catch (IOException | RuntimeException e) {
            return src;
        }
        if (sharing.size() < 2) {
            return src;
        }
        boolean byPromoted = !Stores.capabilities(rt, format).supports(com.ash.drishtiplatform.lake.spi.Capability.PARTITION_BY_COLUMNS);       // Iceberg (partitioned by date alone) and files: a promoted column too
        List<String> columns = (byPromoted ? java.util.stream.Stream.concat(src.partitionBy().stream(), src.promote().stream()).toList()
                : src.partitionBy()).stream().map(RowPlan::column).toList();
        Map<String, String> slice = TargetRules.slice(src.set(), columns);
        if (slice.isEmpty() && !LakeTable.APPEND.equals(loadMode)) {
            throw new IllegalArgumentException("the table of connector " + connector + " is shared by " + String.join(", ", sharing.stream().sorted().toList())
                    + ": a replace would take out the other connectors' rows of the date; split it by the connector's set: column "
                    + String.join(", ", src.set().keySet()) + " (" + (byPromoted ? "promote:" : "partition-by:")
                    + " in the lake file's entry), or give each connector its own table (DATA_LAKE_GUIDE.md section 16.2)");
        }
        return new Source(src.files(), src.recursive(), src.storage(), src.id(), src.date(), src.asOf(), src.promote(), src.vectors(), src.flatten(),
                src.partitionBy(), src.latestBy(), src.dateFrom(), src.set(), slice, src.loaderRowsOf());
    }

    /** A connector's table as the site's own connector file names it ({@code settings.lake-tables}, its first entry's table), else the template's. */
    private static String siteTable(com.ash.drishtiplatform.lake.LakeRuntime rt, String connector, String template) {
        Path f = rt.roots().connectors().resolve(connector + ".yaml");
        if (!Files.isRegularFile(f)) {
            return template;
        }
        try {
            JsonNode n = new YAMLMapper().readTree(Files.readString(f)).path("settings").path("lake-tables");
            String first = n.isTextual() ? n.asText().split(",")[0].trim() : null;
            return first == null || first.isEmpty() ? template : first.substring(first.lastIndexOf('.') + 1);
        } catch (IOException | RuntimeException e) {
            return template;
        }
    }

    /** {@code target.layout.vector-type}: {@code double} (the default) or {@code float32}; whether a new table's vectors are float32. */
    private static boolean vectorType(String v) {
        return switch (v.strip().toLowerCase(Locale.ROOT)) {
            case "double", "float64" -> false;
            case "float32", "float" -> true;
            default -> throw new IllegalArgumentException("target.layout.vector-type " + v + ": give double (the default) or float32");
        };
    }

    private static LoadConfig single(com.ash.drishtiplatform.lake.LakeRuntime rt, ObjectNode tree) {
        Reader r = new Reader(rt);
        JsonNode s = tree.path("source");
        JsonNode t = tree.path("target");
        JsonNode l = t.path("layout");
        JsonNode p = tree.path("parallel");
        JsonNode mem = tree.path("memory");
        JsonNode rj = tree.path("rejects");
        JsonNode rp = tree.path("report");
        check(rt, "source", s);
        check(rt, "target", t);
        check(rt, "target.layout", l);
        check(rt, "parallel", p);
        check(rt, "memory", mem);
        check(rt, "rejects", rj);
        check(rt, "report", rp);
        check(rt, "source.archive", s.path("archive"));
        String format = r.text(s, "format", "jsonl").toLowerCase(Locale.ROOT);
        if (!format.equals("jsonl") && !format.equals("ndjson") && !format.equals(LOADER_ROWS)) {
            throw new IllegalArgumentException("source.format " + format + ": the loader reads JSON Lines (jsonl: a document a line), or "
                    + "loader rows (loader-rows: {domain, kind, id, date, doc, columns} a line)");
        }
        String loaderRowsOf = null;
        if (format.equals(LOADER_ROWS)) {
            String d = r.text(t, "domain", null);
            String k = r.text(t, "kind", null);
            if (d == null || k == null) {
                throw new IllegalArgumentException("source.format loader-rows: name target.domain and target.kind (the rows of other tables are rejected)");
            }
            loaderRowsOf = d + "/" + k;
        }
        List<String> files = r.list(s, "files");
        if (files.isEmpty()) {
            throw new IllegalArgumentException("source.files: name the input (a file, a folder, a glob such as /data/pv/*.jsonl.gz or s3://bucket/pv/*.jsonl)");
        }
        String asOfText = r.text(s, "as-of", null);
        LocalDate asOf;
        try {
            asOf = asOfText == null ? null : LocalDate.parse(asOfText);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("source.as-of " + asOfText + ": give YYYY-MM-DD");
        }
        String date = r.text(s, "date", null);
        String dateFrom = r.text(s, "date-from", "auto").toLowerCase(Locale.ROOT);
        if (!dateFrom.equals("auto") && !dateFrom.equals("name")) {
            throw new IllegalArgumentException("source.date-from " + dateFrom + ": auto (a file's business date: source.as-of, else the date in "
                    + "its name, <table>.<YYYY-MM-DD>.jsonl, else the business today; the default) or name (a name without a date is refused)");
        }
        // a pack (as lake build --pack): its connector's domain, table, layout columns, vectors and flattened fields, its ingest key and date
        String packDir = r.text(s, "pack", null);
        PackEntry pack = null;
        if (packDir != null) {
            String kind = r.text(t, "kind", null);
            if (kind == null) {
                throw new IllegalArgumentException("source.pack needs target.kind (the kind whose layout the pack gives)");
            }
            try {
                pack = PackEntry.read(rt, Path.of(packDir), kind, r.text(s, "connector", null));
            } catch (IOException e) {
                throw new IllegalArgumentException("source.pack " + packDir + ": " + e.getMessage());
            }
            if (date == null) {
                date = pack.date();                 // a row's own date field: only counted when it differs from its file's date
            }
        }
        // a lake file's entry (target.lake naming config/lakes/<lake>.yaml): everything of the table from there, nothing contradicted here
        String lakeRef = r.text(t, "lake", null);
        Lake lake = null;
        LakeTable entry = null;
        if (lakeRef != null && isLakeName(rt, lakeRef)) {
            lake = Lakes.read(rt, Lakes.sources(rt)).get(lakeRef);
            refuseUnmanaged(lake);
            String kind = r.text(t, "kind", null);
            if (kind == null) {
                throw new IllegalArgumentException("target.kind: name the kind whose table of lake " + lakeRef + " this load writes");
            }
            entry = lake.require(r.text(t, "domain", null), kind, r.text(t, "table", null));
            date = agree(entry, "date", date, entry.date());
            if (s.has("partition-by")) {
                agree(entry, "partition-by", r.list(s, "partition-by"), entry.partitionBy());
            }
        } else if (lakeRef != null && !lakeRef.isBlank()) {
            throw new IllegalArgumentException(folderLake(rt, lakeRef, r.text(t, "domain", null), r.text(t, "table", r.text(t, "kind", null))));
        }
        List<String> vectors = new ArrayList<>(r.list(s, "vectors"));
        vectors.addAll(r.list(s, "vector"));
        List<String> promote = r.list(s, "promote");
        Map<String, String> flatten = new java.util.LinkedHashMap<>();
        String id = r.text(s, "id", null);
        String latestBy = r.text(s, "latest-by", null);
        if (entry != null) {
            promote = s.has("promote") ? agree(entry, "promote", promote, entry.promote()) : entry.promote();
            vectors = s.has("vectors") || s.has("vector") ? agree(entry, "vectors", vectors, entry.vectors()) : entry.vectors();
            flatten.putAll(entry.flatten());
            if (flatten.isEmpty() && pack != null) {             // a lake entry without flatten: the pack's (its ingest block), as lake build
                flatten.putAll(pack.flatten());
            }
            // the id: source.id (--key, a .ready file's key:) agreeing with the entry's; an entry with none takes the pack's key (its
            // ingest key, else its data contract's), so a table created by its first load does not reject every row for want of an id
            id = id != null ? agree(entry, "id", id, entry.id() == null ? id : entry.id()) : entry.id() != null ? entry.id() : pack == null ? null : pack.key();
            latestBy = latestBy != null ? agree(entry, "latest-by", latestBy, entry.latestBy() == null ? latestBy : entry.latestBy()) : entry.latestBy();
        } else if (pack != null) {
            promote = s.has("promote") ? promote : pack.promote();
            vectors = s.has("vectors") || s.has("vector") ? vectors : pack.vectors();
            flatten.putAll(s.has("flatten") ? Map.of() : pack.flatten());
            id = id != null ? id : pack.key();
            latestBy = latestBy != null ? latestBy : pack.latestBy();
        }
        if (entry == null) {
            flatten.putAll(r.map(s.path("flatten"), "source.flatten"));
        } else if (s.has("flatten")) {
            agree(entry, "flatten", r.map(s.path("flatten"), "source.flatten"), entry.flatten());
        }
        // the connector's set: constants, stamped into every stored row that lacks the field (a shared table then splits by where:)
        Map<String, String> constants = new java.util.LinkedHashMap<>();
        if (packDir != null) {
            try {
                constants.putAll(PackEntry.constants(rt, Path.of(packDir), r.text(s, "connector", null)));
            } catch (IOException e) {
                throw new IllegalArgumentException("source.pack " + packDir + ": " + e.getMessage());
            }
        }
        Map<String, String> sourceStorage = storage(r, s.path("storage-options"), "source.storage-options");
        Source src = new Source(files, r.bool(s, "recursive", false), sourceStorage, id == null ? "id" : id, date, asOf, promote, vectors, flatten,
                entry != null ? entry.partitionBy() : r.list(s, "partition-by"), latestBy == null ? DEFAULT_LATEST_BY : latestBy.strip(), dateFrom,
                constants, Map.of(), loaderRowsOf);

        String tf =r.text(t, "format", entry != null ? entry.format() : Stores.DEFAULT_FORMAT).toLowerCase(Locale.ROOT);
        if (entry != null) {
            agree(entry, "format", tf, entry.format());
        }
        if (!Stores.isBuiltIn(tf) && r.runtime().store(tf).isEmpty()) {
            throw new IllegalArgumentException("target.format " + tf + ": delta, iceberg, files, postgres, aerospike or a format whose store the runtime registers");
        }
        // the load mode (docs/guides/DATA_LAKE_GUIDE.md section 5): target.mode (--mode, a .ready file's mode:), else the lake file's
        // entry (the table's default), else target.default-mode (the data inbox's default-mode), else append; replace-date
        // replaces each business date
        String given = r.text(t, "mode", null);
        String fallback = r.text(t, "default-mode", null);
        String modeFrom = given != null ? "given" : entry != null ? "lake" : fallback != null ? "default" : "rules";
        String mode = (given != null ? given : entry != null ? (entry.appends() ? "append" : "replace-date") : fallback != null ? fallback : "append")
                .toLowerCase(Locale.ROOT);
        try {
            mode = LoadModes.canonical(mode, given != null || fallback != null);   // the lake file's own entry word is read quietly
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("target." + e.getMessage().replaceFirst("^load mode ", "mode "));
        }
        boolean partitionsOnly = mode.equals(OVERWRITE_PARTITIONS);
        String loadMode = mode.equals("append") ? LakeTable.APPEND : LakeTable.REPLACE;
        // target.batch-id names the batch: an append of it is committed once (a retried load of the same batch is skipped); the data
        // inbox names every file's. Without one an append is not guarded against a second run (each run's rows carry their _load_id)
        String batchId = r.text(t, "batch-id", null);
        if (batchId != null && batchId.isBlank()) {
            batchId = null;
        }
        src = withSlice(rt, src, packDir, r.text(s, "connector", null), r.text(t, "kind", null), r.text(t, "table", null), tf, loadMode);
        Map<String, String> targetStorage =t.has("storage-options") ? storage(r, t.path("storage-options"), "target.storage-options") : sourceStorage;
        // the format's own options: Iceberg's catalog (target.iceberg) or a postgres or aerospike lake's database (target.database), both handed to the store
        com.ash.drishtiplatform.lake.spi.StoreOptions storeOptions = Stores.options(r.runtime(), tf);
        String block = storeOptions.block();
        Map<String, String> iceberg = block.isEmpty() ? Map.of() : r.map(t.path(block), "target." + block);
        iceberg.keySet().stream().filter(k -> (SECRETS.contains(k) || storeOptions.secrets().contains(k)) && !isReference(t.path(block).path(k).asText())).findFirst().ifPresent(k -> {
            throw new IllegalArgumentException("target." + block + "." + k + ": a secret is never written in the file; give ${AN_ENVIRONMENT_VARIABLE}");
        });
        if (entry != null) {                                // the lake file's layout where this file gives none; a different value is refused
            ObjectNode lo = l instanceof ObjectNode o ? o : t instanceof ObjectNode to ? to.putObject("layout") : JsonNodeFactory.instance.objectNode();
            if (l.has("sort-by")) {
                agree(entry, "sort-by", r.list(l, "sort-by"), entry.sortBy());
            } else if (!entry.sortBy().isEmpty()) {
                entry.sortBy().forEach(x -> lo.withArray("sort-by").add(x));
            }
            for (String k : List.of("file-size-mb", "row-group-mb", "compression", "vector-compression")) {
                String mine = entry.layout().get(k);
                if (mine != null && l.has(k)) {
                    agree(entry, k, r.text(l, k, null), mine);
                } else if (mine != null) {
                    lo.put(k, mine);
                }
            }
            l = lo;
        }
        List<String> sortBy = l.has("sort-by") || pack == null ? r.list(l, "sort-by") : pack.sortBy();      // the pack's layout.<kind>.sort-by when not set
        Layout layout = new Layout(sortBy, mb(r, l, "file-size-mb", 256), l.has("row-group-mb") && !r.text(l, "row-group-mb", "auto").equals("auto")
                ? mb(r, l, "row-group-mb", 1) : 0, r.text(l, "compression", "auto").toLowerCase(Locale.ROOT),
                r.text(l, "vector-compression", "zstd").toLowerCase(Locale.ROOT), r.bool(l, "byte-stream-split", true), r.bool(l, "shard-aligned", true),
                vectorType(r.text(l, "vector-type", "double")));
        String domain = r.text(t, "domain", entry != null ? entry.domain() : pack == null ? null : pack.domain());
        String table = r.text(t, "table", entry != null ? entry.folder() : pack == null ? null : pack.table());
        String path = r.text(t, "path", null);
        Map<String, String> props = r.map(t.path("properties"), "target.properties");
        if (entry != null) {
            if (path != null) {
                agree(entry, "path", path, lake.location(entry));
            }
            path = lake.location(entry);
            Map<String, String> lakeStorage = new LinkedHashMap<>();
            lake.storage().forEach((k, v) -> lakeStorage.put(k.startsWith("s3.") || k.startsWith("tls.") || k.startsWith("proxy.") ? k : "s3." + k, v));
            if (!t.has("storage-options")) {
                targetStorage = lakeStorage;
            }
            Map<String, String> merged = new LinkedHashMap<>(entry.properties());
            String interval = entry.maintenance().get("checkpoint-interval");       // the lake file's maintenance: a Delta table's property
            if (interval != null && !interval.isBlank() && entry.format().equals(DeltaStore.FORMAT)) {
                merged.putIfAbsent("delta.checkpointInterval", interval.trim());
            }
            merged.putAll(props);
            props = merged;
            if (!block.isEmpty() && !lake.options(block).isEmpty()) {
                Map<String, String> merged2 = new LinkedHashMap<>(lake.options(block));
                merged2.putAll(iceberg);
                iceberg = merged2;
            }
        }
        if (entry == null && path != null) {
            refuseUnmanagedRoot(rt, path);
        }
        props = com.ash.drishtiplatform.lake.spi.TableProperties.forStore(tf, props);     // the product's names as the format's own (TableProperties)
        Target tgt = new Target(tf, path, r.text(t, "lake", null), domain, r.text(t, "kind", null), table, targetStorage, props, iceberg, layout,
                loadMode, batchId, modeFrom, contract(r.text(t, "contract", null)), partitionsOnly);
        if (tgt.path() == null) {
            throw new IllegalArgumentException("target: give lake (a lake file's name, with kind) or path (the table's folder)");
        }
        int cores = Runtime.getRuntime().availableProcessors();
        Parallel par = new Parallel(r.threads(p, "readers", cores), r.threads(p, "parsers", cores), r.threads(p, "writers", Math.min(8, cores)),
                mb(r, p, "split-mb", 256));
        Memory memory = memory(r, mem, p, Runtime.getRuntime().maxMemory());
        Rejects rej = new Rejects(r.text(rj, "file", null), rj.has("max-pct") ? rj.get("max-pct").asDouble() : 100.0, rj.path("keep").asInt(50));
        Report rep = new Report(r.text(rp, "summary", null), r.text(rp, "manifest", null), r.text(rp, "progress", null), r.bool(rp, "run-log", true),
                r.bool(rp, "dry-run", false));
        Guard guard = guard(r, tree.path("guard"));
        if (partitionsOnly && guard.maxDropShare() != null && !guard.forceDrop()) {
            throw new IllegalArgumentException("guard.max-drop-share counts whole dates; target.mode overwrite-partitions replaces some partitions "
                    + "of a date: give one of them");
        }
        return new LoadConfig(src, tgt, par, memory, rej, rep, tree.path("lock").asBoolean(true), archive(r, s), guard, Map.of(),
                null, tree, rt);
    }

    /** {@code guard:} ({@link Guard}): {@code future-days}, {@code zone}, {@code max-drop-share}, {@code force-drop}. */
    static Guard guard(Reader r, JsonNode g) {
        int future;
        try {
            future = Integer.parseInt(r.text(g, "future-days", "0").strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("guard.future-days " + r.text(g, "future-days", "") + ": a whole number of days, 0 or more");
        }
        if (future < 0) {
            throw new IllegalArgumentException("guard.future-days " + future + ": 0 or more (0: no business date after today)");
        }
        String zoneText = r.text(g, "zone", null);
        java.time.ZoneId zone = null;
        if (zoneText != null && !zoneText.isBlank()) {
            try {
                zone = java.time.ZoneId.of(zoneText.strip());
            } catch (java.time.DateTimeException e) {
                throw new IllegalArgumentException("guard.zone " + zoneText + ": not a time zone (America/New_York, Europe/London, UTC)");
            }
        }
        Double share = null;
        String shareText = r.text(g, "max-drop-share", null);
        if (shareText != null && !shareText.isBlank()) {
            try {
                share = Double.valueOf(shareText.strip());
            } catch (NumberFormatException e) {
                share = Double.NaN;
            }
            if (!(share >= 0 && share <= 1)) {
                throw new IllegalArgumentException("guard.max-drop-share " + shareText + ": a share between 0 and 1 (0.5: half a date's rows)");
            }
        }
        return new Guard(future, zone, share, r.bool(g, "force-drop", false));
    }

    /**
     * {@code target.contract}: the data contract every row is checked against before the first write (a row that breaks it is rejected
     * with the first problem: {@code com.ash.drishtiplatform.lake.contract.ContractChecker}); an absolute path to the contract file, read now.
     */
    static com.ash.drishtiplatform.lake.contract.Contract contract(String file) {
        if (file == null || file.isBlank()) {
            return null;
        }
        Path f = Path.of(file.strip());
        if (!f.isAbsolute()) {
            throw new IllegalArgumentException("target.contract " + file + ": give the contract file's absolute path");
        }
        try {
            return com.ash.drishtiplatform.lake.contract.Contract.read(f);
        } catch (IOException | RuntimeException e) {
            throw new IllegalArgumentException("target.contract " + file + ": cannot be read (" + e.getMessage() + ")");
        }
    }

    /** A load never writes into a lake that is not Drishti's to write to ({@code managed: false}: a source root, a folder or bucket someone else owns). */
    static void refuseUnmanaged(Lake lake) {
        if (!lake.managed()) {
            throw new IllegalArgumentException("target.lake " + lake.name() + ": this lake is unmanaged (managed: false in its lake file): it is a folder or bucket "
                    + "that is read, never written to, so no load writes into it. Load into a managed lake, or remove managed: false from its lake file if "
                    + "Drishti is to own it");
        }
    }

    /** As {@link #refuseUnmanaged}, for a load that names a table's folder ({@code target.path}) at or inside the root of an unmanaged lake. */
    static void refuseUnmanagedRoot(com.ash.drishtiplatform.lake.LakeRuntime rt, String path) {
        Lakes all;
        try {
            all = Lakes.read(rt, Lakes.sources(rt));
        } catch (RuntimeException e) {
            return;                                     // lake files that cannot be read are reported where they are read
        }
        String p = norm(path);
        for (Lake l : all.all().values()) {
            if (l.managed() || l.inMemory() || l.root() == null) {
                continue;
            }
            String root = norm(l.root());
            if (!root.isEmpty() && (p.equals(root) || p.startsWith(root + "/"))) {
                throw new IllegalArgumentException("target.path " + path + ": this folder is inside the root of lake " + l.name() + ", which is unmanaged "
                        + "(managed: false): it is read, never written to, so no load writes into it");
            }
        }
    }

    private static String norm(String path) {
        String r = path.replace('\\', '/');
        if (!r.contains("://")) {
            try {
                r = java.nio.file.Path.of(r).toAbsolutePath().normalize().toString().replace('\\', '/');
            } catch (RuntimeException e) {
                // a path the platform cannot parse is compared as written
            }
        }
        return r.length() > 1 && r.endsWith("/") ? r.substring(0, r.length() - 1) : r;
    }

    /** Whether {@code target.lake} is a lake file's name (a plain name; anything else is refused by {@link #folderLake}). */
    static boolean isLakeName(com.ash.drishtiplatform.lake.LakeRuntime rt, String ref) {
        return ref.matches("[a-z0-9][a-z0-9_-]*");        // ./data/delta, /lake, s3://bucket/delta: not a name (refused: folderLake)
    }

    /** A value of the load file that the lake file also gives: they must be the same, else the load is refused naming both. */
    static <T> T agree(LakeTable entry, String key, T mine, T lakes) {
        if (mine != null && lakes != null && !mine.equals(lakes)) {
            throw new IllegalArgumentException(key + " " + mine + " differs from " + lakes + ", the " + key + " of table " + entry.name()
                    + " in its lake file: the lake file decides (docs/guides/DATA_LAKE_GUIDE.md); remove " + key + " from the load or correct the lake file");
        }
        return mine != null ? mine : lakes;
    }

    /**
     * The refusal of a {@code target.lake} that is not a lake file's name (a folder, a URL): the two forms a target has, a lake file's
     * name ({@code <lakes dir>/<name>.yaml}, STORAGE.md) or the table's own folder ({@code target.path}).
     */
    static String folderLake(com.ash.drishtiplatform.lake.LakeRuntime rt, String ref, String domain, String table) {
        String r = ref.replace('\\', '/');
        r = r.length() > 1 && r.endsWith("/") ? r.substring(0, r.length() - 1) : r;
        return "target.lake " + ref + " is not a lake file's name: target.lake names a lake of the lakes folder (lake.lakes.dir; target.lake: "
                + "<name>, its file <name>.yaml), or give the table's folder as target.path (" + r + "/" + (domain == null ? "<domain>" : domain) + "/"
                + (table == null ? "<kind>" : table) + "); a folder is not a lake (LOADER.md, STORAGE.md)";
    }

    /** {@code source.dataset} and {@code source.archive.*}: the caps' defaults from lake.archive.max-mb, max-ratio, max-members, max-member-mb, max-line-mb. */
    private static Archive archive(Reader r, JsonNode s) {
        JsonNode a = s.path("archive");
        ArchiveCaps d = ArchiveCaps.from(k -> com.ash.drishtiplatform.tools.settings.Placeholders.lookup(k, r.env()));
        long maxBytes = a.has("max-mb") ? mb(r, a, "max-mb", 1) : d.maxBytes();
        double ratio = a.has("max-ratio") ? Double.parseDouble(r.text(a, "max-ratio", "0")) : d.maxRatio();
        int members = a.has("max-members") ? Integer.parseInt(r.text(a, "max-members", "0")) : d.maxMembers();
        long memberBytes = a.has("max-member-mb") ? mb(r, a, "max-member-mb", 1) : d.maxMemberBytes();
        long lineBytes = a.has("max-line-mb") ? mb(r, a, "max-line-mb", 1) : d.maxLineBytes();
        if (ratio <= 0 || members <= 0 || maxBytes <= 0 || memberBytes <= 0 || lineBytes <= 0) {
            throw new IllegalArgumentException("source.archive: max-mb, max-ratio, max-members, max-member-mb and max-line-mb must be more than 0");
        }
        String validate = r.text(a, "validate", "rows").toLowerCase(Locale.ROOT);
        if (!validate.equals("rows") && !validate.equals("structure")) {
            throw new IllegalArgumentException("source.archive.validate " + validate + ": rows (every dataset read and checked before the first "
                    + "commit) or structure (the archives' listing only)");
        }
        String dataset = r.text(s, "dataset", null);
        if (dataset != null && !Archives.validName(dataset)) {
            throw new IllegalArgumentException("source.dataset " + dataset + ": a table's folder name (letters, digits, '.', '_' and '-')");
        }
        return new Archive(dataset, new ArchiveCaps(maxBytes, ratio, members, memberBytes, lineBytes), validate);
    }

    /** The budget and its shares; an explicit queue or sort buffer must fit in it with room for the writers. */
    static Memory memory(Reader r, JsonNode mem, JsonNode par, long heap) {
        boolean given = mem.has("budget-mb") && !r.text(mem, "budget-mb", "auto").equals("auto");
        long budget = given ? mb(r, mem, "budget-mb", 1) : heap / 2;
        long queue = par.has("queue-mb") ? mb(r, par, "queue-mb", 1) : budget * 15 / 100;
        long sort = mem.has("sort-buffer-mb") && !r.text(mem, "sort-buffer-mb", "auto").equals("auto") ? mb(r, mem, "sort-buffer-mb", 1) : budget * 55 / 100;
        long write = budget - queue - sort;
        if (write < budget / 10) {
            throw new IllegalArgumentException("parallel.queue-mb and memory.sort-buffer-mb leave the writers less than a tenth of memory.budget-mb ("
                    + budget / 1048576 + " MB): lower them or raise the budget");
        }
        if (given && budget > heap * 9 / 10) {
            throw new IllegalArgumentException("memory.budget-mb " + budget / 1048576 + " is more than nine tenths of the heap (" + heap / 1048576
                    + " MB): raise -Xmx or lower the budget");
        }
        return new Memory(budget, queue, sort, write, r.text(mem, "spill-dir", null), r.bool(mem, "check-spill-space", true));
    }

    /** The table's location: {@code path}, else {@code <lake>/<domain>/<table or kind>}. */
    String tablePath() {
        return trim(target.path());                    // a lake file's name gives its entry's location (single)
    }

    /** The lake root (for the run log and the lock): the table's grandparent. */
    String lakeRoot() {
        String p = tablePath();
        int a = p.lastIndexOf('/');
        int b = a > 0 ? p.lastIndexOf('/', a - 1) : -1;
        return b > 0 ? p.substring(0, b) : p;
    }

    /** The table's domain and name ({@code <domain>/<table>}). */
    String[] domainAndTable() {
        String p = tablePath();
        int a = p.lastIndexOf('/');
        int b = a > 0 ? p.lastIndexOf('/', a - 1) : -1;
        String table = p.substring(a + 1);
        String domain = target.domain() != null ? target.domain() : b >= 0 ? p.substring(b + 1, a) : "";
        return new String[] {domain, table};
    }

    private static String trim(String p) {
        String s = p.replace('\\', '/');
        return s.length() > 1 && s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    private static boolean isReference(String v) {
        return v.startsWith("${") && v.endsWith("}");
    }

    private static void check(com.ash.drishtiplatform.lake.LakeRuntime runtime, String section, JsonNode n) {
        if (n.isMissingNode() || n.isNull()) {
            return;
        }
        if (!n.isObject()) {
            throw new IllegalArgumentException((section.isEmpty() ? "the file" : section) + ": a mapping of keys");
        }
        Set<String> known = KEYS.get(section);
        if (section.equals("target")) {
            Set<String> all = new java.util.TreeSet<>(known);
            all.addAll(Stores.blocks(runtime));
            known = all;
        }
        Set<String> allowed = known;
        n.fieldNames().forEachRemaining(k -> {
            if (!allowed.contains(k)) {
                throw new IllegalArgumentException((section.isEmpty() ? "" : section + ".") + k + " is not a key of the loader (" + String.join(", ",
                        allowed.stream().sorted().toList()) + "); docs/guides/CLI_REFERENCE.md section 4.13 lists them");
            }
        });
    }

    /** S3 options: {@code region}, {@code endpoint}, {@code path-style}, {@code read-block-kb} (and {@code tls.*}, {@code proxy.*}) as {@code s3.*}. */
    private static Map<String, String> storage(Reader r, JsonNode n, String where) {
        Map<String, String> raw = r.map(n, where);
        Map<String, String> out = new LinkedHashMap<>();
        raw.forEach((k, v) -> {
            if (SECRETS.contains(k)) {
                throw new IllegalArgumentException(where + "." + k + ": keys are never put in the file; the AWS default chain gives them "
                        + "(AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, a profile, an instance role)");
            }
            out.put(k.startsWith("s3.") || k.startsWith("tls.") || k.startsWith("proxy.") ? k : "s3." + k, v);
        });
        return out;
    }

    static long mb(Reader r, JsonNode n, String key, double dflt) {
        JsonNode v = n.get(key);
        double mb = v == null || v.isNull() ? dflt : v.isNumber() ? v.asDouble() : Double.parseDouble(r.expand(v.asText()));
        if (mb <= 0) {
            throw new IllegalArgumentException(key + " must be more than 0");
        }
        return (long) (mb * 1024 * 1024);
    }

    /** Reads values with {@code ${VAR}} expanded. */
    record Reader(com.ash.drishtiplatform.lake.LakeRuntime runtime) {

        /** The settings references are resolved with: the runtime's. */
        Function<String, String> env() {
            return runtime.settings();
        }

        /** Every {@code ${key}} / {@code ${key:-default}} through the one resolver (com.ash.drishtiplatform.tools.settings.Placeholders), this reader's view. */
        String expand(String s) {
            return com.ash.drishtiplatform.tools.settings.Placeholders.require(s, env());
        }

        String text(JsonNode n, String key, String dflt) {
            JsonNode v = n.get(key);
            if (v == null || v.isNull()) {
                return dflt;
            }
            String s = expand(v.asText()).trim();
            return s.isEmpty() ? dflt : s;
        }

        boolean bool(JsonNode n, String key, boolean dflt) {
            JsonNode v = n.get(key);
            return v == null || v.isNull() ? dflt : v.isBoolean() ? v.asBoolean() : Boolean.parseBoolean(expand(v.asText()).trim());
        }

        /** A list, or one comma-separated text. */
        List<String> list(JsonNode n, String key) {
            JsonNode v = n.get(key);
            List<String> out = new ArrayList<>();
            if (v == null || v.isNull()) {
                return out;
            }
            if (v.isArray()) {
                v.forEach(x -> {
                    String s = expand(x.asText()).trim();
                    if (!s.isEmpty()) {
                        out.add(s);
                    }
                });
                return out;
            }
            for (String s : expand(v.asText()).split(",")) {
                if (!s.isBlank()) {
                    out.add(s.trim());
                }
            }
            return out;
        }

        Map<String, String> map(JsonNode n, String where) {
            Map<String, String> out = new LinkedHashMap<>();
            if (n.isMissingNode() || n.isNull()) {
                return out;
            }
            if (!n.isObject()) {
                throw new IllegalArgumentException(where + ": a mapping of keys");
            }
            n.fields().forEachRemaining(e -> out.put(e.getKey(), e.getValue().isNull() ? "" : expand(e.getValue().asText())));
            return out;
        }

        int threads(JsonNode n, String key, int auto) {
            String v = text(n, key, "auto");
            int t = v.equals("auto") ? auto : Integer.parseInt(v);
            if (t < 1) {
                throw new IllegalArgumentException("parallel." + key + " must be at least 1 (or auto)");
            }
            return t;
        }
    }
}
