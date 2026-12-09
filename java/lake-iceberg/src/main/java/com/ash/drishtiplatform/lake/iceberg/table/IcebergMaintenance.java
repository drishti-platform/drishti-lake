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
package com.ash.drishtiplatform.lake.iceberg.table;

import com.ash.drishtiplatform.tools.time.LoadGuard;
import com.ash.drishtiplatform.lake.common.RowRetention;
import com.ash.drishtiplatform.lake.iceberg.table.KindTable.Day;
import com.ash.drishtiplatform.lake.iceberg.table.KindTable.Layout;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/**
 * Keeps Iceberg tables bounded and in {@link IcebergLayout}: {@code java -cp <plugin classpath>
 * com.ash.drishtiplatform.lake.iceberg.table.IcebergMaintenance [root] --domain D[,D…] [options]} (run nightly, from cron or a
 * scheduler). Each step is an ordinary Iceberg commit, so readers never see a half-done change:
 *
 * <ul>
 *   <li>{@code --keep-days N}: deletes the business days older than the table's newest N on or before
 *       {@code --as-of} (today; a day after it is neither counted nor deleted), a metadata-only delete of whole
 *       partitions; it refuses to delete more than {@code --max-drop-share} (0.5) of a table's rows without
 *       {@code --force-drop} ({@link LoadGuard});</li>
 *   <li>{@code --ttl 8h --on FIELD --max-rows N}: the table's row retention (DATA_LAKE_GUIDE.md, Row retention): rows older than the ttl by the
 *       field (without {@code --on}: the {@code arrived_at} column, else the business date) and beyond the newest N are removed, each business
 *       day holding such rows rewritten without them, one commit a day (snapshots expire after, by {@code --expire-hours});</li>
 *   <li>{@code --relayout}: rewrites, sorted by id into files of the table's {@code file-rows}, each business day that
 *       drifted from the layout (an append whose ids overlap the day's files, a file over {@code file-rows}, more files
 *       than needed, delete files, a promoted column missing from a file); {@code --force} rewrites every day;
 *       {@code --columns kind:path,path} adds promoted columns, filled from the documents;</li>
 *   <li>{@code --rewrite-manifests}: regroups the manifests one per month, so planning a seven-year table opens a
 *       few dozen manifests instead of one per daily commit;</li>
 *   <li>{@code --expire-hours H} (168): expires snapshots older than that (keeping the current one) and deletes the
 *       files only they referenced; time travel reaches back that far;</li>
 *   <li>{@code --remove-orphans --older-than-hours H} (72, the least it takes): deletes the files under each table's location that no
 *       snapshot references and that are older than H hours ({@link OrphanFiles}: what a load that died before its commit left).</li>
 * </ul>
 *
 * <p>{@code --floor-days D} is the retention floor of Admin → Lakes ({@code tools/lake/maintconfig.py}: the {@code risk} and
 * {@code risk-results} domains keep 7 years, 2,557 days): keep-days never drops a business date within D days of {@code --as-of},
 * and expiry never removes a snapshot younger than D days, whatever the other options say. {@code --dry-run} commits nothing and
 * deletes nothing: it says which dates keep-days would drop and which orphans would go. {@code --json} prints one line of JSON a
 * table (its files, MB, dates and snapshots before and after, and what each step did), which {@code lake maintain} reads.
 *
 * <p>Catalog options: {@code --engine native|library|auto} (as the connector's; {@code native}, drishti-iceberg,
 * needs no Hadoop), {@code --catalog rest --uri …}, {@code --set key=value}.
 * {@code --kinds k1,k2} limits the tables; {@code --spill-dir} and {@code --buffer-mb} bound a rewrite's sort.
 */
public final class IcebergMaintenance {

    private static final ObjectMapper JSON = new ObjectMapper();

    private IcebergMaintenance() {
    }

    /** The Iceberg tables ({@code domain/kind}) of the lake at {@code root}: a local folder, S3, or a registered storage's ({@code mem://}). */
    public static List<String> tables(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root) throws Exception {
        List<String> out = new ArrayList<>();
        List<String> domains = new ArrayList<>();
        if (runtime.supports(root) || !com.ash.drishtiplatform.lake.io.LocalPaths.scheme(root).equals("file")) {
            try (com.ash.drishtiplatform.lake.iceberg.io.FileAccess io = com.ash.drishtiplatform.lake.iceberg.io.FileAccess.local(runtime)) {
                com.ash.drishtiplatform.lake.spi.Storage st = io.storage(root);      // S3 (the runtime's settings), or a registered storage (mem://)
                if (st.isDirectory(root)) {
                    for (String d : st.directories(root)) {
                        String name = d.replaceAll("/+$", "");
                        domains.add(name.substring(name.lastIndexOf('/') + 1));
                    }
                }
            }
        } else if (java.nio.file.Files.isDirectory(Path.of(root))) {
            try (var s = java.nio.file.Files.list(Path.of(root))) {
                s.filter(java.nio.file.Files::isDirectory).forEach(d -> domains.add(d.getFileName().toString()));
            }
        }
        for (String d : domains.stream().filter(d -> !d.startsWith("_")).sorted().toList()) {
            try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", d)))) {
                for (String kind : view.kinds()) {
                    out.add(d + "/" + kind);
                }
            }
        }
        return out;
    }

    /**
     * Undoes load {@code id} in the one Iceberg table {@code domain/kind} of the lake at {@code root}: a line per date undone ({@code date},
     * {@code removed}, {@code restored}, {@code replaced}); none when the table is absent.
     */
    public static List<Map<String, Object>> undoTable(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root, String domain, String kind, String id,
            boolean dryRun, Path spillDir) throws Exception {
        try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", domain, "engine", "native")))) {
            var table = view.load(kind);
            if (table.isEmpty()) {
                return List.of();
            }
            return undoOne(((LayoutLake.Native.Kind) table.get()).t(), id, dryRun, spillDir);
        }
    }

    private static List<Map<String, Object>> undoOne(com.ash.drishtiplatform.lake.iceberg.Table t, String id, boolean dryRun, Path spillDir) {
        return NativeMaintenance.undo(t, id, spillDir, 256L << 20, dryRun);
    }

    /**
     * Row retention ({@code retention: {ttl, on, max-rows}}) for the Iceberg table {@code domain/table} of the lake at {@code root}: a line
     * per business date rewritten ({@code date}, {@code rows}, {@code dropped}). Called by name from {@code LakeRetention} (the Delta side).
     */
    public static List<Map<String, Object>> retentionTable(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root, String domain, String kind, String ttl, String on, Integer maxRows,
            boolean dryRun, Path spillDir) throws Exception {
        try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", domain, "engine", "native")))) {
            var table = view.load(kind);
            if (table.isEmpty()) {
                return List.of();
            }
            com.ash.drishtiplatform.lake.iceberg.Table t = ((LayoutLake.Native.Kind) table.get()).t();
            return NativeMaintenance.retention(t, new RowRetention(ttl, on, maxRows), java.time.Instant.now(), spillDir, 256L << 20, dryRun);
        }
    }

    /**
     * Whole business dates removed from the Iceberg table {@code domain/table} of the lake at {@code root} ({@code lake delete},
     * DATA_LAKE_GUIDE.md section 5.8): {@code held} (every date the table holds before), {@code dates} (a line per date {@code wanted}
     * accepts: {@code date}, {@code rows}, {@code dropped}). One metadata-only commit for all of them (no file rewritten); nothing on a dry run.
     * Called by name from {@code LakeRetention} (the Delta side).
     */
    public static Map<String, Object> dropDates(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root, String domain, String kind, java.util.function.Predicate<String> wanted, boolean dryRun)
            throws Exception {
        try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", domain, "engine", "native")))) {
            var table = view.load(kind);
            if (table.isEmpty()) {
                Map<String, Object> none = new java.util.LinkedHashMap<>();
                none.put("held", List.of());
                none.put("dates", List.of());
                return none;
            }
            return NativeMaintenance.dropDates(((LayoutLake.Native.Kind) table.get()).t(), wanted, dryRun);
        }
    }

    /**
     * {@code lake maintain}'s steps on the one Iceberg table {@code domain/kind} of the lake at {@code root} ({@code LakeMaintain}, the
     * Delta side, calls it by name): {@code compact} rewrites each business date in more files than its rows need (small appends), or
     * whose files drifted from the table's id order, into files of its {@code file-rows}, every row kept
     * ({@link NativeMaintenance#compactDates}, iceberg-core's rewrite, one commit a date);
     * {@code checkpoint} regroups the manifests one per month (Iceberg's equivalent of a Delta checkpoint: planning opens a few manifests);
     * {@code vacuumHours} (null: none) expires the snapshots older than that, the current one kept, deleting the files only they
     * referenced, then removes the orphan files older than that and than {@link OrphanFiles#MIN_AGE_HOURS}. A line per step; a dry run
     * changes nothing and says which dates compaction would rewrite and which orphans would go. An absent table: an empty answer.
     */
    /**
     * {@code lake maintain --relayout} on the one Iceberg table {@code domain/kind} of the lake at {@code root}: each business date whose files
     * drifted from the table's id layout rewritten as readers see it, sorted by id into files of its {@code file-rows}, each file its own
     * id range (relayout, one commit a date); a table laid out by more than the id is left in its order. The dates rewritten (on a dry run:
     * that would be); an absent table: none.
     */
    public static List<String> relayoutTable(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root, String domain, String kind, Integer fileRows,
            java.util.function.Predicate<LocalDate> wanted, boolean force, boolean dryRun, Path spillDir) throws Exception {
        try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", domain, "engine", "native")))) {
            var table = view.load(kind);
            if (table.isEmpty()) {
                return List.of();
            }
            return NativeMaintenance.relayoutDates(((LayoutLake.Native.Kind) table.get()).t(), force, dryRun, fileRows, wanted, spillDir, 256L << 20).stream()
                    .map(LocalDate::toString).toList();
        }
    }

    public static Map<String, Object> maintainTable(com.ash.drishtiplatform.lake.LakeRuntime runtime, String root, String domain, String kind, boolean compact,
            boolean checkpoint, Long vacuumHours, boolean dryRun, Path spillDir) throws Exception {
        Map<String, Object> out = new java.util.LinkedHashMap<>();
        try (LayoutLake view = LayoutLake.of(runtime, new HashMap<>(Map.of("root", root, "domain", domain, "engine", "native")))) {
            var table = view.load(kind);
            if (table.isEmpty()) {
                return out;
            }
            com.ash.drishtiplatform.lake.iceberg.Table t = ((LayoutLake.Native.Kind) table.get()).t();
            if (compact) {
                List<LocalDate> days = NativeMaintenance.compactDates(t, dryRun, spillDir, 256L << 20);
                out.put("compact", Map.of("dates", days.stream().map(LocalDate::toString).toList()));
            }
            if (checkpoint) {
                if (!dryRun) {
                    NativeMaintenance.rewriteManifests(t);
                }
                out.put("checkpoint", Map.of("manifests", dryRun ? "would be regrouped" : "regrouped"));
            }
            if (vacuumHours != null) {
                if (vacuumHours < 0) {
                    throw new IllegalArgumentException("--vacuum-hours must be 0 or more: " + vacuumHours);
                }
                Map<String, Object> v = new java.util.LinkedHashMap<>();
                v.put("hours", vacuumHours);
                int before = t.metadata().snapshots().size();
                if (!dryRun) {
                    NativeMaintenance.expireSnapshots(t, vacuumHours);
                    t.refresh();
                    v.put("snapshotsExpired", before - t.metadata().snapshots().size());
                }
                List<OrphanFiles.Orphan> found = OrphanFiles.find(t, Math.max(vacuumHours, OrphanFiles.MIN_AGE_HOURS), System.currentTimeMillis());
                int removed = dryRun ? 0 : OrphanFiles.remove(t, found);
                v.put("files", dryRun ? found.size() : removed);
                v.put("bytes", found.stream().mapToLong(OrphanFiles.Orphan::size).sum());
                v.put("first", found.stream().limit(5).map(OrphanFiles.Orphan::path).toList());
                out.put("vacuum", v);
            }
        }
        return out;
    }

    public static void main(String[] args) throws Exception {
        com.ash.drishtiplatform.lake.LakeRuntime runtime = com.ash.drishtiplatform.lake.LakeRuntime.fromProcess();             // a command line: the process's settings
        Map<String, String> settings = new HashMap<>();
        settings.put("root", args.length > 0 && !args[0].startsWith("--") ? args[0] : runtime.roots().under("iceberg"));
        List<String> domains = new ArrayList<>(List.of(""));
        List<String> kinds = List.of();
        Map<String, List<String>> addColumns = new HashMap<>();
        int keepDays = 0;
        long expireHours = 168;
        boolean relayout = false;
        String undo = null;                                     // a load id: its rows removed (DATA_LAKE_GUIDE.md section 5.5)
        boolean force = false;
        boolean manifests = false;
        long budget = 1024L * 1024 * 1024;
        String spill = null;                                    // --spill-dir: the operator's folder, else the runtime's temporary folder
        int floorDays = 0;
        long orphanHours = OrphanFiles.MIN_AGE_HOURS;
        boolean orphans = false;
        boolean dryRun = false;
        boolean json = false;
        String ttl = null;                                      // row retention (DATA_LAKE_GUIDE.md, Row retention)
        String on = null;
        Integer maxRows = null;
        for (int i = 0; i < args.length; i++) {
            String v = i + 1 < args.length ? args[i + 1] : "";
            switch (args[i]) {
                case "--domain" -> domains = Arrays.asList(v.split(","));
                case "--kinds" -> kinds = Arrays.asList(v.split(","));
                case "--catalog", "--uri", "--warehouse", "--credential", "--token", "--engine" -> settings.put(args[i].substring(2), v);
                case "--set" -> settings.put(v.substring(0, v.indexOf('=')), v.substring(v.indexOf('=') + 1));
                case "--keep-days" -> keepDays = Integer.parseInt(v);
                case "--ttl" -> ttl = v;
                case "--on" -> on = v;
                case "--max-rows" -> maxRows = Integer.valueOf(v);
                case "--expire-hours" -> expireHours = Long.parseLong(v);
                case "--buffer-mb" -> budget = Long.parseLong(v) * 1024 * 1024;
                case "--spill-dir" -> spill = v;
                case "--columns" -> addColumns.put(v.substring(0, v.indexOf(':')), Arrays.asList(v.substring(v.indexOf(':') + 1).split(",")));
                case "--floor-days" -> floorDays = Integer.parseInt(v);
                case "--older-than-hours" -> orphanHours = Long.parseLong(v);
                case "--undo" -> undo = v;                       // a load id: its rows removed (DATA_LAKE_GUIDE.md section 5.5)
                case "--remove-orphans" -> {
                    orphans = true;
                    continue;
                }
                case "--dry-run" -> {
                    dryRun = true;
                    continue;
                }
                case "--json" -> {
                    json = true;
                    continue;
                }
                case "--relayout" -> {
                    relayout = true;
                    continue;
                }
                case "--force" -> {
                    force = true;
                    continue;
                }
                case "--rewrite-manifests" -> {
                    manifests = true;
                    continue;
                }
                default -> {
                    continue;
                }
            }
            i++;
        }
        if (orphans && orphanHours < OrphanFiles.MIN_AGE_HOURS) {
            System.err.println("iceberg: --older-than-hours " + orphanHours + " is under " + OrphanFiles.MIN_AGE_HOURS
                    + ": a file younger may belong to a load that has not committed yet");
            System.exit(2);
        }
        RowRetention rowRetention = new RowRetention(ttl, on, maxRows);
        LoadGuard guard = LoadGuard.fromArgs(args, runtime.options().businessZone());
        LocalDate floor = floorDays > 0 ? guard.asOf().minusDays(floorDays - 1L) : null;
        if (floorDays > 0 && expireHours >= 0 && expireHours < floorDays * 24L) {
            expireHours = floorDays * 24L;                     // time travel is kept as long as the dates are
        }
        int failures = 0;
        Path work = com.ash.drishtiplatform.lake.common.TempFiles.under(runtime, spill).subDir("iceberg");   // a rewrite's sorted runs; gone as the JVM stops
        for (String domain : domains) {
            Map<String, String> s = new HashMap<>(settings);
            s.put("domain", domain.trim());
            Map<String, String> ns = new HashMap<>(s);
            ns.put("engine", "native");                        // orphans and the report read the table with drishti-iceberg, whichever engine wrote it
            try (LayoutLake lake = LayoutLake.of(runtime, s); LayoutLake view = LayoutLake.of(runtime, ns)) {
                for (String kind : kinds.isEmpty() ? lake.kinds() : kinds) {
                    LayoutLake.LayoutTable t = lake.load(kind).orElse(null);
                    if (t == null) {
                        continue;
                    }
                    String name = (domain.isBlank() ? "" : domain + "/") + kind;
                    Map<String, Object> report = new java.util.LinkedHashMap<>();
                    report.put("table", name);
                    report.put("dryRun", dryRun);
                    if (floor != null) {
                        report.put("floor", Map.of("days", floorDays, "keepsDatesFrom", floor.toString(), "expireHours", expireHours));
                    }
                    com.ash.drishtiplatform.lake.iceberg.Table native0 = ((LayoutLake.Native.Kind) view.load(kind).orElseThrow()).t();
                    try {
                        report.put("before", stats(native0));
                        if (undo != null) {
                            List<Map<String, Object>> lines = NativeMaintenance.undo(native0, undo, work,
                                    budget, dryRun);
                            report.put("undo", lines);
                            for (Map<String, Object> u : lines) {
                                say(json, "%s %s: %s rows of load %s removed%s%n", name, u.get("date"), u.get("removed"), undo,
                                        Boolean.TRUE.equals(u.get("replaced")) ? ", " + u.get("restored") + " rows of the date before it restored" : "");
                            }
                        }
                        if (keepDays > 0) {
                            if (dryRun) {
                                report.put("keepDays", Map.of("wouldRemove", dropping(native0, keepDays, guard, floor)));
                            } else {
                                int n = t.keepDays(keepDays, guard, floor);
                                report.put("keepDays", Map.of("removed", n));
                                say(json, "%s: %d business days removed%n", name, n);
                            }
                        }
                        if (rowRetention.active()) {
                            List<Map<String, Object>> days = NativeMaintenance.retention(native0, rowRetention, java.time.Instant.now(),
                                    work, budget, dryRun);
                            report.put("rowRetention", days);
                            long dropped = days.stream().mapToLong(d -> ((Number) d.get("dropped")).longValue()).sum();
                            say(json, "%s: %d rows %s past the row retention%n", name, dropped, dryRun ? "would be dropped" : "dropped");
                        }
                        if (!dryRun && addColumns.containsKey(kind)) {
                            t.addColumns(addColumns.get(kind));
                        }
                        if (!dryRun && (relayout || addColumns.containsKey(kind))) {
                            int n = t.relayout(force || addColumns.containsKey(kind), work, budget);
                            report.put("relayout", n);
                            say(json, "%s: %d business days rewritten%n", name, n);
                        }
                        if (!dryRun && manifests) {
                            t.rewriteManifests();
                            report.put("rewriteManifests", true);
                        }
                        if (!dryRun && expireHours >= 0) {
                            t.expireSnapshots(expireHours);
                            report.put("expireHours", expireHours);
                        }
                        if (orphans) {
                            native0.refresh();
                            List<OrphanFiles.Orphan> found = OrphanFiles.find(native0, orphanHours, System.currentTimeMillis());
                            int removed = dryRun ? 0 : OrphanFiles.remove(native0, found);
                            Map<String, Object> o = new java.util.LinkedHashMap<>();
                            o.put("olderThanHours", orphanHours);
                            o.put("files", found.size());
                            o.put("mb", Math.round(found.stream().mapToLong(OrphanFiles.Orphan::size).sum() / 10_485.76) / 100.0);
                            o.put(dryRun ? "wouldRemove" : "removed", dryRun ? found.size() : removed);
                            o.put("first", found.stream().limit(5).map(OrphanFiles.Orphan::path).toList());
                            report.put("orphans", o);
                            say(json, "%s: %d orphan files %s%n", name, found.size(), dryRun ? "would be removed" : "removed (" + removed + ")");
                        }
                        native0.refresh();
                        report.put("after", stats(native0));
                    } catch (RuntimeException e) {
                        failures++;
                        report.put("error", e.getClass().getSimpleName() + ": " + e.getMessage());
                        if (!json) {
                            throw e;
                        }
                    }
                    if (json) {
                        System.out.println(JSON.writeValueAsString(report));
                    }
                }
            }
        }
        if (failures > 0) {
            System.exit(1);
        }
    }

    private static void say(boolean json, String format, Object... args) {
        if (!json) {
            System.out.printf(format, args);
        }
    }

    /**
     * The first business date a keep-days of {@code keep} keeps (the dates before it go), with the floor applied: no date on or
     * after {@code floor} goes. Empty when nothing would go.
     */
    static java.util.Optional<LocalDate> keepFrom(java.util.NavigableSet<LocalDate> days, int keep, LoadGuard guard, LocalDate floor) {
        var from = guard.keepFromNewest(days, keep);
        if (from.isEmpty()) {
            return from;
        }
        LocalDate cut = floor != null && floor.isBefore(from.get()) ? floor : from.get();
        return days.isEmpty() || !days.first().isBefore(cut) ? java.util.Optional.empty() : java.util.Optional.of(cut);
    }

    /** The business dates a keep-days would drop now (a dry run), read by drishti-iceberg. */
    private static List<String> dropping(com.ash.drishtiplatform.lake.iceberg.Table t, int keep, LoadGuard guard, LocalDate floor) {
        if (t.currentSnapshot().isEmpty()) {
            return List.of();
        }
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var days = new NativeKindTable(t, pool).layout(t.currentSnapshot().get().snapshotId(), false).days();
            var from = keepFrom(days.navigableKeySet(), keep, guard, floor);
            return from.isEmpty() ? List.of() : days.headMap(from.get(), false).keySet().stream().map(LocalDate::toString).toList();
        }
    }

    /** A table's size as maintenance reports it: data files, MB, business dates, the newest date and its rows, snapshots. */
    static Map<String, Object> stats(com.ash.drishtiplatform.lake.iceberg.Table t) {
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("snapshots", t.metadata().snapshots().size());
        if (t.currentSnapshot().isEmpty()) {
            m.putAll(Map.of("files", 0, "mb", 0.0, "dates", 0));
            return m;
        }
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            Layout l = new NativeKindTable(t, pool).layout(t.currentSnapshot().get().snapshotId(), false);
            long files = 0;
            long bytes = 0;
            for (Day d : l.days().values()) {
                for (com.ash.drishtiplatform.lake.iceberg.scan.FileTask f : NativeKindTable.tasks(d)) {
                    files++;
                    bytes += f.file().fileSizeInBytes();
                }
            }
            m.put("files", files);
            m.put("mb", Math.round(bytes / 10_485.76) / 100.0);
            m.put("dates", l.days().size());
            if (!l.days().isEmpty()) {
                m.put("latestDate", LocalDate.MIN.equals(l.days().lastKey()) ? null : l.days().lastKey().toString());
                m.put("latestRows", l.days().lastEntry().getValue().rows());
            }
        }
        return m;
    }

    private static JsonNode at(JsonNode doc, String path) {
        JsonNode n = doc;
        for (String part : path.split("\\.")) {
            n = n == null ? null : n.get(part);
        }
        return n;
    }

    /**
     * True for a table the parallel lake loader laid out by more than the id ({@code lake.layout.sort-by}: legal entity, desk, id; a
     * file of a day then overlaps another's id range by design): relayout leaves its days in their order (2.9.6); loading a day again
     * re-lays it.
     */
    static boolean shardSorted(java.util.Map<String, String> properties) {
        String by = com.ash.drishtiplatform.lake.PersistedNames.get(properties, "layout.sort-by", "").trim();
        return !by.isEmpty() && !by.equals("id");
    }
}
