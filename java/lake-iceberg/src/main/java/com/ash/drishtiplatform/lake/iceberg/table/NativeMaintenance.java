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
import com.ash.drishtiplatform.lake.iceberg.Table;
import com.ash.drishtiplatform.lake.iceberg.manifest.DataFile;
import com.ash.drishtiplatform.lake.iceberg.scan.FileTask;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.iceberg.types.Values;
import com.ash.drishtiplatform.lake.iceberg.write.Operations;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergLayout.Row;
import com.ash.drishtiplatform.lake.iceberg.table.KindTable.Day;
import com.ash.drishtiplatform.lake.iceberg.table.KindTable.Layout;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.YearMonth;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ExecutorService;

/**
 * {@link IcebergMaintenance}'s steps on the native engine, each one commit of drishti-iceberg: retention by business
 * day (a metadata-only delete of whole partitions, refused beyond the guard's share), expiring snapshots and the files
 * only they used, one manifest per month of business dates, and the relayout of drifted days (sorted by id into files
 * of the table's {@code file-rows}, validated against the snapshot read, delete files folded in), with promoted
 * columns a file lacks filled from its documents. The same rules as the library engine's, so either engine maintains
 * a table the other wrote. Stateless.
 */
final class NativeMaintenance {

    private static final ObjectMapper JSON = new ObjectMapper();

    private NativeMaintenance() {}

    private static Layout layout(Table t, ExecutorService pool) {
        return new NativeKindTable(t, pool).layout(t.currentSnapshot().orElseThrow().snapshotId(), true);
    }

    /** As {@link IcebergMaintenance#keepDays(org.apache.iceberg.Table, int, LoadGuard, LocalDate)}. */
    static int keepDays(Table t, int keep, LoadGuard guard) {
        return keepDays(t, keep, guard, null);
    }

    /** As {@link IcebergMaintenance#keepDays(org.apache.iceberg.Table, int, LoadGuard, LocalDate)}: no date on or after {@code floor} goes. */
    static int keepDays(Table t, int keep, LoadGuard guard, LocalDate floor) {
        t.refresh();
        if (t.currentSnapshot().isEmpty()) {
            return 0;
        }
        NavigableMap<LocalDate, Day> days;
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            days = layout(t, pool).days();
        }
        var from = IcebergMaintenance.keepFrom(days.navigableKeySet(), keep, guard, floor);
        if (from.isEmpty()) {
            return 0;
        }
        var old = days.headMap(from.get(), false);
        if (old.isEmpty()) {
            return 0;
        }
        guard.checkDrop(t.name(), old.values().stream().mapToLong(Day::rows).sum(), days.values().stream().mapToLong(Day::rows).sum(), "rows");
        LocalDate cut = from.get();
        Operations.deletePartitions(t, f -> {
            LocalDate d = NativeLayout.dateOf(t, f);
            return d != null && d.isBefore(cut);
        }, Map.of(com.ash.drishtiplatform.lake.PersistedNames.key("keep-days"), String.valueOf(keep)));
        return old.size();
    }

    /** As {@link IcebergMaintenance#dropDates}: the dates {@code wanted} accepts removed, whole partitions, one commit. */
    static Map<String, Object> dropDates(Table t, java.util.function.Predicate<String> wanted, boolean dryRun) {
        t.refresh();
        List<String> held = new ArrayList<>();
        List<Map<String, Object>> lines = new ArrayList<>();
        Set<LocalDate> gone = new HashSet<>();
        if (t.currentSnapshot().isPresent()) {
            NavigableMap<LocalDate, Day> days;
            try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
                days = layout(t, pool).days();
            }
            for (Day day : days.values()) {
                if (LocalDate.MIN.equals(day.date())) {
                    continue;
                }
                String d = day.date().toString();
                held.add(d);
                if (wanted.test(d)) {
                    Map<String, Object> line = new LinkedHashMap<>();
                    line.put("date", d);
                    line.put("rows", day.rows());
                    line.put("dropped", day.rows());
                    lines.add(line);
                    gone.add(day.date());
                }
            }
        }
        if (!dryRun && !gone.isEmpty()) {
            Operations.deletePartitions(t, f -> {
                LocalDate d = NativeLayout.dateOf(t, f);
                return d != null && gone.contains(d);
            }, Map.of(com.ash.drishtiplatform.lake.PersistedNames.key("delete-dates"), String.join(",", new java.util.TreeSet<>(gone).stream().map(LocalDate::toString).toList())));
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("held", held);
        out.put("dates", lines);
        return out;
    }

    /** As {@link IcebergMaintenance#expireSnapshots(org.apache.iceberg.Table, long)}: the current snapshot always stays. */
    static void expireSnapshots(Table t, long hours) {
        t.refresh();
        if (t.currentSnapshot().isPresent()) {
            Operations.expireSnapshots(t, System.currentTimeMillis() - hours * 3_600_000L, 1);
        }
    }

    /** As {@link IcebergMaintenance#rewriteManifests(org.apache.iceberg.Table)}: one manifest per month of business dates. */
    static void rewriteManifests(Table t) {
        t.refresh();
        if (t.currentSnapshot().isPresent()) {
            Operations.rewriteManifests(t, f -> {
                LocalDate d = NativeLayout.dateOf(t, f);
                return d == null ? "none" : YearMonth.from(d).toString();
            });
        }
    }

    /** Makes text-only paths numbers when the newest day's documents hold numbers there (as the library's maintenance). */
    static void inferTypes(Table t, Map<String, Boolean> cols) {
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            NativeKindTable k = new NativeKindTable(t, pool);
            Layout l = layout(t, pool);
            if (l.days().isEmpty()) {
                return;
            }
            Day newest = l.days().lastEntry().getValue();
            Map<String, Integer> seen = new HashMap<>();
            int[] n = {0};
            k.scan(l, newest, 0, List.of(IcebergLayout.DOC), null, r -> {
                if (r[0] == null || n[0]++ > 1000) {
                    return;
                }
                try {
                    JsonNode doc = JSON.readTree(r[0].toString());
                    for (String p : cols.keySet()) {
                        JsonNode v = at(doc, p);
                        seen.merge(p, v == null || v.isNull() ? 0 : v.isNumber() ? 1 : 2, (x, y) -> x | y);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            seen.forEach((p, f) -> cols.put(p, f == 1));
        }
    }

    private static JsonNode at(JsonNode doc, String path) {
        JsonNode n = doc;
        for (String part : path.split("\\.")) {
            n = n == null ? null : n.get(part);
        }
        return n;
    }

    /** As {@link IcebergMaintenance#relayout}: rewrites the days that drifted (every day when {@code force}); returns how many. */
    static int relayout(Table t, boolean force, Path spillDir, long budget) {
        return relayoutDates(t, force, false, null, d -> true, spillDir, budget).size();
    }

    /** As {@link #relayout}: the dates rewritten (on a dry run: the dates that would be, nothing written). */
    static List<LocalDate> relayoutDates(Table t, boolean force, boolean dryRun, Integer rowsAFile, java.util.function.Predicate<LocalDate> wanted,
            Path spillDir, long budget) {
        t.refresh();
        List<LocalDate> rewritten = new ArrayList<>();
        if (t.currentSnapshot().isEmpty() || IcebergMaintenance.shardSorted(t.metadata().properties())) {
            return rewritten;                                   // laid out by the parallel loader's sort-by: left in its order
        }
        int fileRows = rowsAFile != null && rowsAFile > 0 ? rowsAFile : NativeLayout.fileRows(t);
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            NativeKindTable k = new NativeKindTable(t, pool);
            Layout l = layout(t, pool);
            List<NestedField> promoted = t.metadata().schema().columns().stream().filter(f -> f.id() > 3).toList();
            for (Day day : l.days().values()) {
                if (LocalDate.MIN.equals(day.date()) || !wanted.test(day.date()) || !(force || drifted(day, fileRows, promoted))) {
                    continue;
                }
                if (dryRun) {
                    rewritten.add(day.date());
                    continue;
                }
                KindTable.IdMap won = k.ids(l, day);                 // each id's copy readers see: the newest load's
                try (SortedRuns rows = new SortedRuns(spillDir, "relayout-" + day.date())) {
                    for (int f = 0; f < day.files().size(); f++) {
                        int file = f;
                        copyWhere(k, l, day, f, promoted, rows, budget, r -> won.file(r.id()) != file, new long[1]);
                    }
                    List<DataFile> files = NativeLayout.writeDay(t, day.date(), rows.merged(), fileRows);
                    Set<String> remove = dayFiles(t, day);
                    Set<String> read = new HashSet<>(remove);
                    LocalDate date = day.date();
                    try {
                        Operations.rewriteFiles(t, remove, files, f -> date.equals(NativeLayout.dateOf(t, f)), read);
                    } catch (RuntimeException e) {
                        files.forEach(f -> deleteQuietly(t, f.path()));      // no orphans from a rewrite that did not commit
                        throw e;
                    }
                    rewritten.add(date);
                }
            }
        }
        return rewritten;
    }

    /**
     * Compaction ({@code lake maintain --compact}): each business date in more files than its rows need (or with delete files), and for a
     * table sorted by id one whose files drifted from that order, is rewritten into files of the table's {@code file-rows}, one
     * iceberg-core rewrite a date (validated: a date another writer changed meanwhile fails the commit, nothing lost). Unlike relayout,
     * every row is kept (an append's repeated ids too): the rows readers see (each id's newest load's copy) are regrouped, by id, or for a
     * table laid out by more than the id ({@code lake.layout.sort-by}) by those fields then the id, its files then claiming no sort order;
     * every older copy an append left goes to files of their own (by id, the oldest load first), so readers still read the newest copy and
     * an undo of the newer load still finds the older one. A date already in as few files as that takes is left (a second run has nothing
     * to do).
     * The dates rewritten (on a dry run: the dates that would be, nothing written).
     */
    static List<LocalDate> compactDates(Table t, boolean dryRun, Path spillDir, long budget) {
        t.refresh();
        List<LocalDate> done = new ArrayList<>();
        if (t.currentSnapshot().isEmpty()) {
            return done;
        }
        int fileRows = NativeLayout.fileRows(t);
        boolean shard = IcebergMaintenance.shardSorted(t.metadata().properties());
        Comparator<Row> order = shard ? sortBy(com.ash.drishtiplatform.lake.PersistedNames.get(t.metadata().properties(), "layout.sort-by", "")) : Comparator.comparing(Row::id);
        int sortOrder = shard ? 0 : t.metadata().sortOrder().orderId();
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            NativeKindTable k = new NativeKindTable(t, pool);
            Layout l = layout(t, pool);
            List<NestedField> promoted = t.metadata().schema().columns().stream().filter(f -> f.id() > 3).toList();
            for (Day day : l.days().values()) {
                boolean tooMany = day.deletes() || day.files().size() > Math.max(1, (day.rows() + fileRows - 1) / fileRows);
                boolean drift = !shard && drifted(day, fileRows, promoted);
                if (LocalDate.MIN.equals(day.date()) || !(tooMany || drift)) {
                    continue;
                }
                KindTable.IdMap won = k.ids(l, day);
                long newest = won.size();
                long older = Math.max(0, day.rows() - newest);
                long fewest = (newest + fileRows - 1) / fileRows + (older + fileRows - 1) / fileRows;
                if (!day.deletes() && day.files().size() <= Math.max(1, fewest) && (older > 0 || !drift)) {
                    continue;                                   // already as few files as compaction makes (the rows readers see, the older copies)
                }
                if (dryRun) {
                    done.add(day.date());
                    continue;
                }
                try (SortedRuns all = new SortedRuns(spillDir, "compact-" + day.date(), BY_ID_RANK, false)) {
                    addRanked(k, l, day, promoted, all, budget, null, null, '1', Set.of());
                    List<DataFile> files = writeGenerations(t, day.date(), all, spillDir, budget, fileRows, order, sortOrder);
                    Set<String> remove = dayFiles(t, day);
                    Set<String> read = new HashSet<>(remove);
                    LocalDate date = day.date();
                    try {
                        Operations.rewriteFiles(t, remove, files, f -> date.equals(NativeLayout.dateOf(t, f)), read);
                    } catch (RuntimeException e) {
                        files.forEach(f -> deleteQuietly(t, f.path()));      // no orphans from a rewrite that did not commit
                        throw e;
                    }
                    done.add(date);
                }
            }
        }
        return done;
    }

    /** The key a row's place in the readers' order is carried under while a day is rewritten (never a column: writeDay leaves it). */
    private static final String RANK = "\u0000rank";

    /** Rows by id, then each id's copies in the readers' order, the newest last. */
    private static final Comparator<Row> BY_ID_RANK = Comparator.comparing(Row::id).thenComparing(r -> (String) r.columns().get(RANK));

    /**
     * Adds the day's rows to {@code all}, each with its place in the readers' order ({@link KindTable#newestWins}, {@link
     * com.ash.drishtiplatform.lake.rows.LoadOrder}): the {@code layer} (an undo's rows of before a replace '0', below the day's rows now '1'), the file's
     * data sequence number (its commit), a file of older copies first, then (in another file) the run's time and the load id, then the file
     * and the row. Rows {@code skip} accepts are left out (counted in {@code skipped[0]}); the files named in {@code leaveOut} are not read.
     */
    private static void addRanked(NativeKindTable k, Layout l, Day day, List<NestedField> promoted, SortedRuns all, long budget,
            java.util.function.Predicate<Row> skip, long[] skipped, char layer, Set<String> leaveOut) {
        for (int f = 0; f < day.files().size(); f++) {
            if (leaveOut.contains(NativeKindTable.tasks(day).get(f).file().path())) {
                continue;
            }
            boolean older = k.olderCopies(day, f);
            String head = layer + String.format("%019d", k.sequence(day, f)) + (older ? '0' : '1');
            String file = String.format("%010d", f);
            long[] at = {0};
            copyWhere(k, l, day, f, promoted, all, budget, r -> {
                long place = at[0]++;
                if (skip != null && skip.test(r)) {
                    return true;
                }
                String lid = String.valueOf(r.columns().getOrDefault(KindTable.LOAD_ID, ""));
                r.columns().put(RANK, head + (older ? "" : com.ash.drishtiplatform.lake.rows.LoadOrder.time(lid) + "\u0000" + lid + "\u0000") + file
                        + String.format("%019d", place));
                return false;
            }, skipped == null ? new long[1] : skipped);
        }
    }

    /**
     * Writes a day's ranked rows ({@link #addRanked}) so readers answer as they did: each id's newest copy into the day's files in
     * {@code order}, every older copy, by id and in the readers' order, into files of older copies of their own. The files written (not
     * committed).
     */
    private static List<DataFile> writeGenerations(Table t, LocalDate date, SortedRuns all, Path spillDir, long budget, int fileRows,
            Comparator<Row> order, int sortOrder) {
        try (SortedRuns seen = new SortedRuns(spillDir, "seen-" + date, order, false);
             SortedRuns older = new SortedRuns(spillDir, "older-" + date, BY_ID_RANK, false)) {
            java.util.Iterator<Row> it = all.merged();
            Row prev = null;
            while (it.hasNext()) {
                Row r = it.next();
                if (prev != null) {
                    SortedRuns to = prev.id().equals(r.id()) ? older : seen;
                    to.add(prev);
                    if (to.bufferedBytes() > budget) {
                        to.spill();
                    }
                }
                prev = r;
            }
            if (prev != null) {
                seen.add(prev);
            }
            List<DataFile> files = new ArrayList<>(NativeLayout.writeDay(t, date, seen.merged(), fileRows, sortOrder));
            if (older.rows() > 0) {
                files.addAll(NativeLayout.writeDay(t, date, older.merged(), fileRows, sortOrder, true));
            }
            return files;
        }
    }

    /** The order of a layout's {@code sort-by} fields ({@code LEGAL_ENTITY,DESK,id}): each field's value (absent first), then the id. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static Comparator<Row> sortBy(String fields) {
        Comparator<Row> c = (a, b) -> 0;
        for (String f : fields.split(",")) {
            String name = f.trim();
            if (name.isEmpty() || name.equals("id")) {
                continue;
            }
            c = c.thenComparing((Row r) -> r.columns().get(name), Comparator.nullsFirst((x, y) -> x.getClass() == y.getClass() && x instanceof Comparable cx
                    ? cx.compareTo(y) : String.valueOf(x).compareTo(String.valueOf(y))));
        }
        return c.thenComparing(Row::id);
    }

    /**
     * Undoes load {@code id} (docs/guides/DATA_LAKE_GUIDE.md section 5.5): each day whose files may hold its rows ({@code _load_id}
     * bounds) is rewritten without them, one commit a day; a day the load replaced (its commit an overwrite naming the load in
     * {@code lake.load-ids}) gets the rows it had before back, with the rows later loads appended kept. Returns a line per day undone.
     */
    static List<Map<String, Object>> undo(Table t, String id, Path spillDir, long budget, boolean dryRun) {
        t.refresh();
        List<Map<String, Object>> out = new ArrayList<>();
        if (t.currentSnapshot().isEmpty() || t.metadata().schema().field(KindTable.LOAD_ID) == null) {
            return out;
        }
        int fileRows = NativeLayout.fileRows(t);
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            NativeKindTable k = new NativeKindTable(t, pool);
            Layout l = layout(t, pool);
            List<NestedField> promoted = t.metadata().schema().columns().stream().filter(f -> f.id() > 3).toList();
            for (Day day : l.days().values()) {
                boolean maybe = false;
                for (int f = 0; f < day.files().size() && !maybe; f++) {
                    String[] b = k.textBounds(l, day, f, KindTable.LOAD_ID);
                    if (b[0] == null || b[1] == null) {                  // no bounds (a file written before the column): its column is read
                        boolean[] hit = {false};
                        k.scan(l, day, f, List.of(KindTable.LOAD_ID), null, r -> hit[0] |= r[0] != null && id.equals(r[0].toString()));
                        maybe = hit[0];
                    } else {
                        maybe = b[0].compareTo(id) <= 0 && b[1].compareTo(id) >= 0;
                    }
                }
                if (!maybe || LocalDate.MIN.equals(day.date())) {
                    continue;
                }
                LocalDate date = day.date();
                // every other row of the day stays, each copy in its place in the readers' order: the newest by commit is what readers see after
                try (SortedRuns rows = new SortedRuns(spillDir, "undo-" + date, BY_ID_RANK, false)) {
                    long[] removed = {0};
                    addRanked(k, l, day, promoted, rows, budget, r -> id.equals(String.valueOf(r.columns().get(KindTable.LOAD_ID))), removed, '1',
                            Set.of());
                    if (removed[0] == 0) {
                        continue;
                    }
                    long restored = 0;
                    Long before = replacedFrom(t, id, date);
                    if (before != null) {
                        Layout old = k.layout(before, true);
                        Day was = old.days().get(date);
                        if (was != null) {
                            long n0 = rows.rows();
                            // the rows of before the replace, older than every row written since; a file still in the day (a replace of
                            // other partitions left it) is there once
                            Set<String> still = new HashSet<>();
                            NativeKindTable.tasks(day).forEach(task -> still.add(task.file().path()));
                            addRanked(k, old, was, promoted, rows, budget, null, null, '0', still);
                            restored = rows.rows() - n0;
                        }
                    }
                    Map<String, Object> line = new LinkedHashMap<>();
                    line.put("date", date.toString());
                    line.put("removed", removed[0]);
                    line.put("restored", restored);
                    line.put("replaced", before != null);
                    out.add(line);
                    if (dryRun) {
                        continue;
                    }
                    Set<String> remove = dayFiles(t, day);
                    Set<String> read = new HashSet<>(remove);
                    if (rows.rows() == 0) {
                        Operations.deletePartitions(t, f -> date.equals(NativeLayout.dateOf(t, f)), Map.of(com.ash.drishtiplatform.lake.PersistedNames.key("undo"), id));
                    } else {
                        List<DataFile> files = writeGenerations(t, date, rows, spillDir, budget, fileRows, Comparator.comparing(Row::id),
                                t.metadata().sortOrder().orderId());
                        try {
                            Operations.overwriteFiles(t, remove, files, f -> date.equals(NativeLayout.dateOf(t, f)), read,
                                    Map.of(com.ash.drishtiplatform.lake.PersistedNames.key("undo"), id));   // the rows change: an overwrite, never a rewrite
                        } catch (RuntimeException e) {
                            files.forEach(f -> deleteQuietly(t, f.path()));
                            throw e;
                        }
                    }
                    t.refresh();
                    line.put("version", t.metadata().lastSequenceNumber() - 1);   // the commit's number from 0, as a Delta version
                }
            }
        }
        return out;
    }

    /**
     * Row retention (docs/guides/DATA_LAKE_GUIDE.md, "Row retention"): every row's age is read (its {@code on} field or its {@code arrived_at}
     * column, else its business date), {@link RowRetention#judge} says which rows stay, and each day holding rows that do not is rewritten
     * without them (a day left empty: its partition deleted), one commit a day. Returns a line per day changed ({@code date}, {@code rows},
     * {@code dropped}); on a dry run nothing is committed.
     */
    static List<Map<String, Object>> retention(Table t, RowRetention r, java.time.Instant now, Path spillDir, long budget, boolean dryRun) {
        t.refresh();
        List<Map<String, Object>> out = new ArrayList<>();
        if (t.currentSnapshot().isEmpty() || !r.active()) {
            return out;
        }
        int fileRows = NativeLayout.fileRows(t);
        try (ExecutorService pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            NativeKindTable k = new NativeKindTable(t, pool);
            Layout l = layout(t, pool);
            List<NestedField> promoted = t.metadata().schema().columns().stream().filter(f -> f.id() > 3).toList();
            Map<LocalDate, List<java.time.Instant>> ages = new java.util.TreeMap<>();
            List<String> cols = new ArrayList<>(List.of(IcebergLayout.ID, IcebergLayout.DOC));
            promoted.forEach(p -> cols.add(p.name()));
            for (Day day : l.days().values()) {
                if (LocalDate.MIN.equals(day.date())) {
                    continue;
                }
                java.time.Instant dayStart = day.date().atStartOfDay().toInstant(java.time.ZoneOffset.UTC);
                List<java.time.Instant> list = ages.computeIfAbsent(day.date(), d -> new ArrayList<>());
                for (int f = 0; f < day.files().size(); f++) {
                    k.scan(l, day, f, cols, null, row -> list.add(ageOf(r, promoted, row, dayStart)));
                }
            }
            RowRetention.Judge judge = r.judge(ages.values().stream().flatMap(List::stream).toList(), now);
            for (Day day : l.days().values()) {
                LocalDate date = day.date();
                List<java.time.Instant> list = ages.get(date);
                if (list == null || list.stream().allMatch(judge::keeps)) {
                    continue;
                }
                Map<String, Object> line = new LinkedHashMap<>();
                line.put("date", date.toString());
                line.put("rows", list.size());
                line.put("dropped", list.stream().filter(a -> !judge.keeps(a)).count());
                out.add(line);
                if (dryRun) {
                    continue;
                }
                java.time.Instant dayStart = date.atStartOfDay().toInstant(java.time.ZoneOffset.UTC);
                // the rows kept stay in their place in the readers' order: an id's newest copy by commit is still what readers see
                try (SortedRuns rows = new SortedRuns(spillDir, "retention-" + date, BY_ID_RANK, false)) {
                    long[] skipped = {0};
                    addRanked(k, l, day, promoted, rows, budget, v -> !judge.keeps(r.ageOfRow(v.doc(), v.columns()::get, dayStart)), skipped, '1',
                            Set.of());
                    Set<String> remove = dayFiles(t, day);
                    Set<String> read = new HashSet<>(remove);
                    if (rows.rows() == 0) {
                        Operations.deletePartitions(t, f -> date.equals(NativeLayout.dateOf(t, f)), Map.of(com.ash.drishtiplatform.lake.PersistedNames.key("retention"), "rows"));
                        continue;
                    }
                    List<DataFile> files = writeGenerations(t, date, rows, spillDir, budget, fileRows, Comparator.comparing(Row::id),
                            t.metadata().sortOrder().orderId());
                    try {
                        Operations.rewriteFiles(t, remove, files, f -> date.equals(NativeLayout.dateOf(t, f)), read);
                    } catch (RuntimeException e) {
                        files.forEach(f -> deleteQuietly(t, f.path()));
                        throw e;
                    }
                }
            }
        }
        return out;
    }

    /** A scanned row's (id, doc, promoted values...) age under {@code r}. */
    private static java.time.Instant ageOf(RowRetention r, List<NestedField> promoted, Object[] row, java.time.Instant dayStart) {
        return r.ageOfRow(row[1] == null ? null : row[1].toString(), c -> {
            for (int i = 0; i < promoted.size(); i++) {
                if (promoted.get(i).name().replace("__", ".").equals(c)) {
                    return row[i + 2];
                }
            }
            return null;
        }, dayStart);
    }

    /** The snapshot before the commit that replaced {@code date} with load {@code id}'s rows (an overwrite naming it); null when it appended. */
    private static Long replacedFrom(Table t, String id, LocalDate date) {
        for (com.ash.drishtiplatform.lake.iceberg.meta.Snapshot s : t.metadata().snapshots()) {
            String ids = com.ash.drishtiplatform.lake.PersistedNames.get(s.summary(), "load-ids", "");
            String dates = com.ash.drishtiplatform.lake.PersistedNames.get(s.summary(), "business-dates", "");
            if ("overwrite".equals(s.operation()) && java.util.Arrays.asList(ids.split(",")).contains(id)
                    && java.util.Arrays.asList(dates.split(",")).contains(date.toString())) {
                return s.parentId();
            }
        }
        return null;
    }

    private static void deleteQuietly(Table t, String path) {
        try {
            String r = t.io().resolve(path);
            t.io().storage(r).delete(r);
        } catch (IOException | RuntimeException e) {
            // left for an orphan clean-up
        }
    }

    /** True when the day is not as the layout writes it. */
    /** The day's data files and the delete files of that same day: a rewrite of the day reads them and replaces them (their rows are gone from the new files). */
    private static Set<String> dayFiles(Table t, Day day) {
        Set<String> out = new HashSet<>();
        for (FileTask task : NativeKindTable.tasks(day)) {
            out.add(task.file().path());
            for (DataFile d : task.deletes()) {
                if (day.date().equals(NativeLayout.dateOf(t, d))) {
                    out.add(d.path());
                }
            }
        }
        return out;
    }

    private static boolean drifted(Day day, int fileRows, List<NestedField> promoted) {
        if (day.deletes() || day.files().size() > Math.max(1, (day.rows() + fileRows - 1) / fileRows)) {
            return true;
        }
        List<String[]> ranges = new ArrayList<>();
        for (FileTask task : NativeKindTable.tasks(day)) {
            DataFile f = task.file();
            if (f.recordCount() > fileRows) {
                return true;
            }
            // a vector column (a list) has its metrics under its element's id: only scalar columns say a file predates them
            if (!f.valueCounts().isEmpty() && promoted.stream().anyMatch(c -> c.type() instanceof Type.Primitive && !f.valueCounts().containsKey(c.id()))) {
                return true;                                   // written before a promoted column was added
            }
            byte[] lo = f.lowerBounds().get(1);
            byte[] hi = f.upperBounds().get(1);
            if (lo == null || hi == null) {
                return true;
            }
            ranges.add(new String[] {(String) Values.fromBytes(Type.Primitive.STRING, lo), (String) Values.fromBytes(Type.Primitive.STRING, hi)});
        }
        ranges.sort(Comparator.comparing(r -> r[0]));
        for (int i = 1; i < ranges.size(); i++) {
            if (ranges.get(i)[0].compareTo(ranges.get(i - 1)[1]) <= 0) {
                return true;                                   // two files share an id range: an append out of order
            }
        }
        return false;
    }

    /**
     * Copies one file's live rows (deletes applied) into the sorter, leaving out the rows {@code skip} accepts (counted in {@code
     * skipped[0]}; null: every row). A promoted column the file was written without reads null, as readers read it: a rewrite never
     * changes a row.
     */
    private static void copyWhere(NativeKindTable k, Layout l, Day day, int file, List<NestedField> promoted, SortedRuns rows, long budget,
            java.util.function.Predicate<Row> skip, long[] skipped) {
        List<String> cols = new ArrayList<>(List.of(IcebergLayout.ID, IcebergLayout.DOC));
        promoted.forEach(p -> cols.add(p.name()));
        k.scan(l, day, file, cols, null, r -> {
            Map<String, Object> values = new LinkedHashMap<>();
            for (int c = 0; c < promoted.size(); c++) {
                values.put(promoted.get(c).name().replace("__", "."), r[c + 2]);
            }
            Row row = new Row(r[0].toString(), r[1] == null ? null : r[1].toString(), values);
            if (skip != null && skip.test(row)) {
                skipped[0]++;
                return;
            }
            rows.add(row);
            if (rows.bufferedBytes() > budget) {
                rows.spill();
            }
        });
    }
}
