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
package com.ash.drishtiplatform.lake.rowstore;

import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.DateChange;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableVersion;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.TableWriter.LostReplace;
import com.ash.drishtiplatform.lake.spi.TableWriter.WrittenFile;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.LongSupplier;

/**
 * A table's commit log over a {@link LogBackend}, and everything a database store gets from it once: atomic commits (a reader sees only the
 * segments a version lists), replace and append with the optimistic check {@link com.ash.drishtiplatform.lake.spi.TableWriter} states
 * ({@link LostReplace}; appends of one date by writers at once all land), a batch committed once, undo by load id, delete of dates,
 * versions, history and the table as of a version or a time. The store's own code is only to write a segment, read a segment and keep the
 * log's entries with a compare-and-set on the head.
 *
 * <p>The log is replayed from its entries and cached; a refresh reads only the entries after the newest one held. A process that opens a
 * table reads from the table's newest {@code checkpoint} entry (the table as it stood: {@link #checkpoint()}), so its start-up does not
 * grow with the table's age; what needs the entries before it (history, versions or time travel from before it, a batch check, undoing a
 * replace, the sweep) reads them once, when asked. A call is safe from
 * several threads and from several processes on one backend (the backend's compare-and-set decides who commits).
 */
public final class SegmentLog {

    /** The writer a history names. */
    public static final String ENGINE = "drishti-lake rowstore";

    /**
     * One date's commit of a load. {@code op} is {@code replace} or {@code append}. {@code base} is the log's head when the load began
     * (a replace of the date commits only when no entry after it changed the date or, for a slice, the slice). {@code slice} and
     * {@code partitionsOnly} are the load's ({@code WriteSpec}): a replace takes out the date's segments of that slice, and, for
     * partitionsOnly, of the partitions it writes. {@code columns} are the table's columns when the load changes them, {@code properties}
     * those a new table gets.
     */
    public record Commit(String op, LocalDate date, List<String> loads, String batch, List<Segment> added, Map<String, String> slice,
            boolean partitionsOnly, long base, Map<String, String> columns, Map<String, String> properties) {

        public Commit {
            loads = List.copyOf(loads);
            added = List.copyOf(added);
            slice = slice == null ? Map.of() : slice;
        }
    }

    private final String table;
    private final LogBackend backend;
    private final LongSupplier clock;
    /** The entries from version {@code base}: from the newest checkpoint a process found, or from 0 ({@link #full} reads the ones before). */
    private final List<LogEntry> entries = new ArrayList<>();
    private long base = 0;
    private boolean started;
    private final Map<String, Segment> known = new HashMap<>();
    private Snapshot latest;
    private long swept = -1;

    public SegmentLog(String table, LogBackend backend) {
        this(table, backend, System::currentTimeMillis);
    }

    /** With a clock (epoch milliseconds), for tests. */
    public SegmentLog(String table, LogBackend backend, LongSupplier clock) {
        this.table = table;
        this.backend = backend;
        this.clock = clock;
    }

    public String table() {
        return table;
    }

    /** The newest version a sweep cut at (versions before it are no longer held); -1 when none ran. It only grows. */
    public synchronized long sweptThrough() throws IOException {
        refresh();
        return swept;
    }

    /** The time of the next entry after {@code head}: the clock, never before the entry it follows (clock skew cannot reorder the sweep or as-of). */
    private synchronized long stamp(long head) throws IOException {
        return head < 0 ? clock.getAsLong() : Math.max(clock.getAsLong(), entry(head).at());
    }

    /** {@code segments} as the entry {@code version} adds them: a segment without a rank gets {@code version * STEP + its index}. */
    private static List<Segment> ranked(long version, List<Segment> segments) {
        List<Segment> out = new ArrayList<>(segments.size());
        for (int i = 0; i < segments.size(); i++) {
            Segment s = segments.get(i);
            out.add(s.rank() >= 0 ? s : s.withRank(version * Segment.STEP + i));
        }
        return out;
    }

    /** The newest version, -1 for a table without a log. */
    public long head() throws IOException {
        return refresh();
    }

    private synchronized long refresh() throws IOException {
        if (!started) {
            started = true;
            long c = backend.checkpoint();
            if (c > 0) {
                List<LogEntry> from = backend.entries(c);
                if (!from.isEmpty() && from.get(0).version() == c && from.get(0).op().equals("checkpoint")) {
                    base = c;
                    take(from);
                    return headNow();
                }
            }
        }
        take(backend.entries(base + entries.size()));
        return headNow();
    }

    private long headNow() {
        return base + entries.size() - 1;
    }

    private void take(List<LogEntry> read) throws IOException {
        for (LogEntry e : read) {
            if (e.version() != base + entries.size()) {
                throw new IOException(table + ": the log is not contiguous: entry " + (base + entries.size()) + " expected, " + e.version() + " read");
            }
            entries.add(e);
            e.added().forEach(s -> known.put(s.id(), s));
            if (e.op().equals("sweep") || e.op().equals("checkpoint")) {          // a checkpoint carries the cut the log held when it was written
                swept = Math.max(swept, e.cut());
            }
            latest = null;
        }
    }

    /** The entry {@code version} (reads the entries before the checkpoint this process started from when it is one of them). */
    private LogEntry entry(long version) throws IOException {
        if (version < base) {
            full();
        }
        return entries.get((int) (version - base));
    }

    /** Reads the entries before {@code base}, once: the whole log is held then. */
    private synchronized void full() throws IOException {
        if (base == 0) {
            return;
        }
        List<LogEntry> before = backend.entries(0);
        List<LogEntry> all = new ArrayList<>();
        for (LogEntry e : before) {
            if (e.version() < base) {
                all.add(e);
            }
        }
        if (all.size() != base) {
            throw new IOException(table + ": the log before its checkpoint " + base + " is not readable (" + all.size() + " entries)");
        }
        Map<String, Segment> newer = new HashMap<>(known);
        known.clear();
        all.forEach(e -> e.added().forEach(s -> known.put(s.id(), s)));
        known.putAll(newer);
        all.addAll(entries);
        entries.clear();
        entries.addAll(all);
        base = 0;
        latest = null;
    }

    /** The time of the table's first entry (what the table's identity is made of): kept by a checkpoint, so it survives it. */
    public synchronized long origin() throws IOException {
        refresh();
        if (entries.isEmpty()) {
            return -1;
        }
        return base == 0 ? entries.get(0).at() : entries.get(0).origin();
    }

    /** The table as it is now. */
    public synchronized Snapshot latest() throws IOException {
        long head = refresh();
        if (latest == null) {
            latest = replay(head);
        }
        return latest;
    }

    /**
     * The table as of {@code version}.
     *
     * @throws IOException when the table has no such version, or a sweep already cut it ({@link Sweep}: time travel reaches back the retention)
     */
    public synchronized Snapshot snapshot(long version) throws IOException {
        long head = refresh();
        if (version == head) {
            return latest();
        }
        if (version < 0 || version > head) {
            throw new IOException(table + ": no version " + version + " (the table's versions are listed by versions())");
        }
        if (version < swept) {
            throw new IOException("version " + version + " of " + table + " is no longer held: the sweep removed its rows (time travel reaches back the retention)");
        }
        if (version < base) {
            full();
        }
        return replay(version);
    }

    /** The table as {@code asOf} names it. */
    public synchronized Snapshot snapshot(AsOf asOf) throws IOException {
        if (asOf.latest()) {
            return latest();
        }
        TableVersion v = asOf.resolve(versions());
        if (v == null) {
            throw new IOException(asOf.missing(table));
        }
        return snapshot(v.version());
    }

    private Snapshot replay(long upTo) {
        Map<String, Segment> live = new LinkedHashMap<>();
        Map<String, String> columns = new LinkedHashMap<>();
        Map<String, String> properties = new LinkedHashMap<>();
        long at = 0;
        int from = 0;
        for (int i = (int) (upTo - base); i > 0; i--) {                  // from the newest checkpoint at or before the version
            if (entries.get(i).op().equals("checkpoint")) {
                from = i;
                break;
            }
        }
        for (int i = from; i <= upTo - base; i++) {
            LogEntry e = entries.get(i);
            if (e.op().equals("checkpoint")) {
                live.clear();
            }
            e.removed().forEach(live::remove);
            e.added().forEach(s -> live.put(s.id(), s));
            if (e.columns() != null) {
                columns = new LinkedHashMap<>(e.columns());
            }
            if (e.properties() != null) {
                properties = new LinkedHashMap<>(e.properties());
            }
            at = e.at();
        }
        SortedMap<LocalDate, List<Segment>> days = new TreeMap<>();
        live.values().forEach(s -> days.computeIfAbsent(s.date(), d -> new ArrayList<>()).add(s));
        days.values().forEach(l -> l.sort(Comparator.comparingLong(Segment::rank)));      // readers' order: the newest copy of an id wins; ties keep the order of 'added'
        return new Snapshot(upTo, at, columns, properties, days);
    }

    /** The versions a read can name, oldest first: from the sweep's cut (before any sweep, from the first). */
    public synchronized List<TableVersion> versions() throws IOException {
        refresh();
        long from = Math.max(0, swept);
        if (from < base) {
            full();
        }
        List<TableVersion> out = new ArrayList<>();
        for (long v = from; v <= headNow(); v++) {
            out.add(new TableVersion(v, Instant.ofEpochMilli(entry(v).at())));
        }
        return out;
    }

    /** The newest {@code newest} commits, newest first ({@link TableCommit}). */
    public synchronized List<TableCommit> history(int newest) throws IOException {
        TableCommit.checkNewest(newest);
        refresh();
        if (newest > entries.size()) {
            full();
        }
        List<TableCommit> all = new ArrayList<>();
        for (LogEntry e : entries) {
            Map<String, String> parameters = new LinkedHashMap<>();
            parameters.put("dates", String.join(",", e.dates().stream().map(LocalDate::toString).toList()));
            parameters.put("loads", String.join(",", e.loads()));
            if (e.batch() != null) {
                parameters.put("batch", e.batch());
            }
            Map<String, String> metrics = new LinkedHashMap<>();
            boolean state = e.op().equals("checkpoint");                  // a checkpoint lists the table, it adds nothing
            metrics.put("rows", String.valueOf(state ? 0 : e.added().stream().mapToLong(Segment::rows).sum()));
            metrics.put("segmentsAdded", String.valueOf(state ? 0 : e.added().size()));
            metrics.put("segmentsRemoved", String.valueOf(e.removed().size()));
            if (e.op().equals("sweep")) {
                parameters.put("cut", String.valueOf(e.cut()));
            }
            all.add(new TableCommit(e.version(), Instant.ofEpochMilli(e.at()), e.op(), parameters, metrics, ENGINE));
        }
        return TableCommit.newest(all, newest);
    }

    /** The business dates the table holds, with their rows. */
    public SortedMap<LocalDate, Long> dates() throws IOException {
        return latest().rowsByDate();
    }

    /** Whether an append of {@code batch} was committed for {@code date} already. */
    public synchronized boolean appended(LocalDate date, String batch) throws IOException {
        refresh();
        if (batch != null) {
            full();                                      // a batch may have been committed before the checkpoint
        }
        return batch != null && entries.stream().anyMatch(e -> e.op().equals("append") && batch.equals(e.batch()) && e.touches(date));
    }

    /** A segment the log has listed (live or not), or null. */
    public synchronized Segment segment(String id) throws IOException {
        refresh();
        full();
        return known.get(id);
    }

    /** Every segment id the log has listed. */
    public synchronized Set<String> knownIds() throws IOException {
        refresh();
        full();
        return new HashSet<>(known.keySet());
    }

    // ---- commits

    /**
     * Declares the table's columns (and a new table's properties) in an entry of their own: nothing else changes. No entry when the
     * columns are as they are. Returns the version, or -1 when there was nothing to write.
     */
    public long declare(Map<String, String> columns, Map<String, String> properties) throws IOException {
        while (true) {
            long head = refresh();
            Snapshot now = latest();
            if (sameColumns(now.columns(), columns)) {
                return -1;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "schema", List.of(), List.of(), null, List.of(), List.of(), columns,
                    head < 0 ? properties : null);
            if (backend.append(head, e)) {
                return e.version();
            }
        }
    }

    /**
     * Makes sure the table's columns include {@code wanted}: the columns that are not there yet are added after the existing ones, in one
     * entry of their own (nothing else changes), and the columns of the table as they stand then are returned. A store whose rows are
     * positional (the bins of an Aerospike record) calls it before its first row, so two writers adding different columns at once get
     * different positions, never the same one. No entry is written when every wanted column is there.
     */
    public Map<String, String> ensureColumns(Map<String, String> wanted, Map<String, String> properties) throws IOException {
        while (true) {
            long head = refresh();
            Snapshot now = latest();
            Map<String, String> out = merged(now.columns(), wanted);
            if (out == null) {
                return now.columns();
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "schema", List.of(), List.of(), null, List.of(), List.of(), out, head < 0 ? properties : null);
            if (backend.append(head, e)) {
                return out;
            }
        }
    }

    /**
     * Commits one date. A replace commits only when no entry after {@code base} changed the date (for a slice: the slice); otherwise
     * nothing is committed and {@link LostReplace} is thrown. An append is retried on every lost race, so appends at once all land; one
     * whose batch was committed for the date is not committed again.
     *
     * @return the version of the entry; -1 when nothing was committed (nothing to add, nothing to take out, or a batch already in)
     */
    public long commit(Commit c) throws IOException {
        return commit(c, false);
    }

    /**
     * As {@link #commit(Commit)}, for a store whose rows are positional: the commit fails, before anything is written, when the columns of
     * the log, as they stand at the head it would append to, do not place the commit's columns at the positions they had when the rows were
     * written (another writer added a column there first). The segments are not listed; the caller drops them and the load is run again.
     */
    public long commitPositional(Commit c) throws IOException {
        return commit(c, true);
    }

    /** A positional commit found the columns of the log placed otherwise than its rows were written (see {@link #commitPositional}); nothing was committed. */
    public static final class ColumnsMoved extends IOException {
        private static final long serialVersionUID = 1L;

        ColumnsMoved(String message) {
            super(message);
        }
    }

    private long commit(Commit c, boolean positional) throws IOException {
        boolean replace = c.op().equals("replace");
        if (!replace && !c.op().equals("append")) {
            throw new IllegalArgumentException("a commit is a replace or an append, not " + c.op());
        }
        while (true) {
            long head = refresh();
            if (!replace && appended(c.date(), c.batch())) {
                return -1;
            }
            if (replace && lost(c, head)) {
                throw new LostReplace(table, c.date());
            }
            Snapshot now = latest();
            List<String> removed = replace ? takenOut(now, c) : List.of();
            Map<String, String> columns = merged(now.columns(), c.columns());
            if (positional && c.columns() != null) {
                List<String> placed = new ArrayList<>((columns == null ? now.columns() : columns).keySet());
                int at = 0;
                for (String name : c.columns().keySet()) {
                    if (placed.indexOf(name) != at++) {
                        throw new ColumnsMoved(table + ": the columns of the table changed while this load ran (" + name + " is not at the position its rows were written at): "
                                + "nothing was committed; run the load again");
                    }
                }
            }
            if (c.added().isEmpty() && removed.isEmpty()) {
                if (columns != null) {
                    declare(columns, c.properties());
                }
                return -1;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), c.op(), List.of(c.date()), c.loads(), c.batch(), ranked(head + 1, c.added()), removed, columns,
                    head < 0 ? c.properties() : null);
            if (backend.append(head, e)) {
                return e.version();
            }
        }
    }

    /** Whether an entry after the load's base changed what this replace takes out (the date, or its slice of it). */
    private synchronized boolean lost(Commit c, long head) throws IOException {
        if (c.base() + 1 < base) {
            full();
        }
        for (long v = c.base() + 1; v <= head; v++) {
            LogEntry e = entry(v);
            if (!e.touches(c.date())) {
                continue;
            }
            if (c.slice().isEmpty()) {
                return true;
            }
            for (Segment s : e.added()) {
                if (s.date().equals(c.date()) && s.inSlice(c.slice())) {
                    return true;
                }
            }
            for (String id : e.removed()) {
                Segment s = known.get(id);
                if (s != null && s.date().equals(c.date()) && s.inSlice(c.slice())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The ids of the date's live segments this replace takes out: its slice's, and for partitionsOnly those of the partitions it writes. */
    private static List<String> takenOut(Snapshot now, Commit c) {
        Set<List<String>> parts = new HashSet<>();
        if (c.partitionsOnly()) {
            parts = TableWriter.partitionsOf(c.added().stream()
                    .map(s -> new WrittenFile(s.id(), s.rows(), s.bytes(), s, s.partition().toArray(new String[0]), null, null)).toList());
        }
        List<String> out = new ArrayList<>();
        for (Segment s : now.segments(c.date())) {
            if (s.inSlice(c.slice()) && (!c.partitionsOnly() || parts.contains(s.partition()))) {
                out.add(s.id());
            }
        }
        return out;
    }

    /**
     * The columns an entry carries: the table's own as of the head this attempt reads plus the ones {@code wanted} adds (additively, so a
     * writer that began before another added a column cannot take it away); null when that is what the table has already.
     */
    private static Map<String, String> merged(Map<String, String> now, Map<String, String> wanted) {
        if (wanted == null) {
            return null;
        }
        Map<String, String> out = new LinkedHashMap<>(now);
        wanted.forEach(out::putIfAbsent);
        return sameColumns(now, out) ? null : out;
    }

    private static boolean sameColumns(Map<String, String> a, Map<String, String> b) {
        return new ArrayList<>(a.entrySet()).equals(new ArrayList<>(b.entrySet()));
    }

    /**
     * Commits a rewrite of one date ({@link Rewrite}): the segments {@code removed} out, {@code added} in, when no entry after
     * {@code base} touched the date. False (nothing committed) when one did; the caller drops what it wrote. The segments carry their
     * ranks (the newest rank of the run each replaces).
     */
    boolean commitRewrite(LocalDate date, long base, List<String> removed, List<Segment> added) throws IOException {
        while (true) {
            long head = refresh();
            if (touchedSince(date, base, head)) {
                return false;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "rewrite", List.of(date), List.of(), null, added, removed, null, null);
            if (backend.append(head, e)) {
                return true;
            }
        }
    }

    private synchronized boolean touchedSince(LocalDate date, long since, long head) throws IOException {
        for (long v = since + 1; v <= head; v++) {
            if (entry(v).touches(date)) {
                return true;
            }
        }
        return false;
    }

    /** Removes whole business dates in one commit; a line per date removed. Nothing is changed on a dry run. */
    public List<DateChange> deleteDates(Set<LocalDate> dates, boolean dryRun) throws IOException {
        while (true) {
            long head = refresh();
            Snapshot now = latest();
            List<DateChange> out = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            List<LocalDate> hit = new ArrayList<>();
            for (LocalDate d : new TreeSet<>(dates)) {
                List<Segment> segs = now.segments(d);
                if (segs.isEmpty()) {
                    continue;
                }
                segs.forEach(s -> removed.add(s.id()));
                hit.add(d);
                out.add(new DateChange(d, now.rows(d), 0, -1));
            }
            if (out.isEmpty() || dryRun) {
                return out;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "delete", hit, List.of(), null, List.of(), removed, null, null);
            if (backend.append(head, e)) {
                return out.stream().map(c -> new DateChange(c.date(), c.removed(), 0, e.version())).toList();
            }
        }
    }

    /**
     * Undoes load {@code loadId}: each date whose rows hold the load loses them (a segment of the load alone goes whole; a segment that
     * mixes loads is written again without the load's rows, through {@code store}), and a date the load replaced gets back the segments
     * that replace took out, with the rows later loads appended kept. One commit; a line per date changed. Nothing is changed on a dry run.
     *
     * @param store only needed when a segment mixes the load with others (null: refused then)
     */
    public List<DateChange> undo(String loadId, boolean dryRun, SegmentStore store) throws IOException {
        while (true) {
            long head = refresh();
            Snapshot now = latest();
            List<DateChange> out = new ArrayList<>();
            List<LocalDate> dates = new ArrayList<>();
            List<String> removed = new ArrayList<>();
            List<Segment> added = new ArrayList<>();
            List<Segment> made = new ArrayList<>();
            for (LocalDate d : now.dates()) {
                List<Segment> hit = now.segments(d).stream().filter(s -> s.holds(loadId)).toList();
                if (hit.isEmpty()) {
                    continue;
                }
                long rows = 0;
                for (Segment s : hit) {
                    rows += s.rowsOf(loadId);
                    removed.add(s.id());
                    if (!s.onlyOf(loadId) && !dryRun) {
                        if (store == null) {
                            throw new IllegalStateException(table + ": " + s.id() + " mixes load " + loadId + " with other loads: undoing it needs the segment store");
                        }
                        for (Segment rest : store.rewrite(() -> SegmentPlan.newId(d), List.of(s), l -> !l.equals(loadId), false, Long.MAX_VALUE)) {
                            added.add(rest.withRank(s.rank()));          // the remainder stands where the segment stood
                            made.add(rest);
                        }
                    }
                }
                long restored = 0;
                for (Segment s : restoredBy(loadId, d, now, head)) {
                    restored += s.rows();
                    added.add(s);
                }
                dates.add(d);
                out.add(new DateChange(d, rows, restored, -1));
            }
            if (out.isEmpty() || dryRun) {
                return out;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "undo", dates, List.of(loadId), null, ranked(head + 1, added), removed, null, null);
            if (backend.append(head, e)) {
                return out.stream().map(c -> new DateChange(c.date(), c.removed(), c.restored(), e.version())).toList();
            }
            for (Segment s : made) {
                store.drop(s);                                 // the race was lost: what this attempt wrote is not listed
            }
        }
    }

    /** The segments the newest replace of {@code date} by {@code loadId} took out and that are not live now (empty when it replaced nothing). */
    private synchronized List<Segment> restoredBy(String loadId, LocalDate date, Snapshot now, long head) throws IOException {
        full();                                          // the replace may be older than the checkpoint
        LogEntry wrote = null;
        for (int i = (int) head; i >= 0 && wrote == null; i--) {
            LogEntry e = entries.get(i);
            if (e.op().equals("replace") && e.touches(date) && e.loads().contains(loadId)) {
                wrote = e;
            }
        }
        List<Segment> out = new ArrayList<>();
        if (wrote == null) {
            return out;
        }
        if (!wrote.removed().isEmpty() && wrote.version() <= swept) {
            throw new IOException("the rows load " + loadId + " replaced in " + table + " (" + date + ") are no longer held: the sweep removed them (an undo reaches back the retention)");
        }
        Set<String> live = now.liveIds();
        for (String id : wrote.removed()) {
            Segment s = known.get(id);
            if (s != null && s.date().equals(date) && !live.contains(id)) {
                out.add(s);
            }
        }
        return out;
    }

    // ---- what Sweep reads

    /** The entries, oldest first (a copy). */
    synchronized List<LogEntry> entries() throws IOException {
        refresh();
        full();
        return List.copyOf(entries);
    }

    /**
     * Records a sweep's cut as an entry of its own (the head's compare-and-set serialises it with every commit and undo; the caller drops
     * the rows after). Nothing is written when the log was cut at {@code cut} or later already. Returns the version, or -1 then.
     */
    long recordSweep(long cut) throws IOException {
        while (true) {
            long head = refresh();
            if (cut <= swept) {
                return -1;
            }
            LogEntry e = new LogEntry(head + 1, stamp(head), "sweep", List.of(), List.of(), null, List.of(), List.of(), null, null, cut);
            if (backend.append(head, e)) {
                return e.version();
            }
        }
    }

    /**
     * Writes a checkpoint: an entry that lists the table as it stands (every live segment with its rank, the columns and the properties) and
     * the time of the first entry, so a process opening the table reads from it. It changes nothing a reader sees and takes no lock beyond the
     * head's compare-and-set. Nothing is written when the head is a checkpoint already. Returns the version, or -1 then.
     */
    public long checkpoint() throws IOException {
        while (true) {
            long head = refresh();
            if (head < 0) {
                return -1;
            }
            if (entry(head).op().equals("checkpoint")) {
                return -1;
            }
            Snapshot now = latest();
            List<Segment> live = new ArrayList<>();
            now.dates().forEach(d -> live.addAll(now.segments(d)));
            LogEntry e = new LogEntry(head + 1, stamp(head), "checkpoint", List.of(), List.of(), null, live, List.of(), now.columns(), now.properties(), swept,
                    origin());
            if (backend.append(head, e)) {
                backend.checkpointed(e.version());
                return e.version();
            }
        }
    }

    long now() {
        return clock.getAsLong();
    }
}
