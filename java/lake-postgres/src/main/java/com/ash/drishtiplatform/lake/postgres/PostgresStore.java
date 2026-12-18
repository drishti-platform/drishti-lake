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

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.rowstore.Rewrite;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.SegmentLog;
import com.ash.drishtiplatform.lake.rowstore.Snapshot;
import com.ash.drishtiplatform.lake.rowstore.Sweep;
import com.ash.drishtiplatform.lake.spi.Capabilities;
import com.ash.drishtiplatform.lake.spi.Column;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.DateChange;
import com.ash.drishtiplatform.lake.spi.Row;
import com.ash.drishtiplatform.lake.spi.RowScan;
import com.ash.drishtiplatform.lake.spi.ScanRequest;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableProperties;
import com.ash.drishtiplatform.lake.spi.TableProtocol;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableStore;
import com.ash.drishtiplatform.lake.spi.TableVersion;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import java.io.IOException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The PostgreSQL store: a lake table is one partitioned table of typed columns in the lake's schema, with its commit log and segment
 * registry beside it ({@link PgLogBackend}, {@link PgTables}). Everything a lake table does beyond rows (atomic commits, replace and append
 * with the optimistic check, a batch committed once, undo by load id, delete of dates, versions, history, time travel, compact, sort and the
 * sweep) comes from the segment log the database stores share ({@link SegmentLog}); what is here is the PostgreSQL part: write a segment
 * with COPY, keep the log's entries with a compare-and-set, and the refusals (an append-only table takes no replace, delete or undo).
 *
 * <p>A table's place is the lake's schema; its name is {@code <domain>__<table>}. One store serves one database (its {@link PgConnect}).
 * The reading side is the lake reader ({@link #open}, {@link PgLakeReader}); the store's {@code scan} answers from it.
 */
public final class PostgresStore implements TableStore {

    public static final String FORMAT = "postgres";

    /** The writer of every commit of a PostgreSQL table, as a history names it. */
    public static final String ENGINE = SegmentLog.ENGINE;

    static final String LOAD_ID = "_load_id";
    static final String SOURCE_FILE = "_source_file";

    /** The columns every table of this store has (first, in this order). */
    public static final Columns BASE = Columns.of(List.of(new Column("id", ColumnType.STRING), new Column("business_date", ColumnType.DATE),
            new Column("doc", ColumnType.STRING)));

    /**
     * The shortest retention a sweep keeps: segments of a load that has not committed yet are unlisted, and the sweep takes unlisted segments
     * older than the retention as abandoned (as Delta's vacuum takes unreferenced files), so a retention shorter than the longest load would
     * delete a running load's rows. A shorter retention asked for is raised to this.
     */
    public static final Duration MIN_RETENTION = Duration.ofHours(24);

    /** Why a PostgreSQL table has no protocol. */
    static final String NO_PROTOCOL = "a PostgreSQL table is plain rows and its log in the database, with no reader or writer versions";

    static final Capabilities CAPABILITIES = Capabilities.allBut(com.ash.drishtiplatform.lake.spi.Capability.PARTITION_BY_COLUMNS, "the table is partitioned by the date alone; a promoted column (promote:) serves where Delta partitions by a column",
            com.ash.drishtiplatform.lake.spi.Capability.NUL_IN_TEXT, "a PostgreSQL text value cannot hold a NUL character");

    private final PgConnect connect;
    private PgConnect readers;
    private final Duration minRetention;
    /** Wraps each table's log backend (tests only: the identity in production). */
    private java.util.function.UnaryOperator<com.ash.drishtiplatform.lake.rowstore.LogBackend> backends = b -> b;
    private final Map<String, SegmentLog> logs = new ConcurrentHashMap<>();

    private PostgresStore(PgConnect connect, Duration minRetention) {
        this.connect = connect;
        this.minRetention = minRetention;
    }

    /** The store of the database {@code connect} reaches. */
    public static PostgresStore create(PgConnect connect) {
        return new PostgresStore(connect, MIN_RETENTION);
    }

    /** As {@link #create}, with a shorter minimum retention than a production site would keep (tests only). */
    static PostgresStore createForTest(PgConnect connect, Duration minRetention) {
        return new PostgresStore(connect, minRetention);
    }

    /** This store with its log backends wrapped (tests only: a backend that fails after it committed). */
    PostgresStore wrapBackends(java.util.function.UnaryOperator<com.ash.drishtiplatform.lake.rowstore.LogBackend> wrap) {
        this.backends = wrap;
        return this;
    }

    /**
     * The pool every reader of this store shares (made on first use, closed with the store's connector): reads never wait for a load's
     * connections, and a process holds at most {@code 2 x pool.size} connections however many lakes or domains it opens.
     */
    synchronized PgConnect readerPool() {
        if (readers == null) {
            readers = connect.sibling();
        }
        return readers;
    }

    /**
     * The row retention applied to the table: a line ({@code date}, {@code rows}, {@code dropped}) per business date that holds a row the
     * retention drops, and, unless {@code dryRun}, that date written again without those rows in one commit. The ages are of every row the
     * live segments hold; {@code maxRows} cuts at the table-wide count, as in the other stores.
     */
    public List<Map<String, Object>> retention(LakeRuntime runtime, TableRef table, com.ash.drishtiplatform.lake.common.RowRetention r, java.time.Instant now,
            boolean dryRun) throws IOException {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!r.active()) {
            return out;
        }
        PgLakeReader reader = new PgLakeReader(this, readerPool(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        PgSnapshot snap = (PgSnapshot) reader.table(table.table()).snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST)
                .orElseThrow(() -> new IOException("no PostgreSQL table " + table.location()));
        List<java.time.Instant> ages = new ArrayList<>();
        if (r.maxRows() != null) {
            for (LocalDate d : snap.dates()) {
                snap.ages(d, r, com.ash.drishtiplatform.lake.common.RowRetention.dayStart(d.toString()), (seg, row, age) -> ages.add(age));
            }
        }
        com.ash.drishtiplatform.lake.common.RowRetention.Judge judge = r.judge(ages, now);
        ages.clear();
        for (LocalDate d : snap.dates()) {
            Map<String, java.util.Set<Long>> dropped = new java.util.HashMap<>();
            long[] count = new long[2];
            snap.ages(d, r, com.ash.drishtiplatform.lake.common.RowRetention.dayStart(d.toString()), (seg, row, age) -> {
                count[0]++;
                if (!judge.keeps(age)) {
                    count[1]++;
                    dropped.computeIfAbsent(seg, k -> new java.util.HashSet<>()).add(row);
                }
            });
            if (count[1] == 0) {
                continue;
            }
            Map<String, Object> line = new java.util.LinkedHashMap<>();
            line.put("date", d.toString());
            line.put("rows", count[0]);
            line.put("dropped", count[1]);
            out.add(line);
        }
        if (!dryRun && !out.isEmpty()) {
            SegmentLog log = log(table);
            TableProperties.refuseRewrite(log.latest().properties(), table.name(), "row retention");
            for (Map<String, Object> line : out) {
                LocalDate d = LocalDate.parse((String) line.get("date"));
                Map<String, java.util.Set<Long>> dropped = new java.util.HashMap<>();
                snap.ages(d, r, com.ash.drishtiplatform.lake.common.RowRetention.dayStart(d.toString()), (seg, row, age) -> {
                    if (!judge.keeps(age)) {
                        dropped.computeIfAbsent(seg, k -> new java.util.HashSet<>()).add(row);
                    }
                });
                if (Rewrite.dropRows(log, segmentStore(table), d, dropped).version() < 0) {
                    throw new IOException(table.name() + " " + d + ": the date changed while the retention ran; run it again");
                }
            }
        }
        return out;
    }

    /**
     * Lays out the dates {@code wanted} again as a reader sees them: each id's newest copy only, sorted by id, in one segment per partition and
     * slice, in one commit a date. A date that is already one segment per group is left alone unless {@code force}. Returns the dates written
     * (on a dry run: that would be).
     */
    public List<String> relayout(LakeRuntime runtime, TableRef table, java.util.function.Predicate<LocalDate> wanted, boolean force, boolean dryRun) throws IOException {
        SegmentLog log = log(table);
        List<String> done = new ArrayList<>();
        Snapshot snap = log.latest();
        PgLakeReader reader = new PgLakeReader(this, readerPool(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        PgSnapshot read = (PgSnapshot) reader.table(table.table()).snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST)
                .orElseThrow(() -> new IOException("no PostgreSQL table " + table.location()));
        for (LocalDate d : snap.dates()) {
            if (!wanted.test(d)) {
                continue;
            }
            Map<List<Object>, Integer> groups = new java.util.HashMap<>();
            for (Segment s : snap.segments(d)) {
                groups.merge(List.of(String.valueOf(s.partition()), String.valueOf(s.slice())), 1, Integer::sum);
            }
            Map<String, java.util.Set<Long>> older = read.olderCopies(d);
            if (!force && older.isEmpty() && groups.values().stream().noneMatch(n -> n > 1)) {
                continue;                                             // one segment a group and no older copy to leave out: laid out already
            }
            done.add(d.toString());
            if (!dryRun) {
                TableProperties.refuseRewrite(snap.properties(), table.name(), "a relayout");
                Rewrite.run(log, segmentStore(table), d, new Rewrite.Plan(Long.MAX_VALUE, true), older);
            }
        }
        return done;
    }

    /** Packs the dates' small segments (two or more under {@code targetBytes}) into larger ones, one commit a date; the dates written (on a dry run: that would be). */
    public List<String> compact(TableRef table, long targetBytes, boolean dryRun) throws IOException {
        SegmentLog log = log(table);
        List<String> done = new ArrayList<>();
        for (LocalDate d : log.latest().dates()) {
            List<Segment> segs = log.latest().segments(d);
            if (segs.size() < 2 || segs.stream().filter(s -> s.bytes() < targetBytes).count() < 2) {
                continue;
            }
            if (dryRun) {
                done.add(d.toString());
            } else if (Rewrite.run(log, segmentStore(table), d, new Rewrite.Plan(targetBytes, false)).segmentsIn() > 0) {
                done.add(d.toString());
            }
        }
        return done;
    }

    /** Every table of the schema ({@code <domain>/<table>}), sorted. */
    public List<String> tables() throws IOException {
        return PgLogBackend.allTables(connect);
    }

    /** Closes the store's pools (the writers' and the readers'): its connections are returned to the database. */
    public synchronized void close() {
        connect.close();
        if (readers != null) {
            readers.close();
        }
    }

    public PgConnect connect() {
        return connect;
    }

    @Override
    public String format() {
        return FORMAT;
    }

    @Override
    public com.ash.drishtiplatform.lake.spi.StoreOptions options() {
        return new com.ash.drishtiplatform.lake.spi.StoreOptions("database", java.util.Set.of());
    }

    @Override
    public Capabilities capabilities() {
        return CAPABILITIES;
    }

    // ---- the log of a table

    SegmentLog log(TableRef table) {
        return logs.computeIfAbsent(PgNames.key(table), k -> new SegmentLog(k, backends.apply(new PgLogBackend(connect, k))));
    }

    PgSegmentStore segmentStore(TableRef table) {
        return new PgSegmentStore(connect, PgNames.key(table), PgNames.relation(table));
    }

    /** The table's columns as a snapshot of its log lists them; null when the table has no log yet. */
    Columns columnsOf(Snapshot snapshot) {
        if (!snapshot.exists()) {
            return null;
        }
        List<Column> out = new ArrayList<>();
        snapshot.columns().forEach((n, t) -> out.add(new Column(n, ColumnType.valueOf(t))));
        return Columns.of(out);
    }

    // ---- TableStore

    @Override
    public boolean exists(LakeRuntime runtime, TableRef table) throws IOException {
        return log(table).latest().exists();
    }

    @Override
    public Columns columns(LakeRuntime runtime, TableRef table) throws IOException {
        Columns c = columnsOf(log(table).latest());
        if (c == null) {
            throw new IOException("no PostgreSQL table " + PgNames.q(connect.schema(), PgNames.relation(table)) + " (its log has no entry)");
        }
        return c;
    }

    @Override
    public SortedMap<LocalDate, Long> dates(LakeRuntime runtime, TableRef table) throws IOException {
        return log(table).dates();
    }

    @Override
    public List<TableVersion> versions(LakeRuntime runtime, TableRef table) throws IOException {
        return log(table).versions();
    }

    @Override
    public List<TableCommit> history(LakeRuntime runtime, TableRef table, int newest) throws IOException {
        return log(table).history(newest);
    }

    @Override
    public Map<String, String> properties(LakeRuntime runtime, TableRef table) throws IOException {
        return log(table).latest().properties();
    }

    @Override
    public java.util.Optional<TableProtocol> protocol(LakeRuntime runtime, TableRef table) throws IOException {
        return exists(runtime, table) ? java.util.Optional.of(TableProtocol.notApplicable(NO_PROTOCOL)) : java.util.Optional.empty();
    }

    @Override
    public RowScan scan(LakeRuntime runtime, TableRef table, ScanRequest request) throws IOException {
        PgLakeReader reader = new PgLakeReader(this, readerPool(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        com.ash.drishtiplatform.lake.read.TableSnapshot snap = reader.table(table.table()).snapshot(request.asOf())
                .orElseThrow(() -> new IOException("no PostgreSQL table " + table.location()));
        Columns all = snap.columns();
        List<String> names = request.columns().isEmpty() ? all.names() : request.columns();
        List<Column> cols = new ArrayList<>();
        for (String n : names) {
            int i = all.indexOf(n);
            if (i < 0) {
                throw new IllegalArgumentException("no column " + n + " in " + table.location() + " (it has " + all.names() + ")");
            }
            cols.add(all.get(i));
        }
        Columns out = Columns.of(cols);
        List<Row> rows = new ArrayList<>();
        long[] count = new long[3];                                  // segments read, segments skipped (a date not asked for), rows read
        for (LocalDate date : snap.dates()) {
            int files = snap.day(date).map(d -> d.files().size()).orElse(0);
            if (!request.wants(date)) {
                count[1] += files;
                continue;
            }
            List<com.ash.drishtiplatform.lake.read.DataFile> day = snap.day(date).map(d -> d.files()).orElse(List.of());
            for (int f = 0; f < files; f++) {
                if (!com.ash.drishtiplatform.lake.io.read.Pruning.mayHold(request.where(), date, day.get(f).partition(), c -> null)) {
                    count[1]++;                                       // the segment's constant partition values cannot satisfy the filter
                    continue;
                }
                count[0]++;
                snap.scanFile(date, f, names, request.where(), v -> {
                    count[2]++;
                    rows.add(new Row(out, v.clone()));
                });
            }
        }
        return RowScan.of(out, rows, new com.ash.drishtiplatform.lake.spi.ScanStats(count[0], count[1], count[2], rows.size()));
    }

    /**
     * Every row the table's live segments hold (each copy of an id, not only the newest), all columns, as of the latest version: what the
     * table holds, for a dump or a check. A reader never sees the older copies; the sweep removes the segments that hold only those.
     */
    public RowScan copies(LakeRuntime runtime, TableRef table) throws IOException {
        PgLakeReader reader = new PgLakeReader(this, readerPool(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        PgSnapshot snap = (PgSnapshot) reader.table(table.table()).snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST)
                .orElseThrow(() -> new IOException("no PostgreSQL table " + table.location()));
        Columns all = snap.columns();
        List<Row> rows = new ArrayList<>();
        for (LocalDate date : snap.dates()) {
            int files = snap.day(date).map(d -> d.files().size()).orElse(0);
            for (int f = 0; f < files; f++) {
                snap.copies(date, f, all.names(), v -> rows.add(new Row(all, v.clone())));
            }
        }
        return RowScan.of(all, rows);
    }

    @Override
    public com.ash.drishtiplatform.lake.read.LakeReader open(LakeRuntime runtime, com.ash.drishtiplatform.lake.read.LakeAddress address) {
        return new PgLakeReader(this, readerPool(), runtime, address);
    }

    @Override
    public TableWriter writer(WriteSpec spec) throws IOException {
        return new PostgresWriter(this, connect, spec);
    }

    @Override
    public List<DateChange> deleteDates(LakeRuntime runtime, TableRef table, Set<LocalDate> dates, boolean dryRun) throws IOException {
        SegmentLog log = log(table);
        if (!dryRun && !log.deleteDates(dates, true).isEmpty()) {
            TableProperties.refuseRewrite(log.latest().properties(), table.name(), "a delete of dates");
        }
        return log.deleteDates(dates, dryRun);
    }

    @Override
    public List<DateChange> undo(LakeRuntime runtime, TableRef table, String loadId, boolean dryRun) throws IOException {
        SegmentLog log = log(table);
        if (!dryRun && !log.undo(loadId, true, null).isEmpty()) {
            TableProperties.refuseRewrite(log.latest().properties(), table.name(), "an undo");
        }
        return log.undo(loadId, dryRun, segmentStore(table));
    }

    // ---- maintenance (the shared rewrite and sweep over this store's segments)

    /** Compacts or sorts one date: the segments written again as fewer, larger ones in one commit ({@link Rewrite}). */
    public Rewrite.Result rewrite(TableRef table, LocalDate date, Rewrite.Plan plan) throws IOException {
        return Rewrite.run(log(table), segmentStore(table), date, plan);
    }

    /**
     * Deletes the rows of segments no kept version lists and of abandoned loads ({@link Sweep}). The retention is at least
     * {@link #MIN_RETENTION}: a shorter one is raised, so a long load never loses its segments.
     */
    public Sweep.Result sweep(TableRef table, Duration retention, boolean dryRun) throws IOException {
        Duration keep = retention.compareTo(minRetention) < 0 ? minRetention : retention;
        return Sweep.run(log(table), segmentStore(table), keep, dryRun);
    }

    /**
     * Writes a checkpoint of the table's log ({@link SegmentLog#checkpoint}): a process opening the table then reads its log from it, not from
     * the first entry. Returns the version, -1 when the log's head is a checkpoint already (or the table has no log).
     */
    public long checkpoint(TableRef table) throws IOException {
        return log(table).checkpoint();
    }

    /** The live segments of every date, newest version (what a reader of the table reads). */
    public List<Segment> liveSegments(TableRef table) throws IOException {
        return log(table).latest().all();
    }
}
