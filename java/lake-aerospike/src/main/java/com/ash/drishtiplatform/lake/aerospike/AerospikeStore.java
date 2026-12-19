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
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The Aerospike store: a lake table is the records of one set in the lake's namespace (a record per row, columns in positional bins), with its
 * commit log and segment registry beside it ({@link AsLogBackend}, {@link AsSegment}). Like every table of the database stores it has the same
 * shape as a Delta table: one table, the nested document in the row, lists and vectors as lists, rows grouped by business date (a segment is
 * one date's) and no child table. Everything a lake table does beyond rows (atomic commits, replace and append with the optimistic check, a
 * batch committed once, undo by load id, delete of dates, versions, history, time travel, compact, sort and the sweep) comes from the
 * segment log the database stores share ({@link SegmentLog}); what is here is the Aerospike part: write a segment in batches, keep the log's
 * entries with a create-only write, and the refusals (an append-only table takes no replace, delete or undo).
 *
 * <p>A table's place is the lake's namespace; its set is {@code <domain>__<table>}. One store serves one cluster ({@link AsConnect}).
 */
public final class AerospikeStore implements TableStore {

    public static final String FORMAT = "aerospike";
    /** The writer of every commit of an Aerospike table, as a history names it. */
    public static final String ENGINE = SegmentLog.ENGINE;
    static final String LOAD_ID = "_load_id";
    static final String SOURCE_FILE = "_source_file";
    /** The columns every table of this store has (first, in this order). */
    public static final Columns BASE = Columns.of(List.of(new Column("id", ColumnType.STRING), new Column("business_date", ColumnType.DATE),
            new Column("doc", ColumnType.STRING)));
    /** The shortest retention a sweep keeps (see the PostgreSQL store: a running load's unlisted segments must not be taken as abandoned). */
    public static final Duration MIN_RETENTION = Duration.ofHours(24);
    static final String NO_PROTOCOL = "an Aerospike table is plain records and its log in the namespace, with no reader or writer versions";
    static final Capabilities CAPABILITIES = Capabilities.allBut(com.ash.drishtiplatform.lake.spi.Capability.PARTITION_BY_COLUMNS, "the table is partitioned by the date alone; a promoted column (promote:) serves where Delta partitions by a column");

    private final AsConnect connect;
    private final Duration minRetention;
    /** Wraps each table's log backend (tests only: the identity in production). */
    private java.util.function.UnaryOperator<com.ash.drishtiplatform.lake.rowstore.LogBackend> backends = b -> b;
    private final Map<String, SegmentLog> logs = new ConcurrentHashMap<>();
    private AsConnect readers;

    private AerospikeStore(AsConnect connect, Duration minRetention) {
        this.connect = connect;
        this.minRetention = minRetention;
    }

    /** The store of the cluster {@code connect} reaches. */
    public static AerospikeStore create(AsConnect connect) {
        return new AerospikeStore(connect, MIN_RETENTION);
    }

    /** As {@link #create}, with a shorter minimum retention than a production site would keep (tests only). */
    static AerospikeStore createForTest(AsConnect connect, Duration minRetention) {
        return new AerospikeStore(connect, minRetention);
    }

    AerospikeStore wrapBackends(java.util.function.UnaryOperator<com.ash.drishtiplatform.lake.rowstore.LogBackend> wrap) {
        this.backends = wrap;
        return this;
    }

    public AsConnect connect() {
        return connect;
    }

    /**
     * The client every reader of this store shares (made on first use, closed with the store): reads never wait for a load's connections, and
     * a store has one reading client however many readers are open.
     */
    synchronized AsConnect readerConnect() {
        if (readers == null) {
            readers = connect.sibling();
        }
        return readers;
    }

    /** Closes the store's clients (the writers' and the readers'). */
    public synchronized void close() {
        connect.close();
        if (readers != null) {
            readers.close();
            readers = null;
        }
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
        return logs.computeIfAbsent(AsNames.key(table), k -> new SegmentLog(k, backends.apply(new AsLogBackend(connect, k))));
    }

    AsSegmentStore segmentStore(TableRef table) {
        return new AsSegmentStore(connect, AsNames.key(table), AsNames.set(table), () -> {
            try {
                return log(table).latest().columns();
            } catch (IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        });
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

    /** Every table of the namespace ({@code <domain>/<table>}), sorted. */
    public List<String> tables() throws IOException {
        Set<String> out = ConcurrentHashMap.newKeySet();                // a scan calls back from several threads on a cluster
        try {
            connect.client().scanAll(new com.aerospike.client.policy.ScanPolicy(), connect.namespace(), AsNames.LOG, (key, record) -> out.add(record.getString("t")), "t");
        } catch (com.aerospike.client.AerospikeException e) {
            throw new IOException("the tables of " + connect.describe() + " are not readable: " + e.getMessage(), e);
        }
        return new ArrayList<>(new TreeSet<>(out));
    }

    /** The tables of one domain of the namespace (their names under it), sorted. */
    List<String> tables(String domain) throws IOException {
        String prefix = domain + "/";
        List<String> out = new ArrayList<>();
        for (String t : tables()) {
            if (t.startsWith(prefix)) {
                out.add(t.substring(prefix.length()));
            }
        }
        return out;
    }

    /**
     * Removes a table: its set is truncated (a truncate is durable, so no row comes back after a cold restart), then its log entries,
     * checkpoint pointer and registry entries are deleted. The log, the checkpoints and the registry are sets of every table of the namespace,
     * so only the table's own records can go, and an ordinary delete is not durable: after a cold restart of a node a deleted log entry can
     * return and join the log of a table made again under the same name. To start a name afresh, use {@link #dropLake} (which truncates the
     * shared sets too) or a new table name.
     */
    public void dropTable(TableRef table) throws IOException {
        String ns = connect.namespace();
        String key = AsNames.key(table);
        try {
            connect.client().truncate(null, ns, AsNames.set(table), null);
            for (String set : new String[] {AsNames.LOG, AsNames.SEGMENTS, AsNames.CHECKPOINTS}) {
                com.aerospike.client.policy.ScanPolicy sp = new com.aerospike.client.policy.ScanPolicy();
                sp.includeBinData = false;
                sp.filterExp = com.aerospike.client.exp.Exp.build(com.aerospike.client.exp.Exp.eq(com.aerospike.client.exp.Exp.stringBin("t"),
                        com.aerospike.client.exp.Exp.val(key)));
                List<com.aerospike.client.Key> keys = java.util.Collections.synchronizedList(new ArrayList<>());
                connect.client().scanAll(sp, ns, set, (k, r) -> keys.add(k));
                for (com.aerospike.client.Key k : keys) {
                    connect.client().delete(null, k);
                }
            }
        } catch (com.aerospike.client.AerospikeException e) {
            throw new IOException("table " + key + " was not removed from " + connect.describe() + ": " + e.getMessage(), e);
        }
        logs.remove(key);
    }

    /**
     * Removes every table of the namespace's lake: the set of each table, then the log, the checkpoints and the registry are truncated. A
     * truncate is durable, so nothing returns after a cold restart. The namespace must hold this lake only (the shared sets are the lake's).
     */
    public void dropLake() throws IOException {
        for (String t : tables()) {
            String[] dt = t.split("/", 2);
            connect.client().truncate(null, connect.namespace(), AsNames.set(new TableRef("aerospike://" + connect.namespace(), dt[0], dt[1])), null);
        }
        try {
            for (String set : new String[] {AsNames.LOG, AsNames.SEGMENTS, AsNames.CHECKPOINTS}) {
                connect.client().truncate(null, connect.namespace(), set, null);
            }
        } catch (com.aerospike.client.AerospikeException e) {
            throw new IOException("the lake of " + connect.describe() + " was not removed: " + e.getMessage(), e);
        }
        logs.clear();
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
            throw new IOException("no Aerospike table " + connect.namespace() + "." + AsNames.set(table) + " (its log has no entry)");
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
        AsLakeReader reader = new AsLakeReader(this, readerConnect(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        com.ash.drishtiplatform.lake.read.TableSnapshot snap = reader.table(table.table()).snapshot(request.asOf())
                .orElseThrow(() -> new IOException("no Aerospike table " + table.location()));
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
        List<com.ash.drishtiplatform.lake.spi.Row> rows = new ArrayList<>();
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
                    rows.add(new com.ash.drishtiplatform.lake.spi.Row(out, v.clone()));
                });
            }
        }
        return RowScan.of(out, rows, new com.ash.drishtiplatform.lake.spi.ScanStats(count[0], count[1], count[2], rows.size()));
    }

    @Override
    public com.ash.drishtiplatform.lake.read.LakeReader open(LakeRuntime runtime, com.ash.drishtiplatform.lake.read.LakeAddress address) {
        return new AsLakeReader(this, readerConnect(), runtime, address);
    }

    @Override
    public TableWriter writer(WriteSpec spec) throws IOException {
        return new AerospikeWriter(this, connect, spec);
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

    private AsSnapshot latest(LakeRuntime runtime, TableRef table) throws IOException {
        AsLakeReader reader = new AsLakeReader(this, readerConnect(), runtime, com.ash.drishtiplatform.lake.read.LakeAddress.of(table.root(), table.domain()));
        return (AsSnapshot) reader.table(table.table()).snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST)
                .orElseThrow(() -> new IOException("no Aerospike table " + table.location()));
    }

    /**
     * The row retention applied to the table: a line ({@code date}, {@code rows}, {@code dropped}) per business date that holds a row the
     * retention drops, and, unless {@code dryRun}, that date written again without those rows in one commit. The ages are of every row the
     * live segments hold; {@code maxRows} cuts at the table-wide count, as in the other stores. The rows are dropped by writing the date
     * again, never by an expiry of the records: retention is the one way a row leaves the table.
     */
    public List<Map<String, Object>> retention(LakeRuntime runtime, TableRef table, com.ash.drishtiplatform.lake.common.RowRetention r, java.time.Instant now,
            boolean dryRun) throws IOException {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!r.active()) {
            return out;
        }
        AsSnapshot snap = latest(runtime, table);
        List<java.time.Instant> ages = new ArrayList<>();
        if (r.maxRows() != null) {
            for (LocalDate d : snap.dates()) {
                snap.ages(d, r, com.ash.drishtiplatform.lake.common.RowRetention.dayStart(d.toString()), (seg, row, age) -> ages.add(age));
            }
        }
        com.ash.drishtiplatform.lake.common.RowRetention.Judge judge = r.judge(ages, now);
        ages.clear();
        for (LocalDate d : snap.dates()) {
            long[] count = new long[2];
            snap.ages(d, r, com.ash.drishtiplatform.lake.common.RowRetention.dayStart(d.toString()), (seg, row, age) -> {
                count[0]++;
                if (!judge.keeps(age)) {
                    count[1]++;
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
                Map<String, Set<Long>> dropped = new java.util.HashMap<>();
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
        AsSnapshot read = latest(runtime, table);
        for (LocalDate d : snap.dates()) {
            if (!wanted.test(d)) {
                continue;
            }
            Map<List<Object>, Integer> groups = new java.util.HashMap<>();
            for (Segment s : snap.segments(d)) {
                groups.merge(List.of(String.valueOf(s.partition()), String.valueOf(s.slice())), 1, Integer::sum);
            }
            Map<String, Set<Long>> older = read.olderCopies(d);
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

    /** Every row the table's live segments hold (each copy of an id, not only the newest), all columns, as of the latest version: what the table holds, for a dump or a check. */
    public RowScan copies(LakeRuntime runtime, TableRef table) throws IOException {
        AsSnapshot snap = latest(runtime, table);
        Columns all = snap.columns();
        List<com.ash.drishtiplatform.lake.spi.Row> rows = new ArrayList<>();
        for (LocalDate date : snap.dates()) {
            int files = snap.day(date).map(d -> d.files().size()).orElse(0);
            for (int f = 0; f < files; f++) {
                snap.copies(date, f, all.names(), v -> rows.add(new com.ash.drishtiplatform.lake.spi.Row(all, v.clone())));
            }
        }
        return RowScan.of(all, rows);
    }

    // ---- maintenance (the shared rewrite and sweep over this store's segments)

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

    /** Compacts or sorts one date: the segments written again as fewer, larger ones in one commit ({@link Rewrite}). */
    public Rewrite.Result rewrite(TableRef table, LocalDate date, Rewrite.Plan plan) throws IOException {
        return Rewrite.run(log(table), segmentStore(table), date, plan);
    }

    /** Deletes the rows of segments no kept version lists and of abandoned loads ({@link Sweep}); the retention is at least {@link #MIN_RETENTION}. */
    public Sweep.Result sweep(TableRef table, Duration retention, boolean dryRun) throws IOException {
        Duration keep = retention.compareTo(minRetention) < 0 ? minRetention : retention;
        return Sweep.run(log(table), segmentStore(table), keep, dryRun);
    }

    /** Writes a checkpoint of the table's log ({@link SegmentLog#checkpoint}); -1 when the log's head is one already (or the table has no log). */
    public long checkpoint(TableRef table) throws IOException {
        return log(table).checkpoint();
    }

    /** The live segments of every date, newest version (what a reader of the table reads). */
    public List<Segment> liveSegments(TableRef table) throws IOException {
        return log(table).latest().all();
    }
}
