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

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalog;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalogs;
import com.ash.drishtiplatform.lake.iceberg.expr.Expr;
import com.ash.drishtiplatform.lake.iceberg.meta.Snapshot;
import com.ash.drishtiplatform.lake.iceberg.read.TaskReader;
import com.ash.drishtiplatform.lake.iceberg.scan.FileTask;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergMaintenance;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.Capabilities;
import com.ash.drishtiplatform.lake.spi.Column;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.DateChange;
import com.ash.drishtiplatform.lake.spi.RowScan;
import com.ash.drishtiplatform.lake.spi.ScanRequest;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableProtocol;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableStore;
import com.ash.drishtiplatform.lake.spi.TableVersion;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The Iceberg store: tables in the lake's layout ({@code <root>/<domain>/<table>}, partitioned by {@code business_date}), written by the
 * loader through {@link IcebergTarget} and read through the product's Iceberg reader. Its types stay inside: the columns and rows are the
 * product's.
 */
public final class IcebergStore implements TableStore {

    public static final String FORMAT = "iceberg";

    private IcebergStore() {
    }

    public static IcebergStore create() {
        return new IcebergStore();
    }

    @Override
    public com.ash.drishtiplatform.lake.read.LakeReader open(com.ash.drishtiplatform.lake.LakeRuntime runtime, com.ash.drishtiplatform.lake.read.LakeAddress address) {
        return com.ash.drishtiplatform.lake.iceberg.table.IcebergLakeReader.open(runtime, address);
    }

    @Override
    public String format() {
        return FORMAT;
    }

    @Override
    public com.ash.drishtiplatform.lake.spi.StoreOptions options() {
        return new com.ash.drishtiplatform.lake.spi.StoreOptions("iceberg", java.util.Set.of());
    }

    @Override
    public Capabilities capabilities() {
        return Capabilities.allBut(com.ash.drishtiplatform.lake.spi.Capability.PARTITION_BY_COLUMNS, "the table is partitioned by the date alone; a promoted column (promote:) serves where Delta partitions by a column");
    }

    private static Catalog catalog(LakeRuntime runtime, TableRef t) {
        Map<String, String> s = new HashMap<>();
        s.put("root", t.root());
        s.put("domain", t.domain());
        return Catalogs.open(runtime, s);
    }

    @Override
    public boolean exists(LakeRuntime runtime, TableRef table) throws IOException {
        try (Catalog c = catalog(runtime, table)) {
            return c.load(table.table()).isPresent();
        }
    }

    @Override
    public Map<String, String> properties(LakeRuntime runtime, TableRef table) throws IOException {
        try (Catalog c = catalog(runtime, table)) {
            return c.load(table.table()).map(t -> Map.copyOf(t.metadata().properties())).orElse(Map.of());
        }
    }

    @Override
    public Columns columns(LakeRuntime runtime, TableRef table) throws IOException {
        try (Catalog c = catalog(runtime, table)) {
            com.ash.drishtiplatform.lake.iceberg.Table t = c.load(table.table()).orElseThrow(() -> new IOException("no Iceberg table at " + table.location()));
            return com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns.columns(t.metadata().schema());
        }
    }

    @Override
    public SortedMap<LocalDate, Long> dates(LakeRuntime runtime, TableRef table) throws IOException {
        return StoreScans.dates(runtime, FORMAT, table);
    }

    /**
     * The snapshots of the table's history (the snapshot log of its main branch), oldest first: a snapshot's id and when it became current
     * ({@link com.ash.drishtiplatform.lake.iceberg.table.IcebergHistory}).
     */
    @Override
    public List<TableVersion> versions(LakeRuntime runtime, TableRef table) throws IOException {
        List<TableVersion> out = new ArrayList<>();
        commits(runtime, table).ifPresent(l -> l.forEach(c -> out.add(c.asVersion())));
        return out;
    }

    /** The newest snapshots of the main branch's log, newest first, with their operation, summary and engine, through iceberg-core. */
    @Override
    public List<TableCommit> history(LakeRuntime runtime, TableRef table, int newest) throws IOException {
        TableCommit.checkNewest(newest);
        return TableCommit.newest(commits(runtime, table).orElse(List.of()), newest);
    }

    private static Optional<List<TableCommit>> commits(LakeRuntime runtime, TableRef table) throws IOException {
        try (Catalog c = catalog(runtime, table)) {
            return c.load(table.table()).map(t -> com.ash.drishtiplatform.lake.iceberg.table.IcebergHistory.commits(t.metadata()));
        }
    }

    /** The table's format version (empty: no table). */
    @Override
    public Optional<TableProtocol> protocol(LakeRuntime runtime, TableRef table) throws IOException {
        try (Catalog c = catalog(runtime, table)) {
            return c.load(table.table()).map(t -> com.ash.drishtiplatform.lake.iceberg.table.IcebergHistory.protocol(t.metadata()));
        }
    }

    /** The snapshot {@code asOf} names: the current one, a snapshot by its id, or the one current at a time (null: the table has none yet). */
    private static Snapshot snapshot(com.ash.drishtiplatform.lake.iceberg.Table t, TableRef table, AsOf asOf) throws IOException {
        if (t.currentSnapshot().isEmpty()) {
            if (asOf.latest()) {
                return null;
            }
            throw new IOException(asOf.missing(table.location()));
        }
        Optional<Snapshot> s = asOf.latest() ? t.currentSnapshot() : asOf.version() != null ? t.metadata().snapshot(asOf.version())
                : t.metadata().snapshotAsOf(asOf.time().toEpochMilli());
        return s.orElseThrow(() -> new IOException(asOf.missing(table.location())));
    }

    @Override
    public RowScan scan(LakeRuntime runtime, TableRef table, ScanRequest request) throws IOException {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try (Catalog c = catalog(runtime, table)) {
            Optional<com.ash.drishtiplatform.lake.iceberg.Table> found = c.load(table.table());
            if (found.isEmpty()) {
                return RowScan.of(Columns.of(List.of()), List.of());
            }
            com.ash.drishtiplatform.lake.iceberg.Table t = found.get();
            Snapshot at = snapshot(t, table, request.asOf());
            Schema schema = at == null ? t.metadata().schema() : t.metadata().schemaFor(at);
            Columns cols = com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns.columns(schema);
            StoreScans rows = new StoreScans(cols, request);
            if (at == null) {
                return RowScan.of(rows.columns(), List.of());
            }
            List<Integer> ids = schema.columns().stream().map(NestedField::id).toList();
            NestedField dateField = schema.field("business_date");
            for (FileTask task : t.plan(at, Expr.TRUE, pool)) {
                var file = com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns.dataFile(schema, cols, task);
                if (!rows.keep(dateOf(task, dateField), file.partition(), file.bounds()::get)) {
                    continue;                                   // a file the dates or the where's pushdown rule out
                }
                try (TaskReader r = t.rows(task, schema, ids, Expr.TRUE, false)) {
                    while (r.hasNext()) {
                        Object[] v = r.next();
                        Object[] out = new Object[v.length];
                        for (int i = 0; i < v.length; i++) {
                            out[i] = cols.get(i).type() == ColumnType.DATE && v[i] instanceof Number n ? LocalDate.ofEpochDay(n.longValue()) : plain(v[i]);
                        }
                        rows.add(out);
                    }
                }
            }
            return rows.scan();
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(table.location() + ": " + e.getMessage(), e);
        } finally {
            pool.shutdownNow();
        }
    }

    /** The business date of a planned file, from its partition tuple (null: the spec has no identity field on the date). */
    private static LocalDate dateOf(FileTask task, NestedField date) {
        if (date == null) {
            return null;
        }
        var fields = task.spec().fields();
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).sourceId() == date.id() && fields.get(i).transform() instanceof com.ash.drishtiplatform.lake.iceberg.meta.Transform.Identity
                    && task.file().partition()[i] instanceof Number n) {
                return LocalDate.ofEpochDay(n.longValue());
            }
        }
        return null;
    }

    private static Object plain(Object v) {
        if (v instanceof List<?> l) {
            List<Object> out = new ArrayList<>(l.size());
            l.forEach(x -> out.add(plain(x)));
            return out;
        }
        if (v instanceof CharSequence cs) {
            return cs.toString();
        }
        if (v instanceof java.nio.ByteBuffer b) {
            byte[] out = new byte[b.remaining()];
            b.duplicate().get(out);
            return out;
        }
        return v;
    }

    @Override
    public TableWriter writer(WriteSpec spec) {
        try {
            return new IcebergTarget(spec);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    @Override
    public List<DateChange> deleteDates(LakeRuntime runtime, TableRef table, Set<LocalDate> dates, boolean dryRun) throws IOException {
        return StoreScans.delete(runtime, FORMAT, table, dates, dryRun);
    }

    @Override
    public List<DateChange> undo(LakeRuntime runtime, TableRef table, String loadId, boolean dryRun) throws IOException {
        if (!dryRun && com.ash.drishtiplatform.lake.spi.TableProperties.effective(properties(runtime, table)).appendOnly() && !undo(runtime, table, loadId, true).isEmpty()) {
            com.ash.drishtiplatform.lake.spi.TableProperties.refuseRewrite(properties(runtime, table), table.name(), "an undo");
        }
        List<Map<String, Object>> lines;
        try {
            lines = IcebergMaintenance.undoTable(runtime, table.root(), table.domain(), table.table(), loadId, dryRun,
                    com.ash.drishtiplatform.lake.common.TempFiles.of(runtime).subDir("iceberg-undo"));
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(table.location() + ": " + e.getMessage(), e);
        }
        List<DateChange> out = new ArrayList<>();
        for (Map<String, Object> l : lines) {
            out.add(new DateChange(LocalDate.parse(String.valueOf(l.get("date"))), ((Number) l.get("removed")).longValue(),
                    ((Number) l.get("restored")).longValue(), l.get("version") instanceof Number v ? v.longValue() : -1));
        }
        return out;
    }
}
