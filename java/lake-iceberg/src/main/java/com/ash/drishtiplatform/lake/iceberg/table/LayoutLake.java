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
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalog;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalogs;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergLayout.Row;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The tables of a data domain as the loader (lake-load) and {@link IcebergMaintenance} write them ({@link IcebergLayout}).
 */
interface LayoutLake extends Closeable {

    /** One kind's table, for writing. */
    interface LayoutTable {
        String name();

        /** Writes one day's rows (sorted by id) into files; nothing is committed. The files are the engine's own type. */
        List<?> writeDay(LocalDate date, Iterator<Row> sorted, int fileRows);

        long rows(List<?> files);

        long bytes(List<?> files);

        /** Makes each day's files that day's data, in one commit. */
        void commitDays(Map<LocalDate, List<?>> days);

        /** Adds the files to the table in one append commit (nothing replaced: the official results' tables, 2.9.5). */
        void append(List<?> files, Map<String, String> summary);

        /** Sets table properties (one commit), keeping the others. */
        void properties(Map<String, String> props);

        /** The current snapshot's sequence number (0 when there is none). */
        long sequenceNumber();

        default int keepDays(int keep, LoadGuard guard) {
            return keepDays(keep, guard, null);
        }

        /** Keeps the newest {@code keep} business days, never dropping one on or after {@code floor} (null: no floor). */
        int keepDays(int keep, LoadGuard guard, LocalDate floor);

        void expireSnapshots(long hours);

        void rewriteManifests();

        int relayout(boolean force, Path spillDir, long budget);

        /** Adds promoted columns ({@code paths}), typed by the newest day's documents. */
        void addColumns(List<String> paths);

        int fileRows();

        void refresh();
    }

    /** The kind's table, created in the layout if it does not exist; promoted paths it lacks are added. */
    default LayoutTable open(String kind, Map<String, Boolean> promoted, long rowGroupBytes, int fileRows) {
        return open(kind, promoted, java.util.Set.of(), rowGroupBytes, fileRows);
    }

    /** {@link #open(String, Map, long, int)} with vector columns ({@code list<double>}: a P&amp;L vector), added when missing too. */
    default LayoutTable open(String kind, Map<String, Boolean> promoted, java.util.Set<String> vectors, long rowGroupBytes, int fileRows) {
        return open(kind, promoted, vectors, java.util.Set.of(), rowGroupBytes, fileRows);
    }

    /** With list attributes too ({@code list<string>}: promoted lists of simple values, DATA_LAKE_GUIDE.md section 2.4). */
    LayoutTable open(String kind, Map<String, Boolean> promoted, java.util.Set<String> vectors, java.util.Set<String> lists, long rowGroupBytes,
            int fileRows);

    /** The kind's table, or empty. */
    Optional<LayoutTable> load(String kind);

    List<String> kinds() throws IOException;

    @Override
    void close() throws IOException;

    static LayoutLake of(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> settings) {
        return new Native(Catalogs.open(runtime, settings));
    }

    /** drishti-iceberg. */
    record Native(Catalog catalog) implements LayoutLake {

        record Kind(Catalog catalog, String kind, com.ash.drishtiplatform.lake.iceberg.Table t) implements LayoutTable {
            @Override
            public String name() {
                return t.name();
            }

            @Override
            public List<?> writeDay(LocalDate date, Iterator<Row> sorted, int fileRows) {
                return NativeLayout.writeDay(t, date, sorted, fileRows);
            }

            @Override
            public long rows(List<?> files) {
                return files.stream().mapToLong(f -> ((com.ash.drishtiplatform.lake.iceberg.manifest.DataFile) f).recordCount()).sum();
            }

            @Override
            public long bytes(List<?> files) {
                return files.stream().mapToLong(f -> ((com.ash.drishtiplatform.lake.iceberg.manifest.DataFile) f).fileSizeInBytes()).sum();
            }

            @Override
            @SuppressWarnings("unchecked")
            public void commitDays(Map<LocalDate, List<?>> days) {
                NativeLayout.commitDays(t, (Map<LocalDate, List<com.ash.drishtiplatform.lake.iceberg.manifest.DataFile>>) (Map<?, ?>) days);
            }

            @Override
            public int keepDays(int keep, LoadGuard guard, LocalDate floor) {
                return NativeMaintenance.keepDays(t, keep, guard, floor);
            }

            @Override
            @SuppressWarnings("unchecked")
            public void append(List<?> files, Map<String, String> summary) {
                com.ash.drishtiplatform.lake.iceberg.write.Operations.append(t, (List<com.ash.drishtiplatform.lake.iceberg.manifest.DataFile>) files, summary);
            }

            @Override
            public void properties(Map<String, String> props) {
                com.ash.drishtiplatform.lake.iceberg.write.Operations.setProperties(t, props);
            }

            @Override
            public long sequenceNumber() {
                t.refresh();
                return t.currentSnapshot().map(com.ash.drishtiplatform.lake.iceberg.meta.Snapshot::sequenceNumber).orElse(0L);
            }

            @Override
            public void expireSnapshots(long hours) {
                NativeMaintenance.expireSnapshots(t, hours);
            }

            @Override
            public void rewriteManifests() {
                NativeMaintenance.rewriteManifests(t);
            }

            @Override
            public int relayout(boolean force, Path spillDir, long budget) {
                return NativeMaintenance.relayout(t, force, spillDir, budget);
            }

            @Override
            public void addColumns(List<String> paths) {
                Map<String, Boolean> cols = new java.util.LinkedHashMap<>();
                paths.forEach(p -> cols.put(p.trim(), false));
                NativeMaintenance.inferTypes(t, cols);
                NativeLayout.open(catalog, kind, cols, IcebergLayout.DEFAULT_ROW_GROUP_BYTES, NativeLayout.fileRows(t));
                t.refresh();
            }

            @Override
            public int fileRows() {
                return NativeLayout.fileRows(t);
            }

            @Override
            public void refresh() {
                t.refresh();
            }
        }

        @Override
        public LayoutTable open(String kind, Map<String, Boolean> promoted, java.util.Set<String> vectors, java.util.Set<String> lists,
                long rowGroupBytes, int fileRows) {
            return new Kind(catalog, kind, NativeLayout.open(catalog, kind, promoted, vectors, lists, rowGroupBytes, fileRows));
        }

        @Override
        public Optional<LayoutTable> load(String kind) {
            try {
                return catalog.load(kind).map(t -> new Kind(catalog, kind, t));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public List<String> kinds() throws IOException {
            return catalog.tables();
        }

        @Override
        public void close() {
            catalog.close();
        }
    }
}
