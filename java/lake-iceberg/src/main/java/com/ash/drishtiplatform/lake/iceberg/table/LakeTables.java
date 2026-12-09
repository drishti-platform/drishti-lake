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

import com.ash.drishtiplatform.tools.net.ProxySettings;
import com.ash.drishtiplatform.tools.net.TlsMaterial;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalog;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalogs;
import com.ash.drishtiplatform.lake.iceberg.catalog.RestCatalog;
import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/**
 * A data domain's tables, one per kind: what the connector reads through.
 */
interface LakeTables extends Closeable {

    /** The kind's table (it may not exist yet: its reads then find no snapshot). */
    KindTable table(String kind, ExecutorService pool);

    /** The kinds that have a table, sorted. */
    List<String> kinds() throws IOException;

    /** Whether the domain's folder or namespace can be reached (for health). */
    boolean reachable();

    /** For messages: where this is. */
    String describe();

    TlsMaterial tls();

    ProxySettings proxy();

    @Override
    void close() throws IOException;

    /** The catalog the domain's tables are in (foreign tables are found there too). */
    Catalog catalog();

    static LakeTables open(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> settings) {
        LakeTables lake = new Native(Catalogs.open(runtime, settings), settings);
        Map<String, String> names = Named.of(settings);
        return names.isEmpty() ? lake : new Named(lake, names);
    }

    /**
     * Tables named in the connector's settings rather than after their kinds, as the Delta connector's: {@code table: {trade: trade_calypso}}
     * (flattened {@code table.trade}) reads kind {@code trade} from the table {@code trade_calypso} of the domain, so one source system's
     * trades can be stored in Iceberg beside the others' in Delta ({@code build_demo_lakes.py --store calypso=iceberg}). Only the named kinds
     * are this lake's tables; a kind without a name keeps its own table.
     */
    record Named(LakeTables lake, Map<String, String> names) implements LakeTables {

        /** The {@code table.<kind>} settings: kind to table name. */
        static Map<String, String> of(Map<String, String> settings) {
            Map<String, String> out = new java.util.LinkedHashMap<>();
            settings.forEach((k, v) -> {
                if (k.startsWith("table.") && v != null && !v.isBlank()) {
                    String table = v.trim();
                    if (table.contains("/") || table.contains("\\") || table.contains("..")) {
                        throw new IllegalArgumentException(k + ": a table is a name under the domain, not a path: " + table);
                    }
                    out.put(k.substring("table.".length()), table);
                }
            });
            return out;
        }

        @Override
        public Catalog catalog() {
            return lake.catalog();
        }

        /** The table a kind is read from. */
        String tableOf(String kind) {
            return names.getOrDefault(kind, kind);
        }

        @Override
        public KindTable table(String kind, ExecutorService pool) {
            return lake.table(tableOf(kind), pool);
        }

        @Override
        public List<String> kinds() throws IOException {
            List<String> tables = lake.kinds();
            return names.entrySet().stream().filter(e -> tables.contains(e.getValue())).map(Map.Entry::getKey).sorted().toList();
        }

        @Override
        public boolean reachable() {
            return lake.reachable();
        }

        @Override
        public String describe() {
            return lake.describe() + " " + names;
        }

        @Override
        public TlsMaterial tls() {
            return lake.tls();
        }

        @Override
        public ProxySettings proxy() {
            return lake.proxy();
        }

        @Override
        public void close() throws IOException {
            lake.close();
        }
    }

    /** drishti-iceberg. */
    final class Native implements LakeTables {
        private final Catalog catalog;
        private final TlsMaterial tls;
        private final ProxySettings proxy;

        Native(Catalog catalog, Map<String, String> settings) {
            this.catalog = catalog;
            String endpoint = settings.getOrDefault("s3.endpoint", "");
            TlsMaterial t = null;
            try {
                t = com.ash.drishtiplatform.lake.io.S3Settings.from(settings).tls();
            } catch (RuntimeException e) {
                // reported when the store is first used
            }
            this.tls = t;
            RestCatalog rest = catalog instanceof RestCatalog r ? r : com.ash.drishtiplatform.lake.iceberg.catalog.S3Tables.restOf(catalog);
            this.proxy = rest != null && rest.proxy().active() ? rest.proxy()
                    : ProxySettings.resolve(settings, endpoint.isBlank() ? "https://s3.amazonaws.com" : endpoint);
        }

        @Override
        public Catalog catalog() {
            return catalog;
        }

        @Override
        public KindTable table(String kind, ExecutorService pool) {
            return new NativeKindTable(kind, catalog, pool);
        }

        @Override
        public List<String> kinds() throws IOException {
            return catalog.tables();
        }

        @Override
        public boolean reachable() {
            return catalog.reachable();
        }

        @Override
        public String describe() {
            return catalog.describe();
        }

        @Override
        public TlsMaterial tls() {
            return tls;
        }

        @Override
        public ProxySettings proxy() {
            return proxy.active() ? proxy : ProxySettings.none();
        }

        @Override
        public void close() {
            catalog.close();
        }
    }
}
