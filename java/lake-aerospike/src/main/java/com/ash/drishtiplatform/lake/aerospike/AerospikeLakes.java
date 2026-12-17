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
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.read.LakeReader;
import com.ash.drishtiplatform.lake.spi.Capabilities;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The {@code aerospike} table store as the loader and the tools use it: a store for every cluster a table's root names. A table's root is
 * {@code aerospike://host:port/namespace} (a lake's {@code root}, derived from its {@code database:} block), so the store of a table is the one
 * of its root's cluster and namespace; a root is bound to its connection settings by {@link #bind} (a lake file's {@code database:} block, a
 * load file's {@code target.database}) or, for a root nothing bound, taken from the root and the runtime's settings: {@code aerospike.user},
 * {@code aerospike.password-env} (the NAME of an environment variable), {@code aerospike.tls-name}, {@code aerospike.auth-mode},
 * {@code aerospike.accept-ap-risk} and {@code aerospike.tls.*}. Each cluster has one {@link AerospikeStore}, so its clients (and their tend
 * threads) are made once and closed with it.
 */
public final class AerospikeLakes implements TableStore {

    private static final AerospikeLakes INSTANCE = new AerospikeLakes();
    private static final Map<String, Map<String, String>> BOUND = new ConcurrentHashMap<>();
    /** The most clusters (roots) kept connected at once; the one least recently used is closed when another is opened. */
    private static final int MAX_STORES = 8;
    private static final Map<String, AerospikeStore> STORES = new LinkedHashMap<>(16, 0.75f, true);   // least recently used first; guarded by synchronized (STORES)
    private static final Set<String> KEYS = Set.of("hosts", "namespace", "user", "password", "password-env", "tls-name", "auth-mode", "max-row-bytes",
            "read-timeout-ms", "write-timeout-ms", "batch-timeout-ms", "accept-ap-risk");
    private static final String PREFIX = "aerospike://";

    private AerospikeLakes() {
    }

    /** The one routing store. */
    public static AerospikeLakes create() {
        return INSTANCE;
    }

    /** Whether {@code root} names an Aerospike lake ({@code aerospike://host:port/namespace}). */
    public static boolean isRoot(String root) {
        return root != null && root.startsWith(PREFIX);
    }

    /** Binds {@code root} to the {@code database:} settings {@code database}. A second, different binding replaces the first (and closes the store of the first). */
    public static void bind(String root, Map<String, String> database) {
        Map<String, String> filled = new LinkedHashMap<>(database);
        if (isRoot(root)) {                                   // a block with only the login and tls keys (a load file's target.database) takes its hosts and namespace from the root
            Map<String, String> fromRoot = parts(norm(root));
            filled.putIfAbsent("hosts", fromRoot.get("hosts"));
            filled.putIfAbsent("namespace", fromRoot.get("namespace"));
        }
        Map<String, String> copy = Map.copyOf(filled);
        Map<String, String> old = BOUND.put(norm(root), copy);
        if (old != null && !old.equals(copy)) {
            synchronized (STORES) {
                AerospikeStore gone = STORES.remove(norm(root));
                if (gone != null) {
                    gone.close();
                }
            }
        }
    }

    /** Closes every store this process opened (a tool's end; tests). */
    public static void closeAll() {
        synchronized (STORES) {
            STORES.values().forEach(AerospikeStore::close);
            STORES.clear();
        }
        BOUND.clear();
    }

    /** The connection keys of a connector's settings ({@code hosts}, {@code namespace}, {@code user}, ..., {@code tls.*}); empty without hosts. */
    static Map<String, String> databaseOf(Map<String, String> settings) {
        Map<String, String> out = new LinkedHashMap<>();
        if (settings.get("hosts") == null || settings.get("hosts").isBlank()) {
            return out;
        }
        settings.forEach((k, v) -> {
            if (v != null && (KEYS.contains(k) || k.startsWith("tls."))) {
                out.put(k, v);
            }
        });
        return out;
    }

    private static String norm(String root) {
        return root.replaceAll("/+$", "");
    }

    /** The seed host and namespace a root {@code aerospike://host:port/namespace} names. */
    private static Map<String, String> parts(String r) {
        int slash = r.lastIndexOf('/');
        if (!r.startsWith(PREFIX) || slash <= PREFIX.length() || slash == r.length() - 1) {
            throw new IllegalArgumentException("an aerospike table's root is aerospike://host:port/namespace, not " + r);
        }
        Map<String, String> out = new LinkedHashMap<>();
        out.put("hosts", r.substring(PREFIX.length(), slash));
        out.put("namespace", r.substring(slash + 1));
        return out;
    }

    /** The settings of the cluster {@code root} names. */
    static Map<String, String> settingsOf(LakeRuntime runtime, String root) {
        Map<String, String> bound = BOUND.get(norm(root));
        if (bound != null) {
            return bound;
        }
        Map<String, String> out = parts(norm(root));
        for (String k : new String[] {"user", "password-env", "tls-name", "auth-mode", "max-row-bytes", "read-timeout-ms", "write-timeout-ms", "batch-timeout-ms",
                "accept-ap-risk", "tls.enabled", "tls.ca", "tls.cert", "tls.key", "tls.cert-file", "tls.key-file", "tls.keystore", "tls.verify-hostname"}) {
            String v = runtime.setting("aerospike." + k);
            if (v != null && !v.isBlank()) {
                out.put(k, v.strip());
            }
        }
        return out;
    }

    /** The store of the cluster {@code root} names (one per cluster: made once, kept, closed by {@link #closeAll} or when it is the least recently used of many). */
    AerospikeStore store(LakeRuntime runtime, String root) {
        synchronized (STORES) {
            AerospikeStore found = STORES.computeIfAbsent(norm(root),
                    r -> AerospikeStore.create(AsConnect.of(AsConnect.settings(settingsOf(runtime, r), runtime.settings()), runtime.settings())));
            while (STORES.size() > MAX_STORES) {              // the least recently used goes (never the one just used: it is the newest)
                java.util.Iterator<AerospikeStore> eldest = STORES.values().iterator();
                eldest.next().close();
                eldest.remove();
            }
            return found;
        }
    }

    private AerospikeStore store(LakeRuntime runtime, TableRef t) {
        return store(runtime, t.root());
    }

    @Override
    public String format() {
        return AerospikeStore.FORMAT;
    }

    @Override
    public com.ash.drishtiplatform.lake.spi.StoreOptions options() {
        return new com.ash.drishtiplatform.lake.spi.StoreOptions("database", java.util.Set.of(), false, false);
    }

    @Override
    public Capabilities capabilities() {
        return AerospikeStore.CAPABILITIES;
    }

    @Override
    public boolean exists(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).exists(runtime, table);
    }

    @Override
    public Columns columns(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).columns(runtime, table);
    }

    @Override
    public SortedMap<LocalDate, Long> dates(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).dates(runtime, table);
    }

    @Override
    public List<TableVersion> versions(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).versions(runtime, table);
    }

    @Override
    public RowScan scan(LakeRuntime runtime, TableRef table, ScanRequest request) throws IOException {
        return store(runtime, table).scan(runtime, table, request);
    }

    @Override
    public LakeReader open(LakeRuntime runtime, LakeAddress address) throws IOException {
        Map<String, String> database = databaseOf(address.settings());
        if (!database.isEmpty()) {                                 // a connector's settings carry the lake file's database: block
            bind(address.root(), database);
        }
        return store(runtime, address.root()).open(runtime, address);
    }

    @Override
    public Map<String, String> properties(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).properties(runtime, table);
    }

    @Override
    public List<TableCommit> history(LakeRuntime runtime, TableRef table, int newest) throws IOException {
        return store(runtime, table).history(runtime, table, newest);
    }

    @Override
    public Optional<TableProtocol> protocol(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).protocol(runtime, table);
    }

    @Override
    public TableWriter writer(WriteSpec spec) throws IOException {
        Map<String, String> db = spec.formatOptions();
        if (!db.isEmpty()) {
            bind(spec.root(), db);
        }
        return store(spec.runtime(), spec.root()).writer(spec);
    }

    @Override
    public List<DateChange> deleteDates(LakeRuntime runtime, TableRef table, Set<LocalDate> dates, boolean dryRun) throws IOException {
        return store(runtime, table).deleteDates(runtime, table, dates, dryRun);
    }

    @Override
    public List<DateChange> undo(LakeRuntime runtime, TableRef table, String loadId, boolean dryRun) throws IOException {
        return store(runtime, table).undo(runtime, table, loadId, dryRun);
    }

    /** The row retention applied to {@code table} ({@link AerospikeStore#retention}). */
    public List<Map<String, Object>> retention(LakeRuntime runtime, TableRef table, com.ash.drishtiplatform.lake.common.RowRetention r, java.time.Instant now,
            boolean dryRun) throws IOException {
        return store(runtime, table).retention(runtime, table, r, now, dryRun);
    }

    /** {@link AerospikeStore#relayout}. */
    public List<String> relayout(LakeRuntime runtime, TableRef table, java.util.function.Predicate<LocalDate> wanted, boolean force, boolean dryRun) throws IOException {
        return store(runtime, table).relayout(runtime, table, wanted, force, dryRun);
    }

    /** {@link AerospikeStore#compact}. */
    public List<String> compact(LakeRuntime runtime, TableRef table, long targetBytes, boolean dryRun) throws IOException {
        return store(runtime, table).compact(table, targetBytes, dryRun);
    }

    /** {@link AerospikeStore#checkpoint}. */
    public long checkpoint(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).checkpoint(table);
    }

    /** The sweep with a retention of {@code hours} (at least the store's minimum): {@code hours}, the segments dropped and the orphans. */
    public Map<String, Object> vacuum(LakeRuntime runtime, TableRef table, long hours, boolean dryRun) throws IOException {
        if (hours < 0) {
            throw new IllegalArgumentException("--vacuum-hours must be 0 or more: " + hours);
        }
        var r = store(runtime, table).sweep(table, java.time.Duration.ofHours(hours), dryRun);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("hours", hours);
        out.put("segments", r.dropped().size());
        out.put("orphans", r.orphans().size());
        return out;
    }

    /** Every table (as {@code <domain>/<table>}) of the namespace {@code root} names. */
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        return store(runtime, root).tables();
    }

    /** Every row the table's live segments hold, each copy of an id ({@link AerospikeStore#copies}). */
    public RowScan copies(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).copies(runtime, table);
    }

    /** Removes the whole lake of the namespace {@code root} names ({@link AerospikeStore#dropLake}). */
    public void dropLake(LakeRuntime runtime, String root) throws IOException {
        store(runtime, root).dropLake();
    }
}
