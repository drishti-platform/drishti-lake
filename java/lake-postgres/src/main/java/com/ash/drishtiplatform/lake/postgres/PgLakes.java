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
 * The {@code postgres} table store as the loader and the tools use it: a store for every database a table's root names. A table's root is
 * {@code postgresql://host:port/database/schema} (a lake's {@code root}, derived from its {@code database:} block), so the store of a table is
 * the one of its root's database; a root is bound to its database settings by {@link #bind} (a lake file's {@code database:} block, a
 * load file's {@code target.database}) or, for a root nothing bound, taken from the root and the runtime's settings: {@code postgres.user},
 * {@code postgres.password-env} (the NAME of an environment variable), {@code postgres.tls.*} and {@code postgres.pool.*}. Each database has
 * one {@link PostgresStore}, so its pools are made once.
 */
public final class PgLakes implements TableStore {

    private static final PgLakes INSTANCE = new PgLakes();
    private static final Map<String, Map<String, String>> BOUND = new ConcurrentHashMap<>();
    /** The most databases (roots) kept connected at once; the one least recently used is closed when another is opened. */
    private static final int MAX_STORES = 8;
    private static final Map<String, PostgresStore> STORES = new LinkedHashMap<>(16, 0.75f, true);   // least recently used first; guarded by synchronized (STORES)

    private PgLakes() {
    }

    /** The one routing store. */
    public static PgLakes create() {
        return INSTANCE;
    }

    /** Binds {@code root} to the {@code database:} settings {@code database} (the keys of the lake file's block). A second, different binding replaces the first. */
    public static void bind(String root, Map<String, String> database) {
        Map<String, String> filled = new LinkedHashMap<>(database);
        if (isRoot(root)) {                                   // a block with only the login and tls keys (a load file's target.database) takes its url and schema from the root
            Map<String, String> fromRoot = parts(norm(root));
            filled.putIfAbsent("url", fromRoot.get("url"));
            filled.putIfAbsent("schema", fromRoot.get("schema"));
        }
        Map<String, String> copy = Map.copyOf(filled);
        Map<String, String> old = BOUND.put(norm(root), copy);
        if (old != null && !old.equals(copy)) {
            synchronized (STORES) {
                PostgresStore gone = STORES.remove(norm(root));
                if (gone != null) {
                    gone.close();
                }
            }
        }
    }

    /** The database keys of a connector's settings ({@code url}, {@code schema}, {@code user}, {@code password}, {@code password-env}, {@code tls.*}, {@code pool.*}); empty without a url. */
    static Map<String, String> databaseOf(Map<String, String> settings) {
        Map<String, String> out = new LinkedHashMap<>();
        if (settings.get("url") == null || settings.get("url").isBlank()) {
            return out;
        }
        settings.forEach((k, v) -> {
            if (v != null && (k.equals("url") || k.equals("schema") || k.equals("user") || k.equals("password") || k.equals("password-env") || k.startsWith("tls.")
                    || k.startsWith("pool."))) {
                out.put(k, v);
            }
        });
        return out;
    }

    /** Whether {@code root} names a database lake ({@code postgresql://host:port/database/schema}). */
    public static boolean isRoot(String root) {
        return root != null && root.startsWith("postgresql://");
    }

    private static String norm(String root) {
        return root.replaceAll("/+$", "");
    }

    /** The settings of the database {@code root} names. */
    static Map<String, String> settingsOf(LakeRuntime runtime, String root) {
        Map<String, String> bound = BOUND.get(norm(root));
        if (bound != null) {
            return bound;
        }
        Map<String, String> out = parts(norm(root));
        String user = runtime.setting("postgres.user");
        if (user != null && !user.isBlank()) {
            out.put("user", user.strip());
        }
        for (String k : new String[] {"password-env", "tls.enabled", "tls.ca", "tls.cert", "tls.key", "pool.size", "pool.timeout-seconds"}) {
            String v = runtime.setting("postgres." + k);
            if (v != null && !v.isBlank()) {
                out.put(k, v.strip());
            }
        }
        return out;
    }

    /** The url and schema a root {@code postgresql://host:port/database/schema} names. */
    private static Map<String, String> parts(String r) {
        String prefix = "postgresql://";
        if (!r.startsWith(prefix)) {
            throw new IllegalArgumentException("a postgres table's root is postgresql://host:port/database/schema, not " + r);
        }
        int slash = r.lastIndexOf('/');
        int db = r.indexOf('/', prefix.length());
        if (db < 0 || slash <= db) {
            throw new IllegalArgumentException("a postgres table's root is postgresql://host:port/database/schema, not " + r);
        }
        Map<String, String> out = new LinkedHashMap<>();
        out.put("url", "jdbc:postgresql://" + r.substring(prefix.length(), slash));
        out.put("schema", r.substring(slash + 1));
        return out;
    }

    /** The store of the database {@code root} names. */
    PostgresStore store(LakeRuntime runtime, String root) {
        synchronized (STORES) {
            PostgresStore found = STORES.computeIfAbsent(norm(root), r -> PostgresStore.create(PgConnect.of(PgConnect.settings(settingsOf(runtime, r), runtime.settings()),
                    runtime.settings())));
            while (STORES.size() > MAX_STORES) {              // the least recently used goes (never the one just used: it is the newest)
                java.util.Iterator<PostgresStore> eldest = STORES.values().iterator();
                eldest.next().close();
                eldest.remove();
            }
            return found;
        }
    }

    private PostgresStore store(LakeRuntime runtime, TableRef t) {
        return store(runtime, t.root());
    }

    @Override
    public String format() {
        return PostgresStore.FORMAT;
    }

    @Override
    public com.ash.drishtiplatform.lake.spi.StoreOptions options() {
        return new com.ash.drishtiplatform.lake.spi.StoreOptions("database", java.util.Set.of(), false, true);
    }

    @Override
    public Capabilities capabilities() {
        return PostgresStore.CAPABILITIES;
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
        if (!database.isEmpty()) {                                 // a connector's settings carry the lake file's database: block (url, schema, user, ...)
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

    /** The row retention applied to {@code table} ({@link PostgresStore#retention}). */
    public List<Map<String, Object>> retention(LakeRuntime runtime, TableRef table, com.ash.drishtiplatform.lake.common.RowRetention r, java.time.Instant now,
            boolean dryRun) throws IOException {
        return store(runtime, table).retention(runtime, table, r, now, dryRun);
    }

    /** {@link PostgresStore#relayout}. */
    public List<String> relayout(LakeRuntime runtime, TableRef table, java.util.function.Predicate<LocalDate> wanted, boolean force, boolean dryRun) throws IOException {
        return store(runtime, table).relayout(runtime, table, wanted, force, dryRun);
    }

    /** {@link PostgresStore#compact}. */
    public List<String> compact(LakeRuntime runtime, TableRef table, long targetBytes, boolean dryRun) throws IOException {
        return store(runtime, table).compact(table, targetBytes, dryRun);
    }

    /** {@link PostgresStore#checkpoint}. */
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

    /** Every table (as {@code <domain>/<table>}) of the database schema {@code root} names. */
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        return store(runtime, root).tables();
    }

    /** Every row the table's live segments hold, each copy of an id ({@link PostgresStore#copies}). */
    public RowScan copies(LakeRuntime runtime, TableRef table) throws IOException {
        return store(runtime, table).copies(runtime, table);
    }

    /** The store of {@code table}'s database, for the operations the SPI does not have (rewrite, sweep). */
    public PostgresStore of(LakeRuntime runtime, TableRef table) {
        return store(runtime, table);
    }
}
