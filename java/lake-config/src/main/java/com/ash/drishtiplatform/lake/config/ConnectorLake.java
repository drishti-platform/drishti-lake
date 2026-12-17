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
package com.ash.drishtiplatform.lake.config;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * A Delta or Iceberg connector's view of its lake (docs/architecture/DATA_ARCHITECTURE.md section 4): a connector names {@code lake: <name>}
 * and its kinds; this turns the lake file's root, storage, catalog, table paths, promoted columns and vectors into the settings the
 * plugin reads ({@code root}, {@code domain}, {@code table.<kind>}, {@code layout.<kind>.columns}, {@code layout.<kind>.vectors},
 * {@code s3.<key>}), so the plugins keep one way of reading and the lake file is the only place those values are written. It runs at
 * the one point every connector's settings pass on their way to a plugin (the source registry), whichever file or template they came
 * from.
 *
 * <p>A connector has two forms, both permanent (product owner, 2026-11-07): {@code lake: <name>}, its tables where the lake file says (the
 * lake's {@code root:} a local folder, {@code s3://bucket/prefix} or {@code mem://<store>}); or an explicit {@code root:} (a path or URI:
 * a folder, {@code s3://...}) with {@code domain}, {@code table.<kind>} and {@code layout.<kind>.*}, for tables no lake file describes (a
 * vendor's Delta table on S3). When a connector names a lake and also gives one of those keys, its own explicit value wins over the lake
 * file's ({@link #overridden}: the connector page says so).
 */
public final class ConnectorLake {

    /** The connector setting that names the lake. */
    public static final String LAKE = "lake";
    /** The connector setting that names its tables when a kind has several in the lake ({@code trading.trade_endur}). */
    public static final String TABLES = "lake-tables";
    /** The setting the plugin is handed with the lake's name, so what it says when it cannot reach its tables names the lake. */
    public static final String LAKE_NAME = "lake-name";
    /** The plugins whose settings a lake supplies. */
    public static final Set<String> PLUGINS = Set.of("delta", "iceberg", "postgres", "aerospike", "lake");

    private ConnectorLake() {
    }

    /** Whether a setting key is the lake's to say (a connector that names a lake may not carry it). */
    public static boolean lakeKey(String k) {
        return k.equals("root") || k.equals("domain") || k.startsWith("table.") || k.startsWith("layout.") && !k.endsWith(".type-ahead")
                || k.equals("uri") || k.equals("warehouse") || k.equals("url") || k.equals("user") || k.equals("schema") || k.equals("password")
                || k.equals("password-env") || k.equals("hosts") || k.equals("namespace") || k.equals("tls-name") || k.equals("auth-mode") || k.equals("max-row-bytes") || k.equals("read-timeout-ms") || k.equals("write-timeout-ms") || k.equals("batch-timeout-ms") || k.equals("accept-ap-risk")
                || k.startsWith("pool.") || k.startsWith("s3.") && !k.startsWith("s3.cache");
    }

    /**
     * The store a connector reads: the common format of its tables (a table may say a format other than its lake's). Tables of two stores in
     * one connector are refused in words: one connector per store.
     */
    static String storeOf(String connector, Lake lake, List<LakeTable> tables) {
        java.util.Map<String, List<String>> byFormat = new java.util.TreeMap<>();
        for (LakeTable t : tables) {
            byFormat.computeIfAbsent(t.format(), f -> new ArrayList<>()).add(t.kind());
        }
        if (byFormat.size() > 1) {
            throw new IllegalArgumentException("connector " + connector + " reads tables of two stores (" + byFormat.entrySet().stream()
                    .map(e -> e.getKey() + ": " + String.join(", ", e.getValue())).collect(java.util.stream.Collectors.joining("; "))
                    + "): one connector per store");
        }
        return byFormat.isEmpty() ? lake.format() : byFormat.keySet().iterator().next();
    }

    /** The keys a connector that names a lake gives itself, over the lake file's (empty: none); the explicit value wins. */
    public static List<String> overridden(Map<String, String> settings) {
        if (settings == null || settings.get(LAKE) == null || settings.get(LAKE).isBlank()) {
            return List.of();
        }
        return settings.keySet().stream().filter(ConnectorLake::lakeKey).sorted().toList();
    }

    /**
     * The settings the plugin is given: unchanged for a connector of another plugin; for a Delta, Iceberg or lake connector that names a lake,
     * its own reading settings plus what the lake file says of its kinds.
     *
     * @param connector the connector's name (for the messages)
     * @param plugin    its plugin
     * @param kinds     the kinds it serves (empty: every table the lake describes)
     * @param settings  its settings, environment references resolved
     * @param lakes     the lakes the server knows (read only for a connector that names one)
     * @param warn      where the one migration warning goes
     */
    public static Map<String, String> expand(String connector, String plugin, Collection<String> kinds, Map<String, String> settings,
            java.util.function.Supplier<Lakes> lakes, Consumer<String> warn) {
        if (!PLUGINS.contains(plugin)) {
            return settings;
        }
        String name = settings.get(LAKE);
        if (name == null || name.isBlank()) {
            if (plugin.equals("lake")) {
                throw new IllegalArgumentException("connector " + connector + " (plugin lake) names no lake: set lake: <name>");
            }
            return settings;                                   // the explicit form: root (a path or URI), domain, table.<kind>, layout
        }
        List<String> own = overridden(settings);
        if (!own.isEmpty()) {
            warn.accept("connector " + connector + " names lake " + name + " and gives " + own + " itself: its own values win over the lake "
                    + "file's (config/lakes/" + name + ".yaml)");
        }
        Lake lake = lakes.get().get(name.strip());
        if (!plugin.equals("lake") && !lake.format().equals(plugin) && lake.tables().values().stream().noneMatch(t -> t.format().equals(plugin))) {
            throw new IllegalArgumentException("connector " + connector + " (plugin " + plugin + ") names lake " + name + ", a " + lake.format()
                    + " lake: use the " + lake.format() + " plugin");
        }
        List<LakeTable> tables = new ArrayList<>();
        String named = settings.getOrDefault(TABLES, "");
        if (!named.isBlank()) {                               // lake-tables: the entries by name, where a kind has several tables
            for (String n : named.split(",")) {
                if (!n.isBlank()) {
                    tables.add(lake.entry(n.trim()).orElseThrow(() -> new IllegalArgumentException("connector " + connector + ": lake " + name
                            + " has no table " + n.trim() + " (" + lake.tables().keySet() + ")")));
                }
            }
        } else if (kinds == null || kinds.isEmpty()) {
            tables.addAll(lake.tables().values());
        } else {
            for (String k : kinds) {
                tables.add(lake.require(null, k));
            }
        }
        Set<String> parents = new LinkedHashSet<>();
        tables.forEach(t -> parents.add(split(lake, t)[0] + "|" + split(lake, t)[1]));
        if (parents.size() > 1) {
            throw new IllegalArgumentException("connector " + connector + ": its kinds sit in more than one folder of lake " + name + " ("
                    + parents + "); a connector reads one domain: split it into one connector per domain");
        }
        Map<String, String> out = new LinkedHashMap<>(settings);
        out.remove(LAKE);
        out.remove(TABLES);
        out.put(LAKE_NAME, lake.name());
        if (plugin.equals("lake")) {
            out.put("format", storeOf(connector, lake, tables));   // plugin lake: the store is the one the connector's tables are in
        }
        // the plugins read <root>/<domain>/<folder>: a table's location split into those three (its own uri, or the lake's root and path)
        if (!tables.isEmpty()) {
            String[] at = split(lake, tables.get(0));
            if (!at[0].isEmpty()) {                            // a catalog lake (rest, glue, s3tables) has no root: the catalog says
                out.put("root", at[0]);
            }
            if (!at[1].isEmpty()) {
                out.put("domain", at[1]);
            }
        } else if (!lake.root().isEmpty()) {
            out.put("root", lake.root());
        }
        // storage keys are the object store's: s3.<key> for an S3 root or a catalog's warehouse; another scheme's keys as written
        boolean s3 = lake.root().isEmpty() || lake.root().startsWith("s3://") || lake.root().startsWith("s3a://");
        lake.storage().forEach((k, v) -> {
            if (v != null && !v.isBlank()) {                   // a reference that resolved to nothing (a publisher's unset s3.region) is no setting
                out.put(s3 && !k.startsWith("s3.") && !k.startsWith("tls.") && !k.startsWith("proxy.") ? "s3." + k : k, v);
            }
        });
        lake.database().forEach(out::put);                    // a postgres lake's database: url, schema, user, password-env, tls.*, pool.*
        lake.catalog().forEach((k, v) -> {
            if (!k.equals("type")) {
                out.put(k, v);
            } else if (!v.equals("none")) {
                out.put("catalog", v);
            }
        });
        for (LakeTable t : tables) {
            String folder = split(lake, t)[2];
            if (!folder.equals(t.kind())) {
                out.put("table." + t.kind(), folder);
            }
            if (!t.promote().isEmpty()) {
                out.put("layout." + t.kind() + ".columns", String.join(",", t.promote()));
            }
            if (!t.vectors().isEmpty()) {
                out.put("layout." + t.kind() + ".vectors", String.join(",", t.vectors()));
            }
        }
        own.forEach(k -> out.put(k, settings.get(k)));         // the connector's explicit path, domain, tables or layout win
        return out;
    }

    /**
     * A table's location as the plugins read it, {root, domain, folder}: the table's own {@code uri} cut at its last two segments, else the
     * lake's root and the table's path (root + the path's parent up to its last segment, that segment as the domain, the folder).
     */
    static String[] split(Lake lake, LakeTable t) {
        if (t.uri() != null) {
            String u = trim(t.uri());
            int c = lastSeparator(u, u.length() - 1);
            int d = c <= 0 ? -1 : lastSeparator(u, c - 1);
            String head = d < 0 ? "" : u.substring(0, d);
            if (c < 0 || d < 0 || u.endsWith("://") || head.endsWith(":/") || head.endsWith("//") || head.matches("[A-Za-z]:[\\\\/]?")) {
                throw new IllegalArgumentException("table " + t.name() + ": uri " + t.uri() + " needs a folder and a parent folder (s3://bucket/area/table, D:\\data\\area\\table)");
            }
            return new String[] {u.substring(0, d), u.substring(d + 1, c), u.substring(c + 1)};
        }
        String parent = t.parent();
        int cut = parent.lastIndexOf('/');
        String root = lake.root().isEmpty() ? "" : cut < 0 ? lake.root() : trim(lake.root()) + "/" + parent.substring(0, cut);
        return new String[] {root, parent.isEmpty() ? "" : parent.substring(cut + 1), t.folder()};
    }

    /** The last path separator at or before {@code from}: {@code /} or, in a Windows path, {@code \}; -1 when there is none. */
    private static int lastSeparator(String s, int from) {
        return Math.max(s.lastIndexOf('/', from), s.lastIndexOf('\\', from));
    }

    private static String trim(String root) {
        return root.endsWith("/") || root.endsWith("\\") ? root.substring(0, root.length() - 1) : root;
    }
}
