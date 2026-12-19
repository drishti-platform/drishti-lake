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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Every lake a server or a tool knows, read from the lake folder ({@code config/lakes/*.yaml}; {@link #dir(com.ash.drishtiplatform.lake.LakeRuntime)} says where) and checked as
 * a whole: an unknown key, a format that is not delta, iceberg or postgres, a partition column after {@code business_date} beyond the fourth or
 * {@code business_date} itself, a load mode that is not replace or append, a secret written as a value rather than {@code ${ENV}}, a
 * file whose {@code lake:} differs from its name: each refuses the file with the key named. Environment references
 * ({@code ${NAME}}, {@code ${NAME:default}}, {@code ${NAME:-default}}) are resolved as the file is read.
 */
public final class Lakes {

    /** The setting that names the lake folder ({@link com.ash.drishtiplatform.lake.LakeOptions#LAKES_DIR}). */
    public static final String PROPERTY = com.ash.drishtiplatform.lake.LakeOptions.LAKES_DIR;
    /** Its environment variable. */
    public static final String ENV = "LAKE_LAKES_DIR";
    /** The setting that names further lake files or folders, comma separated, read after the lake folder, in this order ({@link com.ash.drishtiplatform.lake.LakeOptions#LAKES_FILES}). */
    public static final String FILES_PROPERTY = com.ash.drishtiplatform.lake.LakeOptions.LAKES_FILES;
    /** Its environment variable. */
    public static final String FILES_ENV = "LAKE_LAKES_FILES";
    /**
     * The variable that names the demo lake's root (config/lakes/demo.yaml: {@code ${DRISHTI_DELTA_ROOT:<data>/delta/demo}}); kept for the
     * launchers and tools that set it, under {@code lake.demo.root} ({@code [lake.demo] root=}), which wins over it.
     */
    public static final String DEMO_ROOT_ENV = "DRISHTI_DELTA_ROOT";
    /** At most this many partition columns after {@code business_date}. */
    public static final int MAX_PARTITIONS = 4;

    /** A reference with no reference inside its default: resolved innermost first, so {@code ${A:${B:x}/delta}} nests. */
    private static final Pattern REF = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_.-]*)(?::-?([^}$]*))?}");
    /** A lake's name: lower-case letters, digits, '-' and '_' (its file's name, and its folder under {@link #LAKES_PARENT}). */
    public static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9_-]*");
    /** Where lakes are by default: each lake's own folder under it, {@code <data>/delta/<lake>} (a lake file may name another root). */
    public static final String LAKES_PARENT = "${lake.data.dir:./data}/delta";
    private static final Set<String> SECRETS = Set.of("access-key", "secret-key", "session-token", "credential", "token", "password",
            "client-secret", "s3.access-key", "s3.secret-key", "s3.session-token");
    private static final Set<String> TOP = Set.of("lake", "format", "root", "storage", "catalog", "defaults", "tables", "memory", "description", "managed", "database");
    /** The keys of a postgres lake's {@code database:} block ({@code tls.*} and {@code pool.*} are checked by their prefixes). */
    private static final Set<String> DATABASE = Set.of("url", "user", "schema", "password", "password-env");
    /** The keys of an aerospike lake's {@code database:} block ({@code tls.*} is checked by its prefix). */
    private static final Set<String> AEROSPIKE = Set.of("hosts", "namespace", "user", "password", "password-env", "tls-name", "auth-mode", "max-row-bytes", "read-timeout-ms", "write-timeout-ms", "batch-timeout-ms", "accept-ap-risk");
    static final Set<String> TABLE = Set.of("kind", "path", "format", "partition-by", "promote", "vectors", "flatten", "id", "date", "latest-by",
            "load-mode", "sort-by", "file-rows", "row-group-rows", "file-size-mb", "row-group-mb", "compression", "vector-compression",
            "retention", "maintenance", "time-travel", "properties", "uri", "contract");
    static final Set<String> ROW_RETENTION = Set.of("ttl", "on", "max-rows", "dates");
    static final Set<String> LAYOUT = Set.of("file-rows", "row-group-rows", "file-size-mb", "row-group-mb", "compression", "vector-compression");
    private static final Set<String> MEMORY = Set.of("max-mb", "chunk-kb", "contract", "owner", "idle-trim-minutes");

    private final Map<String, Lake> lakes;
    private final Path dir;

    private Lakes(Map<String, Lake> lakes, Path dir) {
        this.lakes = java.util.Collections.unmodifiableMap(new TreeMap<>(lakes));
        this.dir = dir;
    }

    /** Whether {@code name} is a lake's name ({@link #NAME}). */
    public static boolean validName(String name) {
        return name != null && NAME.matcher(name).matches();
    }

    /** A lake's default root, unresolved: {@code ${lake.data.dir:./data}/delta/<name>}. */
    public static String defaultRoot(String name) {
        return LAKES_PARENT + "/" + name;
    }

    /** A lake's default root for its format: a Delta lake's {@link #defaultRoot(String)}; an Iceberg lake's {@code <data>/iceberg/<name>}. */
    public static String defaultRoot(String name, String format) {
        return "iceberg".equals(format) ? "${lake.data.dir:./data}/iceberg/" + name : defaultRoot(name);
    }

    /**
     * The lake folder of {@code runtime}: {@value #PROPERTY} (its options, then its settings), else {@value #ENV}, else
     * {@code <config>/lakes}; absolute (a relative value is under the install folder).
     */
    public static Path dir(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        String p = runtime.options().value(PROPERTY);
        if (p == null || p.isBlank()) {
            p = runtime.setting(PROPERTY);
        }
        if (p == null || p.isBlank()) {
            p = runtime.setting(ENV);
        }
        return runtime.roots().anchored(p == null || p.isBlank() ? runtime.roots().config("lakes") : p.strip());
    }

    /**
     * The lake sources of {@code runtime}, in reading order: the lake folder ({@link #dir}), then each entry of {@value #FILES_PROPERTY}
     * (else {@value #FILES_ENV}), a comma separated list of lake files or folders, absolute or under the install folder. A host that
     * keeps lake files in several places (a module's own) names them there; the single folder alone still works.
     */
    public static List<Path> sources(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        List<Path> out = new java.util.ArrayList<>();
        out.add(dir(runtime));
        String f = runtime.options().value(FILES_PROPERTY);
        if (f == null || f.isBlank()) {
            f = runtime.setting(FILES_PROPERTY);
        }
        if (f == null || f.isBlank()) {
            f = runtime.setting(FILES_ENV);
        }
        for (Path p : parseList(f, runtime.roots()::anchored)) {
            out.add(p);
        }
        return out;
    }

    /** A comma separated list of paths, each made absolute by {@code anchor}; blank entries are skipped. */
    static List<Path> parseList(String list, Function<String, Path> anchor) {
        List<Path> out = new java.util.ArrayList<>();
        if (list != null) {
            for (String e : list.split(",")) {
                if (!e.isBlank()) {
                    out.add(anchor.apply(e.strip()));
                }
            }
        }
        return out;
    }

    /** The comma separated form of {@link #sources} without the lake folder: what a process started from this one is handed. */
    public static String filesValue(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        List<Path> all = sources(runtime);
        return all.subList(1, all.size()).stream().map(p -> p.toAbsolutePath().toString()).collect(java.util.stream.Collectors.joining(","));
    }

    /**
     * The lake files of a list of sources: a folder gives its {@link #files} (its {@code *.yaml} and its domain folders'), a file gives
     * itself; in the order of the sources. A source that is neither is skipped when it is the lake folder (the first), an error otherwise.
     */
    public static List<Path> files(List<Path> sources) throws IOException {
        List<Path> out = new java.util.ArrayList<>();
        for (int i = 0; i < sources.size(); i++) {
            Path s = sources.get(i);
            if (Files.isRegularFile(s)) {
                out.add(s);
            } else if (Files.isDirectory(s)) {
                out.addAll(files(s));
            } else if (i > 0) {
                throw new IllegalArgumentException("lake source " + s + " is not a lake file or a folder (" + FILES_PROPERTY + ")");
            }
        }
        return out;
    }

    private static final Pattern NAMED = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_.-]*)");

    /**
     * The settings the lake files refer to, with the values {@code runtime}'s settings give them: what a process started from this one
     * (the data inbox's loader) is handed in its environment, so it resolves every lake file exactly as this process does, through the
     * same reader, whatever was a {@code --setting} here. Only the names the files use; unset ones are left out.
     */
    public static Map<String, String> environment(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        java.util.Set<String> names = new java.util.TreeSet<>();
        List<Path> sources = sources(runtime);
        try {
            for (Path f : files(sources)) {
                Matcher m = NAMED.matcher(Files.readString(f));
                while (m.find()) {
                    names.add(m.group(1));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot list the lake sources " + sources + ": " + e.getMessage(), e);
        }
        for (String name : shipped(runtime)) {
            try (java.io.InputStream in = runtime.catalog().shippedLake(name)) {
                if (in != null) {
                    Matcher m = NAMED.matcher(new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                    while (m.find()) {
                        names.add(m.group(1));
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (String n : names) {
            String v = runtime.setting(n);
            if (v != null && !v.isEmpty()) {
                out.put(n, v);
            }
        }
        out.putAll(NamedLakeSettings.of(runtime).all());   // the [lake.<name>] sections: root=, storage.<key>=
        return out;
    }

    /**
     * The lakes of {@code runtime} as they are now: its lake folder's files and its catalog's shipped lakes, references resolved with its
     * settings; read at every ask, so an edited lake file is seen at once (a few small files).
     */
    public static Lakes current(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        return read(sources(runtime), runtime.settings(), runtime.catalog(), NamedLakeSettings.of(runtime));
    }

    /** The lakes of the {@code sources} (lake files or folders, in order) read with {@code runtime}'s settings and catalog. */
    public static Lakes read(com.ash.drishtiplatform.lake.LakeRuntime runtime, List<Path> sources) {
        return read(sources, runtime.settings(), runtime.catalog(), NamedLakeSettings.of(runtime));
    }

    /** The lakes of {@code dir} read with {@code runtime}'s settings and catalog. */
    public static Lakes read(com.ash.drishtiplatform.lake.LakeRuntime runtime, Path dir) {
        return read(Collections.singletonList(dir), runtime.settings(), runtime.catalog(), NamedLakeSettings.of(runtime));
    }

    /**
     * The lake files of a folder: its {@code *.yaml} and those of its <b>domain folders</b> one level down ({@code config/lakes/banking/
     * var-official.yaml}, docs/architecture/DOMAIN_MODULES.md section 8), in name order. A lake's name is its file's, wherever it is.
     */
    public static List<Path> files(Path dir) throws IOException {
        List<Path> out = new java.util.ArrayList<>();
        if (dir == null || !Files.isDirectory(dir)) {
            return out;
        }
        List<Path> folders = new java.util.ArrayList<>(List.of(dir));
        try (Stream<Path> s = Files.list(dir)) {
            s.filter(Files::isDirectory).sorted().forEach(folders::add);
        }
        for (Path d : folders) {
            try (Stream<Path> s = Files.list(d)) {
                s.filter(f -> Files.isRegularFile(f) && f.getFileName().toString().endsWith(".yaml")).sorted().forEach(out::add);
            }
        }
        return out;
    }

    /** A lake's file in a folder or one of its domain folders ({@link #files}); {@code <dir>/<name>.yaml} (not there) when none holds it. */
    public static Path file(Path dir, String name) {
        try {
            for (Path f : files(dir)) {
                if (f.getFileName().toString().equals(name + ".yaml")) {
                    return f;
                }
            }
        } catch (IOException e) {
            // an unreadable folder holds no lake
        }
        return dir.resolve(name + ".yaml");
    }

    /**
     * The file that defines lake {@code name} among {@code sources} (the same files {@link #read} reads), null when none does (a shipped
     * lake, or a lake not yet written).
     */
    public static Path definingFile(List<Path> sources, String name) {
        try {
            for (Path f : files(sources.stream().filter(java.util.Objects::nonNull).toList())) {
                if (f.getFileName().toString().equals(name + ".yaml")) {
                    return f;
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            // an unreadable source defines nothing here; reading the lakes reports it
        }
        return null;
    }

    /** Whether {@code file} is in the lake folder {@code dir} (or one of its domain folders): a file the product may add entries to. */
    public static boolean inFolder(Path dir, Path file) {
        Path d = dir.toAbsolutePath().normalize();
        Path f = file.toAbsolutePath().normalize();
        return f.startsWith(d);
    }

    /**
     * Every {@code *.yaml} of {@code dir} and its domain folders (none when the folder does not exist), references resolved with
     * {@code env}; no host: no shipped lake, and a named lake's settings only as {@code env} gives them.
     */
    public static Lakes read(Path dir, Function<String, String> env) {
        return read(Collections.singletonList(dir), env, com.ash.drishtiplatform.lake.spi.LakeCatalog.NONE, NamedLakeSettings.over(env));
    }

    /** The lakes of the {@code sources} (lake files or folders, in order); no host: no shipped lake. A lake name in two files is refused. */
    public static Lakes read(List<Path> sources, Function<String, String> env) {
        return read(sources, env, com.ash.drishtiplatform.lake.spi.LakeCatalog.NONE, NamedLakeSettings.over(env));
    }

    private static Lakes read(List<Path> sources, Function<String, String> env, com.ash.drishtiplatform.lake.spi.LakeCatalog catalog, NamedLakeSettings named) {
        Map<String, Lake> out = new TreeMap<>();
        Map<String, Path> from = new java.util.HashMap<>();
        Path dir = sources.isEmpty() ? null : sources.get(0);
        try {
            for (Path f : files(sources.stream().filter(java.util.Objects::nonNull).toList())) {
                Lake l = readFile(f, env, named);
                Path first = from.putIfAbsent(l.name(), f);
                if (first != null) {
                    throw new IllegalArgumentException("lake " + l.name() + " is defined twice: " + first + " and " + f
                            + " (a lake's name is its file's name; keep one, or rename a file and its lake:)");
                }
                out.put(l.name(), l);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot list the lake sources " + sources + ": " + e.getMessage(), e);
        }
        for (String name : catalog.shippedLakes()) {    // the shipped lakes (the demo lake, a live module's) when the folder has no file of
            if (!out.containsKey(name)) {               // theirs: a server started in another working folder, a container, a stack node
                String res = "drishti/lakes/" + name + ".yaml";
                try (java.io.InputStream in = catalog.shippedLake(name)) {
                    if (in != null) {
                        out.put(name, parse(new YAMLMapper().readTree(in), name, null, env, named));
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException("cannot read the shipped lake " + res + ": " + e.getMessage(), e);
                }
            }
        }
        return new Lakes(out, dir);
    }

    /** The lakes {@code runtime}'s catalog ships ({@link com.ash.drishtiplatform.lake.spi.LakeCatalog#shippedLakes()}); none with no host. */
    public static List<String> shipped(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        return runtime.catalog().shippedLakes();
    }

    /**
     * The lake names a class loader's index files list, one per line ({@code #} comments): for a host's catalog whose jars carry an
     * index ({@code index}, a resource path) beside their lake files.
     */
    public static List<String> shippedIn(ClassLoader loader, String index) {
        return shipped(loader, index);
    }

    static List<String> shipped(ClassLoader loader, String index) {
        java.util.Set<String> out = new java.util.LinkedHashSet<>();
        try {
            for (java.net.URL u : java.util.Collections.list(loader.getResources(index))) {
                try (java.io.InputStream in = u.openStream()) {
                    for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\\R")) {
                        String n = line.replaceFirst("#.*", "").strip();
                        if (!n.isEmpty()) {
                            out.add(n);
                        }
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read " + index, e);
        }
        return List.copyOf(out);
    }

    /** Lakes built in code (tests, a tool that was handed one lake). */
    public static Lakes of(Lake... lakes) {
        Map<String, Lake> m = new TreeMap<>();
        for (Lake l : lakes) {
            m.put(l.name(), l);
        }
        return new Lakes(m, null);
    }

    /** One lake file, checked. */
    public static Lake readFile(Path file, Function<String, String> env) {
        return readFile(file, env, NamedLakeSettings.over(env));
    }

    static Lake readFile(Path file, Function<String, String> env, NamedLakeSettings named) {
        String expected = file.getFileName().toString().replaceFirst("\\.yaml$", "");
        try {
            return parse(new YAMLMapper().readTree(Files.readString(file)), expected, file, env, named);
        } catch (IOException e) {
            throw new IllegalArgumentException(file + ": not readable YAML: " + e.getMessage(), e);
        }
    }

    /** A lake from its YAML text ({@code expected}: the name its file gives it, or null to take the text's). */
    public static Lake parse(String yaml, String expected, Function<String, String> env) {
        try {
            return parse(new YAMLMapper().readTree(yaml), expected, null, env, NamedLakeSettings.over(env));
        } catch (IOException e) {
            throw new IllegalArgumentException("not readable YAML: " + e.getMessage(), e);
        }
    }

    static Lake parse(JsonNode root, String expected, Path file, Function<String, String> env, NamedLakeSettings named) {
        String where = file == null ? "lake" : file.toString();
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException(where + ": a lake file is a mapping (lake:, format:, root:, tables:)");
        }
        unknown(where, "", root, TOP);
        Values v = new Values(where, env);
        String name = v.text(root, "lake", expected);
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(where + ": lake: a name of lower-case letters, digits, '-' and '_' (got " + name + ")");
        }
        if (expected != null && !expected.equals(name)) {
            throw new IllegalArgumentException(where + ": lake: " + name + " differs from the file's name " + expected + ".yaml");
        }
        boolean managed = managed(where, root);
        String format = format(where, "format", v.text(root, "format", "delta"));
        String rootPath = v.text(root, "root", "");
        Map<String, String> storage = v.map(root.path("storage"), "storage");
        secrets(where, "storage", root.path("storage"), storage);
        // [lake.<name>] in the settings files (docs/admin/CONFIGURATION.md, "Named lakes, databases and brokers"): its root and its
        // storage.<key> win over the file's, so a site moves one lake by name and no other; the file keeps its tables
        String namedRoot = v.lookup("lake." + name + ".root");
        if (namedRoot != null && !namedRoot.isBlank()) {
            rootPath = v.resolve("lake." + name + ".root", namedRoot.strip());
        }
        named.section(name).forEach((k, val) -> {
            if (k.startsWith("storage.") && k.length() > "storage.".length()) {
                storage.put(k.substring("storage.".length()), val);
            }
        });
        Map<String, String> database = database(where, v, root.path("database"), format, namedDatabase(named, name));
        Map<String, String> catalog = new LinkedHashMap<>();
        JsonNode cat = root.path("catalog");
        if (cat.isTextual()) {
            catalog.put("type", v.resolve("catalog", cat.asText()));
        } else if (cat.isObject()) {
            catalog.putAll(v.map(cat, "catalog"));
            secrets(where, "catalog", cat, catalog);
        }
        String ctype = catalog.getOrDefault("type", "none");
        if (!Set.of("none", "rest", "glue", "s3tables", "hadoop", "jdbc").contains(ctype)) {
            throw new IllegalArgumentException(where + ": catalog.type " + ctype + ": none (path tables), rest, glue, s3tables or jdbc");
        }
        if (format.equals("delta") && !ctype.equals("none")) {
            throw new IllegalArgumentException(where + ": catalog: is Iceberg's; a Delta lake's tables are paths under its root");
        }
        if (!managed && rootPath.isBlank()) {
            throw new IllegalArgumentException(where + ": root: an unmanaged lake (managed: false) names the folder or bucket it is; it has no default");
        }
        if (format.equals("postgres") || format.equals("aerospike")) {
            if (!rootPath.isBlank() || !storage.isEmpty() || !ctype.equals("none")) {
                throw new IllegalArgumentException(where + ": " + (format.equals("postgres") ? "a postgres lake is its database: url and schema" : "an aerospike lake is its cluster: hosts and namespace")
                        + " under database: (no root, storage or catalog)");
            }
            rootPath = format.equals("postgres") ? postgresRoot(database) : aerospikeRoot(database);
        }
        if (rootPath.isBlank() && !Set.of("rest", "glue", "s3tables").contains(ctype)) {      // a catalog says where its tables are
            rootPath = v.resolve("root", defaultRoot(name, format));     // no root: the lake's own folder, <data>/delta/<lake> (<data>/iceberg/<lake>)
        }
        Map<String, String> memory = v.map(root.path("memory"), "memory");
        unknown(where, "memory.", root.path("memory"), MEMORY);
        boolean inMemory = rootPath.startsWith(Lake.MEMORY_SCHEME);
        if (inMemory && !memory.containsKey("max-mb")) {
            throw new IllegalArgumentException(where + ": memory.max-mb: an in-memory store (" + rootPath + ") has a hard cap");
        }
        if (!inMemory && !memory.isEmpty()) {
            throw new IllegalArgumentException(where + ": memory: is for an in-memory store (root: mem://<store>) only");
        }
        JsonNode defaults = root.path("defaults");
        unknown(where, "defaults.", defaults, TABLE);
        Map<String, LakeTable> tables = new LinkedHashMap<>();
        JsonNode ts = root.path("tables");
        if (!ts.isMissingNode() && !ts.isNull() && !ts.isObject()) {
            throw new IllegalArgumentException(where + ": tables: a mapping of <domain>.<kind> to the table's entry");
        }
        for (var it = ts.fields(); it.hasNext(); ) {
            var e = it.next();
            tables.put(e.getKey(), table(v.anchored("lake.root", rootPath), where, format, e.getKey(), e.getValue(), defaults));
        }
        return new Lake(name, format, rootPath, storage, catalog, memory, tables, file, storageRefs(root.path("storage")), managed, v.text(root, "description", ""), database);
    }

    /** The {@code [lake.<name>]} settings' {@code database.<key>}: a site moves one lake's database by name. */
    private static Map<String, String> namedDatabase(NamedLakeSettings named, String name) {
        Map<String, String> out = new LinkedHashMap<>();
        named.section(name).forEach((k, val) -> {
            if (k.startsWith("database.") && k.length() > "database.".length()) {
                out.put(k.substring("database.".length()), val);
            }
        });
        return out;
    }

    /** A postgres lake's {@code database:} block, checked; an empty one for any other format (which may not have one). */
    private static Map<String, String> database(String where, Values v, JsonNode raw, String format, Map<String, String> named) {
        Map<String, String> db = v.map(raw, "database");
        if (format.equals("postgres") || format.equals("aerospike")) {
            secrets(where, "database", raw, db);               // a literal password in the file is refused; a settings file's named value is the site's own
        }
        db.putAll(named);
        if (!format.equals("postgres") && !format.equals("aerospike")) {
            if (!db.isEmpty()) {
                throw new IllegalArgumentException(where + ": database: is for a postgres or an aerospike lake (format: postgres, format: aerospike) only");
            }
            return db;
        }
        if (format.equals("aerospike")) {
            return aerospikeDatabase(where, db);
        }
        for (String k : db.keySet()) {
            if (!DATABASE.contains(k) && !k.startsWith("tls.") && !k.startsWith("pool.")) {
                throw new IllegalArgumentException(where + ": unknown key database." + k + " (allowed: " + new java.util.TreeSet<>(DATABASE) + ", tls.*, pool.*)");
            }
        }
        String url = db.getOrDefault("url", "");
        if (url.toLowerCase(java.util.Locale.ROOT).matches("(?s).*[?&;]password=.*") || url.replaceFirst("^jdbc:postgresql://", "").split("[/?]", 2)[0].contains("@")) {
            throw new IllegalArgumentException(where + ": database.url holds a password: a secret is never written in a url; give password-env or password: ${VARIABLE}");
        }
        if (!url.startsWith("jdbc:postgresql://")) {
            throw new IllegalArgumentException(where + ": database.url: a jdbc:postgresql://host:port/database url (got " + (url.isEmpty() ? "nothing" : url) + ")");
        }
        String schema = db.getOrDefault("schema", "");
        if (schema.isBlank()) {
            throw new IllegalArgumentException(where + ": database.schema: name the schema that holds the lake's tables (it is never guessed)");
        }
        if (!schema.matches("[a-z_][a-z0-9_]{0,62}")) {
            throw new IllegalArgumentException(where + ": database.schema " + schema + ": lower-case letters, digits and underscores, from a letter or underscore");
        }
        if (db.containsKey("password") && db.containsKey("password-env")) {
            throw new IllegalArgumentException(where + ": database: give password-env or password, not both");
        }
        return db;
    }

    /** An aerospike lake's {@code database:} block, checked: its hosts and namespace are never guessed, a password is never a literal. */
    private static Map<String, String> aerospikeDatabase(String where, Map<String, String> db) {
        for (String k : db.keySet()) {
            if (!AEROSPIKE.contains(k) && !k.startsWith("tls.")) {
                throw new IllegalArgumentException(where + ": unknown key database." + k + " (allowed: " + new java.util.TreeSet<>(AEROSPIKE) + ", tls.*)");
            }
        }
        if (db.getOrDefault("hosts", "").isBlank()) {
            throw new IllegalArgumentException(where + ": database.hosts: name the seed hosts of the Aerospike cluster, host:port[,host:port...] (it is never guessed)");
        }
        String ns = db.getOrDefault("namespace", "");
        if (ns.isBlank()) {
            throw new IllegalArgumentException(where + ": database.namespace: name the namespace that holds the lake's sets (it is never guessed)");
        }
        if (!ns.matches("[A-Za-z0-9_-]{1,31}")) {
            throw new IllegalArgumentException(where + ": database.namespace " + ns + ": letters, digits, hyphens and underscores, up to 31 characters");
        }
        if (db.containsKey("password") && db.containsKey("password-env")) {
            throw new IllegalArgumentException(where + ": database: give password-env or password, not both");
        }
        String risk = db.getOrDefault("accept-ap-risk", "").strip();
        if (!risk.isEmpty() && !risk.equals("true") && !risk.equals("false")) {
            throw new IllegalArgumentException(where + ": database.accept-ap-risk: true or false, not " + risk);
        }
        return db;
    }

    /** An aerospike lake's root, the place its tables are named from: {@code aerospike://host:port/namespace} (the first seed host; no secret). */
    static String aerospikeRoot(Map<String, String> database) {
        String first = database.get("hosts").split(",")[0].strip();
        String[] part = first.split(":");
        String host = part[0];
        String port = part.length == 3 ? part[2] : part.length == 2 ? part[1] : "3000";
        return "aerospike://" + host + ":" + port + "/" + database.get("namespace");
    }

    /** A postgres lake's root, the place its tables are named from: {@code postgresql://host:port/database/schema} (no secret, no query). */
    static String postgresRoot(Map<String, String> database) {
        String u = database.get("url").substring("jdbc:".length());
        int q = u.indexOf('?');
        return (q < 0 ? u : u.substring(0, q)).replaceAll("/+$", "") + "/" + database.get("schema");
    }

    /** One table's entry over the lake's defaults. */
    static LakeTable table(Values v, String where, String lakeFormat, String key, JsonNode own, JsonNode defaults) {
        int dot = key.indexOf('.');
        if (dot <= 0 || dot == key.length() - 1) {
            throw new IllegalArgumentException(where + ": tables." + key + ": a table is named <domain>.<kind> (trading.trade), or "
                    + "<domain>.<table> with kind: when a kind has several tables (trading.trade_endur, kind: trade)");
        }
        String at = where + ": tables." + key;
        if (own != null && !own.isNull() && !own.isObject()) {
            throw new IllegalArgumentException(at + ": a mapping (path:, partition-by:, promote:, ...) or nothing");
        }
        JsonNode t = own == null || own.isNull() ? com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode() : own;
        unknown(where, "tables." + key + ".", t, TABLE);
        Function<String, JsonNode> pick = k -> t.has(k) ? t.get(k) : defaults.path(k);
        String domain = key.substring(0, dot);
        String name = key.substring(dot + 1);
        String kind = v.text(t.path("kind"), name);
        String path = v.text(t.path("path"), domain + "/" + name);
        // the table's own location: uri: (or an absolute path: / a URI), an absolute URI or path with nothing joined to it
        String uri = v.text(t.path("uri"), null);
        if (uri == null && (path.startsWith("/") || path.contains("://"))) {
            uri = path;
            path = domain + "/" + name;
        }
        if (uri != null && !(uri.startsWith("/") || uri.contains("://") || uri.matches("[A-Za-z]:[\\\\/].*"))) {
            throw new IllegalArgumentException(at + ".uri " + uri + ": an absolute location (s3://bucket/folder, /data/folder, C:/data/folder)");
        }
        if (path.startsWith("/") || path.contains("..") || path.contains("\\")) {
            throw new IllegalArgumentException(at + ".path " + path + ": a folder under the lake's root (trading/trade_endur)");
        }
        String format = format(at, "format", v.text(pick.apply("format"), lakeFormat));
        List<String> partition = v.list(pick.apply("partition-by"));
        for (String p : partition) {
            if (p.equalsIgnoreCase(LakeTable.BUSINESS_DATE)) {
                throw new IllegalArgumentException(at + ".partition-by: business_date is always the first partition; name only what comes after it");
            }
        }
        if (partition.size() > MAX_PARTITIONS) {
            throw new IllegalArgumentException(at + ".partition-by: at most " + MAX_PARTITIONS + " columns after business_date (got " + partition + ")");
        }
        String mode = v.text(pick.apply("load-mode"), LakeTable.REPLACE).toLowerCase(Locale.ROOT);
        if (!mode.equals(LakeTable.REPLACE) && !mode.equals(LakeTable.APPEND)) {
            throw new IllegalArgumentException(at + ".load-mode " + mode + ": replace (each business date of a load replaced, the default) or "
                    + "append (rows added; each batch committed once)");
        }
        Map<String, String> layout = new LinkedHashMap<>();
        for (String k : LAYOUT) {
            String x = v.text(pick.apply(k), null);
            if (x != null) {
                if (k.endsWith("-rows") || k.endsWith("-mb")) {
                    try {
                        if (Double.parseDouble(x) <= 0) {
                            throw new NumberFormatException();
                        }
                    } catch (NumberFormatException e) {
                        throw new IllegalArgumentException(at + "." + k + " " + x + ": a number more than 0");
                    }
                }
                layout.put(k, x);
            }
        }
        List<String> promote = v.list(pick.apply("promote"));
        // retention: 7y (business dates kept) or retention: {ttl, on, max-rows[, dates]} (rows dropped for their age, DATA_LAKE_GUIDE.md, Row retention)
        JsonNode rn = pick.apply("retention");
        Map<String, String> rowRetention = new LinkedHashMap<>();
        String retention = null;
        if (rn.isObject()) {
            unknown(where, "tables." + key + ".retention.", rn, ROW_RETENTION);
            for (String k : List.of("ttl", "on", "max-rows")) {
                String x = v.text(rn.path(k), null);
                if (x != null) {
                    rowRetention.put(k, x);
                }
            }
            retention = v.text(rn.path("dates"), null);
        } else {
            retention = v.text(rn, null);
        }
        return new LakeTable(domain, name, kind, path, format, partition, promote, v.list(pick.apply("vectors")),
                v.map(pick.apply("flatten"), "flatten"), v.text(pick.apply("id"), null), v.text(pick.apply("date"), null),
                v.text(pick.apply("latest-by"), null), mode, v.list(pick.apply("sort-by")), layout, retention, rowRetention,
                v.map(pick.apply("maintenance"), "maintenance"), v.text(pick.apply("time-travel"), null), v.map(pick.apply("properties"), "properties"),
                uri, v.text(t.path("contract"), null));
    }

    /** {@code managed:} of a lake document: true when absent; only true or false (or those words in text) is accepted. */
    static boolean managed(String where, JsonNode root) {
        JsonNode m = root.path("managed");
        if (m.isMissingNode() || m.isNull()) {
            return true;
        }
        if (m.isBoolean()) {
            return m.asBoolean();
        }
        if (m.isTextual() && (m.asText().equalsIgnoreCase("true") || m.asText().equalsIgnoreCase("false"))) {
            return Boolean.parseBoolean(m.asText());
        }
        throw new IllegalArgumentException(where + ": managed: is true or false (default true; false is a lake Drishti does not write to)");
    }

    /** The {@code managed:} flag of a lake file, without reading the rest of it (a file that is not a mapping is managed). */
    public static boolean managedOf(Path file) {
        try {
            JsonNode n = new YAMLMapper().readTree(Files.readString(file));
            return n == null || !n.isObject() || managed(file.toString(), n);
        } catch (IOException e) {
            throw new IllegalArgumentException(file + ": not readable YAML: " + e.getMessage(), e);
        }
    }

    private static Map<String, String> storageRefs(JsonNode storage) {
        Map<String, String> out = new LinkedHashMap<>();
        storage.fields().forEachRemaining(e -> {
            if (!e.getValue().isContainerNode() && !e.getValue().isNull()) {
                out.put(e.getKey(), e.getValue().asText());
            }
        });
        return out;
    }

    /** Every lake by name. */
    public Map<String, Lake> all() {
        return lakes;
    }

    /** The folder the lakes were read from (null when built in code). */
    public Path folder() {
        return dir;
    }

    public Optional<Lake> find(String name) {
        return Optional.ofNullable(lakes.get(name));
    }

    /** The lake of that name, or a refusal naming the lakes there are. */
    public Lake get(String name) {
        Lake l = lakes.get(name);
        if (l == null) {
            throw new IllegalArgumentException("no lake named " + name + " (" + (lakes.isEmpty() ? "no lake file in " + dir
                    : "known: " + lakes.keySet() + " in " + dir) + "): add config/lakes/" + name + ".yaml (docs/guides/DATA_LAKE_GUIDE.md)");
        }
        return l;
    }

    /** The lake whose root is {@code mem://<store>}, if any. */
    public Optional<Lake> memoryStore(String store) {
        return lakes.values().stream().filter(l -> l.inMemory() && l.store().equals(store)).findFirst();
    }

    /** Every lake as plain maps (the JSON dump). */
    public List<Map<String, Object>> describe() {
        return lakes.values().stream().map(Lake::describe).toList();
    }

    private static String format(String where, String key, String f) {
        String x = f == null ? "delta" : f.toLowerCase(Locale.ROOT);
        if (!x.equals("delta") && !x.equals("iceberg") && !x.equals("postgres") && !x.equals("aerospike")) {
            throw new IllegalArgumentException(where + ": " + key + " " + f + ": delta, iceberg, postgres or aerospike");
        }
        return x;
    }

    private static void unknown(String where, String prefix, JsonNode n, Set<String> allowed) {
        if (n == null || !n.isObject()) {
            return;
        }
        n.fieldNames().forEachRemaining(k -> {
            if (!allowed.contains(k)) {
                throw new IllegalArgumentException(where + ": unknown key " + prefix + k + " (allowed: " + new java.util.TreeSet<>(allowed) + ")");
            }
        });
    }

    private static void secrets(String where, String block, JsonNode raw, Map<String, String> resolved) {
        for (String k : resolved.keySet()) {
            if (SECRETS.contains(k) && !REF.matcher(raw.path(k).asText()).find() && !raw.path(k).asText().startsWith("file:")) {
                throw new IllegalArgumentException(where + ": " + block + "." + k + ": a secret is never written in a lake file; give "
                        + "${AN_ENVIRONMENT_VARIABLE} or use the platform's role");
            }
        }
    }

    /** Reads values with the environment references resolved; a reference to a variable that is not set and has no default refuses. */
    static final class Values {
        private final String where;
        private final Function<String, String> env;
        /** A host's file (a connector file): the host's own setting names are its business, not refused as in a lake file. */
        private final boolean hostFile;

        Values(String where, Function<String, String> env) {
            this(where, env, false);
        }

        private Values(String where, Function<String, String> env, boolean hostFile) {
            this.where = where;
            this.env = env == null ? k -> null : env;
            this.hostFile = hostFile;
        }

        /** A reader of a host's file: a connector file names the host's settings ({@code ${drishti.data.dir}}) and only its lake is read from it. */
        static Values ofHostFile(String where, Function<String, String> env) {
            return new Values(where, env, true);
        }

        /** The same reader, also answering {@code name} (an anchor such as {@code ${lake.root}} in a table's {@code uri:}). */
        Values anchored(String name, String value) {
            return new Values(where, k -> name.equals(k) ? value : env.apply(k), hostFile);
        }

        String resolve(String key, String raw) {
            if (raw == null) {
                return null;
            }
            try {   // the one resolver (com.ash.drishtiplatform.tools.settings.Placeholders), through this reader's view
                return com.ash.drishtiplatform.tools.settings.Placeholders.require(raw, this::lookup);
            } catch (IllegalArgumentException e) {
                if (hostFile) {
                    return raw;       // the host resolves its own references (its settings, its environment); a check keeps the text as written
                }
                throw new IllegalArgumentException(where + ": " + key + ": " + e.getMessage() + " (or give the reference a default: ${name:default})", e);
            }
        }

        /**
         * A variable through the settings given; a dotted name ({@code lake.data.dir}) also in its environment form
         * ({@code LAKE_DATA_DIR}). A reference with the host's prefix ({@code drishti.data.dir}) is refused, naming the product's.
         */
        String lookup(String name) {
            if (!hostFile && com.ash.drishtiplatform.lake.PersistedNames.earlier(name)) {
                throw new IllegalArgumentException("${" + name + "} is a host's setting: a lake file names Drishti Lake's ${"
                        + com.ash.drishtiplatform.lake.PersistedNames.product(name) + "}");
            }
            return one(name);
        }

        private String one(String name) {
            String v = env.apply(name);
            if ((v == null || v.isEmpty()) && (name.contains(".") || name.contains("-"))) {
                v = env.apply(name.toUpperCase(java.util.Locale.ROOT).replace('.', '_').replace('-', '_'));
            }
            return v;
        }

        String text(JsonNode parent, String key, String dflt) {
            return textAt(parent.path(key), dflt, key);
        }

        String text(JsonNode n, String dflt) {
            return textAt(n, dflt, "value");
        }

        private String textAt(JsonNode n, String dflt, String key) {
            if (n == null || n.isMissingNode() || n.isNull()) {
                return dflt;
            }
            String s = n.isValueNode() ? n.asText() : n.toString();
            return s.isBlank() ? dflt : resolve(key, s.strip());
        }

        /** A YAML list, or one comma-separated text. */
        List<String> list(JsonNode n) {
            List<String> out = new ArrayList<>();
            if (n == null || n.isMissingNode() || n.isNull()) {
                return out;
            }
            if (n.isArray()) {
                n.forEach(x -> {
                    if (!x.asText().isBlank()) {
                        out.add(resolve("list", x.asText().trim()));
                    }
                });
            } else {
                for (String s : resolve("list", n.asText()).split(",")) {
                    if (!s.isBlank()) {
                        out.add(s.trim());
                    }
                }
            }
            return out;
        }

        /** A mapping, nesting flattened to dotted keys. */
        Map<String, String> map(JsonNode n, String key) {
            Map<String, String> out = new LinkedHashMap<>();
            if (n == null || n.isMissingNode() || n.isNull()) {
                return out;
            }
            if (!n.isObject()) {
                throw new IllegalArgumentException(where + ": " + key + ": a mapping");
            }
            flat("", n, out, key);
            return out;
        }

        private void flat(String prefix, JsonNode n, Map<String, String> out, String key) {
            n.fields().forEachRemaining(e -> {
                if (e.getValue().isObject()) {
                    flat(prefix + e.getKey() + ".", e.getValue(), out, key);
                } else if (e.getValue().isArray()) {
                    List<String> parts = new ArrayList<>();
                    e.getValue().forEach(x -> parts.add(x.asText()));
                    out.put(prefix + e.getKey(), resolve(key + "." + prefix + e.getKey(), String.join(",", parts)));
                } else if (!e.getValue().isNull()) {
                    out.put(prefix + e.getKey(), resolve(key + "." + prefix + e.getKey(), e.getValue().asText()));
                }
            });
        }
    }
}
