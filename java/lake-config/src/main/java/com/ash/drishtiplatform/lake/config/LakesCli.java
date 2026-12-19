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
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * The lake files from the command line, for {@code drishti.py lake} (tools/lake/lakeconfig.py), so the Python tools use the same reader
 * and rules as the server rather than a second copy of them. Every command writes one JSON document to standard output; a refusal is
 * {@code {"error": "..."}} with exit code 2.
 *
 * <pre>
 * dump           [--dir D]                                every lake and table (environment references resolved)
 * table          [--dir D] --lake L --kind K [--domain X] [--table T]  one table, or the refusal a writer gets when the lake file lacks it
 * (the checks of docs/architecture/DATA_ARCHITECTURE.md section 6 against the tables on disk: com.ash.drishtiplatform.lake.load.LakeCheck, which reads them through the official libraries)
 * add-entry      [--dir D] --lake L --pack P --kind K [--connector N]   a pack's recommended entry copied into the lake file once
 * pack-tables    [--dir D] --lake L --packs P1,P2 [--write]   the tables the packs' connectors read from L that its file lacks; with
 *                --write added at the end of its tables, every other line kept (how config/lakes/demo.yaml is kept complete)
 * </pre>
 */
public final class LakesCli {

    private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private LakesCli() {
    }

    public static void main(String[] args) {
        System.exit(run(args, System.out));
    }

    /** A command line: the process's settings, no host ({@link com.ash.drishtiplatform.lake.LakeRuntime#fromProcess}). */
    public static int run(String[] args, PrintStream out) {
        return run(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), args, out);
    }

    /**
     * The commands with {@code runtime}: a host's main runs them with its own runtime (its catalog: shipped lakes, its pack resolution),
     * as {@code LakeLoad.run(runtime, args, out)} does the loader. Exit 0, or 2 with {@code {"error": ...}}.
     */
    public static int run(com.ash.drishtiplatform.lake.LakeRuntime runtime, String[] args, PrintStream out) {
        try {
            out.println(JSON.writeValueAsString(command(runtime, args)));
            return 0;
        } catch (IllegalArgumentException | java.io.IOException | java.io.UncheckedIOException e) {
            try {
                out.println(JSON.writeValueAsString(Map.of("error", String.valueOf(e.getMessage()))));
            } catch (java.io.IOException ignored) {
                out.println("{\"error\": \"unprintable\"}");
            }
            return 2;
        }
    }

    static Object command(com.ash.drishtiplatform.lake.LakeRuntime rt, String[] args) throws java.io.IOException {
        if (args.length == 0) {
            throw new IllegalArgumentException("give a command: dump, table, add-entry or pack-tables (check: com.ash.drishtiplatform.lake.load.LakeCheck)");
        }
        Map<String, String> o = options(args);
        Path dir = o.containsKey("dir") ? Path.of(o.get("dir")) : Lakes.dir(rt);
        // --files a.yaml,/b/lakes: further lake files or folders after the folder (else lake.lakes.files); the folder alone when none
        List<Path> sources = new ArrayList<>(List.of(dir));
        sources.addAll(o.containsKey("files") ? Lakes.parseList(o.get("files"), p -> rt.roots().anchored(p))
                : o.containsKey("dir") ? List.of() : Lakes.sources(rt).subList(1, Lakes.sources(rt).size()));
        switch (args[0]) {
            case "dump" -> {
                return Map.of("dir", dir.toString(), "lakes", Lakes.read(rt, sources).describe());
            }
            case "table" -> {
                Lake l = Lakes.read(rt, sources).get(need(o, "lake"));
                LakeTable t = l.require(o.get("domain"), need(o, "kind"), o.get("table"));
                Map<String, Object> m = t.describe();
                m.put("location", l.location(t));
                m.put("lake", l.name());
                m.put("root", l.root());
                m.put("storage", l.storage());
                m.put("catalog", l.catalog());
                m.put("database", l.databasePublic());
                return m;
            }
            case "add-entry" -> {
                String lake = need(o, "lake");
                Lakes.read(rt, sources).get(lake);
                Path defined = Lakes.definingFile(sources, lake);
                if (defined != null && !Lakes.inFolder(dir, defined)) {
                    throw new IllegalArgumentException("lake " + lake + " is defined by " + defined + ", a listed lake file (" + Lakes.FILES_PROPERTY
                            + "): it is read-only here; add the entry to that file yourself");
                }
                Path file = defined != null ? defined : Lakes.file(dir, lake);
                String kind = need(o, "kind");
                LakeTable t = PackEntry.read(rt, Path.of(need(o, "pack")), kind, o.get("connector")).toTable(kind);
                boolean added = LakeFiles.addTable(file, t);
                return Map.of("lake", lake, "table", t.name(), "added", added, "message", added
                        ? "the pack's recommended entry for " + t.name() + " was copied into " + file + "; edit it there from now on"
                        : file + " has an entry for " + t.name() + " already: it is the truth and was left as it is");
            }
            case "pack-tables" -> {
                String lake = need(o, "lake");
                Path file = Lakes.file(dir, lake);
                List<Path> roots = new ArrayList<>();
                for (String p : need(o, "packs").split(",")) {
                    roots.add(Path.of(p.strip()));
                }
                Map<String, JsonNode> wanted = LakeFiles.packTables(rt, LakeFiles.packFiles(rt, roots), lake);
                List<String> added = o.containsKey("write") ? LakeFiles.addEntries(file, wanted) : LakeFiles.missing(file, wanted);
                return Map.of("lake", lake, "file", file.toString(), "tables", wanted.size(), "written", o.containsKey("write") && !added.isEmpty(),
                        "missing", added);
            }
            default -> throw new IllegalArgumentException("unknown command " + args[0] + ": dump, table, add-entry or pack-tables (check: com.ash.drishtiplatform.lake.load.LakeCheck)");
        }
    }

    /** The Delta and Iceberg connector files of a folder: name to (plugin, settings flattened). */
    public static Map<String, Map.Entry<String, Map<String, String>>> connectors(Path dir) throws java.io.IOException {
        Map<String, Map.Entry<String, Map<String, String>>> out = new LinkedHashMap<>();
        if (!Files.isDirectory(dir)) {
            return out;
        }
        List<Path> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.filter(p -> p.getFileName().toString().endsWith(".yaml")).sorted().toList();
        }
        for (Path f : files) {
            JsonNode c = LakeFiles.YAML.readTree(Files.readString(f));
            if (c != null && c.isObject()) {
                Map<String, String> settings = Lakes.Values.ofHostFile(f.toString(), k -> "").map(c.path("settings"), "settings");
                out.put(f.getFileName().toString().replaceFirst("\\.yaml$", ""), Map.entry(c.path("plugin").asText(), settings));
            }
        }
        return out;
    }

    private static Map<String, String> options(String[] args) {
        Map<String, String> o = new LinkedHashMap<>();
        List<String> rest = new ArrayList<>(List.of(args).subList(1, args.length));
        for (int i = 0; i < rest.size(); i++) {
            String a = rest.get(i);
            if (!a.startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument " + a);
            }
            String k = a.substring(2);
            if (k.equals("write")) {
                o.put(k, "true");
            } else if (i + 1 < rest.size()) {
                o.put(k, rest.get(++i));
            } else {
                throw new IllegalArgumentException(a + " needs a value");
            }
        }
        return o;
    }

    private static String need(Map<String, String> o, String k) {
        String v = o.get(k);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException("--" + k + " is required");
        }
        return v;
    }
}
