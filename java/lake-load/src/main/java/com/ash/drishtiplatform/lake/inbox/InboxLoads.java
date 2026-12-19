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
package com.ash.drishtiplatform.lake.inbox;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** The inbox's side of the one door (i12 W1): the load file of a routed load and the lake file's entry it needs; the run itself is {@link LoadRunner}. */
public final class InboxLoads {

    private static final Logger LOG = LoggerFactory.getLogger(InboxLoads.class);

    private InboxLoads() {}

    /**
     * The load file for {@code files} going where {@code route} says; written to {@code config}. When the route names a lake of
     * {@code config/lakes/} (docs/guides/DATA_LAKE_GUIDE.md) and that lake has no entry for the kind yet, the pack's recommended entry is copied
     * into the lake file first and said so (decision L2): the table is then created exactly as the lake file says, and from then on the
     * lake file is the truth. The load's batch id (the files' names and sizes) is always written: a table whose lake entry says
     * {@code load-mode: append} records it in the commit, so a repeated or retried file is never appended twice.
     */
    public static void writeConfig(com.ash.drishtiplatform.lake.LakeRuntime runtime, Path config, Routes.Route r, List<Path> files, Path summary, Path rejects, double rejectMaxPercent, Path spill)
            throws IOException {
        lakeEntry(runtime, r);
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        ObjectNode s = root.putObject("source");
        ArrayNode list = s.putArray("files");
        files.forEach(f -> list.add(f.toAbsolutePath().toString()));
        if (r.newDomain() == null) {
            s.put("pack", r.packDir().toAbsolutePath().toString());
        }
        put(s, "connector", r.connector());
        put(s, "date", r.dateField());
        put(s, "as-of", r.asOf() == null ? null : r.asOf().toString());
        put(s, "date-from", r.asOf() == null ? r.dateFrom() : null);
        put(s, "dataset", r.dataset());                         // a tar's one table folder this load is for
        put(s, "id", r.key());
        ObjectNode t = root.putObject("target");
        t.put("format", r.format());
        t.put("kind", r.kind());
        if (r.newDomain() != null) {
            t.put("domain", r.newDomain());                     // a new table: the pack's domain, the generic layout
        }
        boolean named = r.lake() != null && r.lake().matches("[a-z0-9][a-z0-9_-]*");      // a lake of config/lakes/ (else the inbox's lake folder)
        if (named) {
            t.put("lake", r.lake());
            // the table: the route's, else the pack connector's (connector trade-src: table trade_src), which picks among several tables of one kind
            put(t, "table", r.table() != null || r.connector() == null || r.newDomain() != null ? r.table()
                    : com.ash.drishtiplatform.lake.config.PackEntry.read(runtime, r.packDir(), r.kind(), r.connector()).table());
        } else {
            // a lake folder (the inbox's settings): the table's own folder, <lake>/<domain>/<table>, the domain and table the pack's
            com.ash.drishtiplatform.lake.config.PackEntry pack = r.newDomain() != null ? null : com.ash.drishtiplatform.lake.config.PackEntry.read(runtime, r.packDir(), r.kind(), r.connector());
            String domain = r.newDomain() != null ? r.newDomain() : pack.domain();
            String table = r.table() != null ? r.table() : pack != null && pack.table() != null ? pack.table() : r.kind();
            String lake = r.lake().replace('\\', '/');
            t.put("path", (lake.length() > 1 && lake.endsWith("/") ? lake.substring(0, lake.length() - 1) : lake) + "/" + domain + "/" + table);
            put(t, "domain", domain);
            put(t, "table", r.table());
        }
        // the mode (DATA_LAKE_GUIDE.md section 5): the .ready file's, else the lake file's entry for the table, else the inbox's default
        t.put(r.modeGiven() ? "mode" : "default-mode", "append".equals(r.mode()) ? "append" : "replace-date");
        t.put("batch-id", batchId(files));
        ObjectNode rj = root.putObject("rejects");
        rj.put("max-pct", rejectMaxPercent);
        rj.put("file", rejects.toAbsolutePath().toString());
        root.putObject("report").put("summary", summary.toAbsolutePath().toString());
        if (spill != null) {
            root.putObject("memory").put("spill-dir", spill.toAbsolutePath().toString());
        }
        Files.writeString(config, new YAMLMapper().writeValueAsString(root));
    }

    /**
     * A lake named by the route that lacks the kind gets the pack's entry, once; a lake with no file yet (a {@code .ready} file's or a rule's
     * {@code lake: risklake}) is created first: {@code config/lakes/<lake>.yaml}, a Delta lake in its own folder {@code <data>/delta/<lake>},
     * with the pack's recommended entry for the kind (DATA_LAKE_GUIDE.md section 4). A lake the shipped files describe (the demo lake on a
     * server without its file) is never shadowed by a new file.
     */
    static void lakeEntry(com.ash.drishtiplatform.lake.LakeRuntime runtime, Routes.Route r) throws IOException {
        if (r.lake() == null || !com.ash.drishtiplatform.lake.config.Lakes.validName(r.lake())) {
            return;                                         // a folder (the old form): the loader reads it with its one warning
        }
        Path dir = com.ash.drishtiplatform.lake.config.Lakes.dir(runtime);
        Path defined = com.ash.drishtiplatform.lake.config.Lakes.definingFile(com.ash.drishtiplatform.lake.config.Lakes.sources(runtime), r.lake());
        if (defined != null && !com.ash.drishtiplatform.lake.config.Lakes.inFolder(dir, defined)) {
            // a lake of a listed file (lake.lakes.files: a module's own): it is the truth and read-only here, never shadowed by a folder file
            return;
        }
        Path file = defined != null ? defined : dir.resolve(r.lake() + ".yaml");
        if (defined == null) {
            if (com.ash.drishtiplatform.lake.config.Lakes.shipped(runtime).contains(r.lake())) {
                return;                                     // a shipped lake (demo) read from the jar: its entries are the truth
            }
            List<com.ash.drishtiplatform.lake.config.LakeTable> tables = r.newDomain() != null ? List.of() : List.of(packEntry(runtime, r));
            if (com.ash.drishtiplatform.lake.config.LakeFiles.create(dir, r.lake(), tables, "the data inbox for the pack " + r.pack() + "'s " + r.kind())) {
                LOG.info("lake {} did not exist: {} was created (its tables under <data>/delta/{}/), with the pack {}'s recommended entry for {}; "
                        + "point the pack's connectors at it (lake: {}) and restart to read it", r.lake(), file, r.lake(), r.pack(), r.kind(), r.lake());
                return;
            }
        }
        com.ash.drishtiplatform.lake.config.Lake lake = com.ash.drishtiplatform.lake.config.Lakes.readFile(file, runtime.settings());
        com.ash.drishtiplatform.lake.config.LakeTable entry = packEntry(runtime, r);
        // the table's entry already there; or, with no connector naming one table, any table of the kind (the lake file is the truth)
        if (lake.tables().containsKey(entry.name())
                || (r.connector() == null && lake.tables().values().stream().anyMatch(x -> x.kind().equals(r.kind())))) {
            return;
        }
        if (com.ash.drishtiplatform.lake.config.LakeFiles.addTable(file, entry)) {
            LOG.info("lake {} had no table for {}: the pack {}'s recommended entry {} was copied into {}; edit it there from now on", r.lake(),
                    r.kind(), r.pack(), entry.name(), file);
        }
    }

    /**
     * The pack's recommended entry for the route's table (its connector's, else the kind's), its {@code id:} the {@code .ready} file's or
     * rule's {@code key:}, else the kind's key (the pack's ingest key, else its data contract's): a table created by its first load takes
     * the key, so its rows are never all rejected for want of an id.
     */
    static com.ash.drishtiplatform.lake.config.LakeTable packEntry(com.ash.drishtiplatform.lake.LakeRuntime runtime, Routes.Route r) throws IOException {
        com.ash.drishtiplatform.lake.config.LakeTable t = com.ash.drishtiplatform.lake.config.PackEntry.read(runtime, r.packDir(), r.kind(), r.connector()).toTable(r.kind());
        return r.key() != null ? t.withId(r.key()) : t;
    }

    /** The batch id of a load: its files' names and sizes, so the same file dropped again is the same batch. */
    static String batchId(List<Path> files) throws IOException {
        java.security.MessageDigest md = com.ash.drishtiplatform.tools.codec.Hashes.sha256();
        List<Path> sorted = new ArrayList<>(files);
        sorted.sort(Comparator.comparing(f -> f.getFileName().toString()));
        for (Path f : sorted) {
            md.update((f.getFileName() + ":" + Files.size(f) + "\n").getBytes(StandardCharsets.UTF_8));
        }
        return "inbox-" + com.ash.drishtiplatform.tools.codec.Hashes.hex(md).substring(0, 16);
    }

    private static void put(ObjectNode n, String key, String value) {
        if (value != null) {
            n.put(key, value);
        }
    }
}
