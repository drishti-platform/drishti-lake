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
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** The one door over the loader: a request becomes the loader's arguments, the summary file becomes a {@link LoadSummary}, each commit gets its day stamp. */
final class DefaultLakeLoads implements LakeLoads {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final LakeRuntime runtime;

    DefaultLakeLoads(LakeRuntime runtime) {
        this.runtime = runtime;
    }

    @Override
    public LoadSummary load(LoadRequest r) throws IOException {
        Path summary = Files.createTempFile("lakeloads-summary", ".json");
        try {
            List<String> args = new ArrayList<>(List.of("--summary", summary.toString(), "-q"));
            if (r.config() != null) {
                args.addAll(List.of("--config", r.config()));
            }
            if (r.table() != null) {
                args.addAll(List.of("--table", r.table()));
            }
            if (r.mode() != null) {
                args.addAll(List.of("--mode", r.mode()));
            }
            if (r.loadId() != null) {
                args.addAll(List.of("--run-id", r.loadId()));
            }
            if (r.dryRun()) {
                args.add("--dry-run");
            }
            if (r.businessDate() != null) {
                args.addAll(List.of("--as-of", r.businessDate().toString()));
            }
            List<String> sets = new ArrayList<>();
            if (r.lake() != null) {
                sets.add("target.lake=" + r.lake());
            }
            if (r.format() != null) {
                sets.add("target.format=" + r.format());
            }
            if (r.batchId() != null) {
                sets.add("target.batch-id=" + r.batchId());
            }
            for (LoadInput in : r.inputs()) {
                if (in instanceof LoadInput.Files f) {
                    sets.add("source.files=" + String.join(",", f.paths()));
                }
            }
            r.settings().forEach((k, v) -> sets.add(k + "=" + v));
            for (String s : sets) {
                args.addAll(List.of("--set", s));
            }
            ByteArrayOutputStream said = new ByteArrayOutputStream();
            int exit = LakeLoad.run(runtime, args.toArray(new String[0]), new PrintStream(said, true, StandardCharsets.UTF_8));
            JsonNode s = Files.size(summary) == 0 ? JSON.createObjectNode() : JSON.readTree(summary.toFile());   // none: a configuration the loader refused
            List<String> refused = new ArrayList<>();
            if (exit != LakeLoad.OK && exit != LakeLoad.PARTIAL) {
                String why = s.path("error").asText(said.toString(StandardCharsets.UTF_8).strip());
                refused.add(why);
            }
            return new LoadSummary(s.path("run").asText(r.loadId()), LoadSummary.Status.of(exit), commits(s, r.dryRun()), refused, exit);
        } finally {
            Files.deleteIfExists(summary);
        }
    }

    private List<LoadSummary.Commit> commits(JsonNode s, boolean dryRun) {
        List<LoadSummary.Commit> out = new ArrayList<>();
        JsonNode dates = s.path("commit").path("dates");
        String format = s.path("format").asText();
        String domain = s.path("domain").asText();
        String kind = s.path("kind").asText();
        String table = domain + "/" + kind;
        String path = s.path("table").asText();
        long rejected = s.path("rejected").asLong();
        List<LocalDate> written = new ArrayList<>();
        dates.fieldNames().forEachRemaining(n -> written.add(LocalDate.parse(n)));
        Map<LocalDate, String> stamps = dryRun || written.isEmpty() ? Map.of() : stamps(format, path, domain, kind, written);
        Iterator<Map.Entry<String, JsonNode>> it = dates.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            LocalDate d = LocalDate.parse(e.getKey());
            JsonNode c = e.getValue();
            String stamp = c.has("skipped") ? "" : stamps.getOrDefault(d, "");
            out.add(new LoadSummary.Commit(table, format, d, c.path("rows").asLong(), out.isEmpty() ? rejected : 0, c.path("version").asLong(),
                    c.path("nativeVersion").asLong(), stamp, c.has("skipped") ? c.get("skipped").asText() : null));
        }
        return out;
    }

    /** The day stamps of the written dates as the table is after the commit; empty when the store cannot be opened from the summary's path (never a wrong stamp). */
    private Map<LocalDate, String> stamps(String format, String path, String domain, String kind, List<LocalDate> dates) {
        String suffix = "/" + domain + "/" + kind;
        if (!path.endsWith(suffix)) {
            return Map.of();
        }
        String root = path.substring(0, path.length() - suffix.length());
        try (var lake = Stores.of(runtime, format).open(runtime, LakeAddress.of(root, domain))) {
            var snap = lake.table(kind).snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST);
            Map<LocalDate, String> out = new java.util.TreeMap<>();
            if (snap.isPresent()) {
                for (LocalDate d : dates) {
                    out.put(d, snap.get().dayStamp(d));
                }
            }
            return out;
        } catch (IOException | RuntimeException e) {
            return Map.of();
        }
    }
}
