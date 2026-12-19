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
package com.ash.drishtiplatform.lake.io.bench;

import com.ash.drishtiplatform.lake.io.bench.ReadPhases.Phases;
import com.ash.drishtiplatform.lake.io.bench.Variants.Point;
import com.ash.drishtiplatform.lake.io.bench.Variants.Variant;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One run of the Parquet IO study (C6): for each named folder, {@code runs} times, the load profile (log replay, footer, read,
 * decode, convert) and the time of each D9 candidate, one JSON line each, appended to {@code out}. tools/bench/lake_reads.py starts it
 * and writes the report from the lines; {@link LakeReadBench} is its entry point. Heap and resident memory are read at the end of
 * each profile.
 */
public final class StudyRun {

    /** A named folder to study (a Delta table, an Iceberg table, or a folder of Parquet files). */
    public record Dataset(String name, Path root) {}

    private static final ObjectMapper JSON = new ObjectMapper();

    private StudyRun() {}

    /** Parses {@code name=path,name=path}. */
    public static List<Dataset> parse(String spec) {
        List<Dataset> out = new ArrayList<>();
        for (String part : spec.split(",")) {
            String p = part.trim();
            if (p.isEmpty()) {
                continue;
            }
            int eq = p.indexOf('=');
            if (eq <= 0 || eq == p.length() - 1) {
                throw new IllegalArgumentException("a dataset is name=path, got '" + p + "'");
            }
            out.add(new Dataset(p.substring(0, eq), Path.of(p.substring(eq + 1))));
        }
        if (out.isEmpty()) {
            throw new IllegalArgumentException("no dataset: give name=path[,name=path...]");
        }
        return out;
    }

    /** Runs the study and appends its JSON lines to {@code out}; one warm-up pass of every dataset comes first and is not written. */
    public static void run(List<Dataset> datasets, int runs, int threads, Path out) throws Exception {
        List<Map<String, Object>> lines = new ArrayList<>();
        for (Dataset d : datasets) {
            TableFiles.Found found = TableFiles.find(d.root());
            if (found.files().isEmpty()) {
                throw new IOException("no Parquet file under " + d.root());
            }
            Point point = Variants.pickPoint(found.files());
            ReadPhases.files(found.files());                                       // warm: the file cache, the JIT
            for (Variant v : Variant.values()) {
                Variants.timeNs(found.files(), v, point, threads);
            }
            for (int run = 1; run <= runs; run++) {
                long replay = TableFiles.find(d.root()).replayNs();
                Phases p = ReadPhases.files(found.files()).withReplay(replay);
                lines.add(phases(d, found, run, p));
                for (Variant v : Variant.values()) {
                    lines.add(variant(d, run, v, Variants.timeNs(found.files(), v, point, threads), threads));
                }
            }
        }
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> l : lines) {
            sb.append(JSON.writeValueAsString(l)).append('\n');
        }
        Files.writeString(out, sb.toString(), java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
    }

    /** The profile line of one run. */
    static Map<String, Object> phases(Dataset d, TableFiles.Found found, int run, Phases p) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", "phases");
        m.put("dataset", d.name());
        m.put("store", found.kind().name().toLowerCase(java.util.Locale.ROOT));
        m.put("run", run);
        m.put("files", p.files());
        m.put("rows", p.rows());
        m.put("bytes", p.bytes());
        m.put("replay_ms", ms(p.replayNs()));
        m.put("footer_ms", ms(p.footerNs()));
        m.put("read_ms", ms(p.readNs()));
        m.put("decode_ms", ms(p.decodeNs()));
        m.put("convert_ms", ms(p.convertNs()));
        m.put("replay_approximate", found.approximate());
        m.put("replay_note", found.note());
        Runtime rt = Runtime.getRuntime();
        m.put("heap_used_mb", (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024));
        m.put("rss_mb", rssMb());
        return m;
    }

    /** The line of one candidate's run; {@code ns} below zero means it did not apply. */
    static Map<String, Object> variant(Dataset d, int run, Variant v, long ns, int threads) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("kind", "variant");
        m.put("dataset", d.name());
        m.put("variant", v.label);
        m.put("baseline", v.baseline().label);
        m.put("run", run);
        m.put("threads", v == Variant.PARALLEL_GROUPS ? threads : 1);
        m.put("ms", ns < 0 ? null : ms(ns));
        return m;
    }

    private static double ms(long ns) {
        return Math.round(ns / 1e3) / 1e3;
    }

    /** This process's resident memory in MB from /proc/self/status, or -1 where there is none. */
    static long rssMb() {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith("VmRSS:")) {
                    return Long.parseLong(line.replaceAll("[^0-9]", "")) / 1024;
                }
            }
        } catch (IOException | RuntimeException e) {
            return -1;
        }
        return -1;
    }
}
