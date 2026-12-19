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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The live Parquet files of one table folder and what finding them cost (the study's "log replay" phase, C6). Three kinds:
 * a Delta table (the {@code _delta_log} JSON commits replayed: adds minus removes), an Iceberg table (the newest
 * {@code metadata/*.metadata.json} read, then the data files listed: the manifests are Avro, which this test tree does not
 * read, so the Iceberg figure is the metadata read plus a listing, a floor of the real replay, said so in the report) and a plain
 * folder of {@code .parquet} files (a listing).
 */
public final class TableFiles {

    /** What kind of table a folder is. */
    public enum Kind { DELTA, ICEBERG, PLAIN }

    /** The live files (absolute paths, sorted), the replay's time, and whether the replay is approximate. */
    public record Found(Kind kind, List<Path> files, long replayNs, boolean approximate, String note) {}

    private static final ObjectMapper JSON = new ObjectMapper();

    private TableFiles() {}

    /** The kind of {@code root}: by its {@code _delta_log} or {@code metadata} folder. */
    public static Kind kindOf(Path root) {
        if (Files.isDirectory(root.resolve("_delta_log"))) {
            return Kind.DELTA;
        }
        if (Files.isDirectory(root.resolve("metadata")) && hasMetadataJson(root.resolve("metadata"))) {
            return Kind.ICEBERG;
        }
        return Kind.PLAIN;
    }

    /** Replays {@code root}'s log (timed) and returns its live files; it fails in words when the log cannot be replayed whole. */
    public static Found find(Path root) throws IOException {
        long t0 = System.nanoTime();
        Kind kind = kindOf(root);
        return switch (kind) {
            case DELTA -> delta(root, t0);
            case ICEBERG -> iceberg(root, t0);
            case PLAIN -> new Found(kind, listParquet(root), System.nanoTime() - t0, false, "a listing of the folder");
        };
    }

    private static Found delta(Path root, long t0) throws IOException {
        Path log = root.resolve("_delta_log");
        List<Path> commits = new ArrayList<>();
        try (Stream<Path> s = Files.list(log)) {
            s.filter(p -> p.getFileName().toString().matches("\\d{20}\\.json")).sorted().forEach(commits::add);
        }
        if (commits.isEmpty()) {
            throw new IOException("no JSON commit in " + log + ": the study replays the JSON log, a table with only a checkpoint is not supported");
        }
        if (!commits.get(0).getFileName().toString().equals("00000000000000000000.json") && Files.exists(log.resolve("_last_checkpoint"))) {
            throw new IOException(log + " starts after a checkpoint (its first commits are cleaned): the study needs the whole JSON log");
        }
        Set<String> live = new LinkedHashSet<>();
        for (Path commit : commits) {
            for (String line : Files.readAllLines(commit, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                JsonNode n = JSON.readTree(line);
                if (n.has("add")) {
                    live.add(decode(n.get("add").path("path").asText()));
                } else if (n.has("remove")) {
                    live.remove(decode(n.get("remove").path("path").asText()));
                }
            }
        }
        List<Path> files = new ArrayList<>();
        for (String rel : live) {
            files.add(root.resolve(rel).toAbsolutePath());
        }
        files.sort(null);
        return new Found(Kind.DELTA, files, System.nanoTime() - t0, false, commits.size() + " commits replayed");
    }

    private static String decode(String path) {
        return URLDecoder.decode(path.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static boolean hasMetadataJson(Path metadata) {
        try (Stream<Path> s = Files.list(metadata)) {
            return s.anyMatch(p -> p.getFileName().toString().endsWith(".metadata.json"));
        } catch (IOException e) {
            return false;
        }
    }

    private static Found iceberg(Path root, long t0) throws IOException {
        Path meta = root.resolve("metadata");
        Path newest;
        try (Stream<Path> s = Files.list(meta)) {
            newest = s.filter(p -> p.getFileName().toString().endsWith(".metadata.json")).max(java.util.Comparator.comparingLong(TableFiles::metadataVersion))
                    .orElseThrow(() -> new IOException("no metadata json in " + meta));
        }
        JsonNode m = JSON.readTree(Files.readAllBytes(newest));                       // read, so its cost is in the phase
        int snapshots = m.path("snapshots").size();
        List<Path> files = listParquet(root.resolve("data"));
        return new Found(Kind.ICEBERG, files, System.nanoTime() - t0, true,
                newest.getFileName() + " read (" + snapshots + " snapshots) and data/ listed; the Avro manifests are not read, so this is a floor");
    }

    /** The number a metadata file name starts with ({@code v12.metadata.json}, {@code 00012-uuid.metadata.json}); 0 without one. */
    static long metadataVersion(Path p) {
        String name = p.getFileName().toString();
        int i = name.startsWith("v") ? 1 : 0;
        int j = i;
        while (j < name.length() && Character.isDigit(name.charAt(j))) {
            j++;
        }
        return j > i ? Long.parseLong(name.substring(i, j)) : 0;
    }

    private static List<Path> listParquet(Path dir) throws IOException {
        List<Path> out = new ArrayList<>();
        if (!Files.isDirectory(dir)) {
            return out;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            s.filter(p -> p.getFileName().toString().endsWith(".parquet") && Files.isRegularFile(p)).map(Path::toAbsolutePath).sorted().forEach(out::add);
        }
        return out;
    }
}
