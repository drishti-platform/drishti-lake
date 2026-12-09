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
package com.ash.drishtiplatform.lake.memory;

import com.ash.drishtiplatform.lake.common.RowRetention;
import com.ash.drishtiplatform.lake.delta.write.LakeManifest;
import com.ash.drishtiplatform.lake.delta.write.LakeWriter;
import com.ash.drishtiplatform.lake.delta.write.TableUpkeep;
import com.ash.drishtiplatform.lake.memory.store.MemoryStorage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.engine.Engine;
import java.io.StringReader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Automated compaction: the memory optimizes itself. Every minute and after every commit, each store's
 * tables are scored by the memory a rewrite would save; the best one is rewritten (one at a time per store, as one atomic commit; readers
 * on the old version finish on it), and only when the store has room for its new files beside the old ({@code headroom-mb} and the table's
 * size free under the cap), so compaction never pushes a store into eviction. What triggers a rewrite: many small files, rows replaced past
 * {@code dead-rows} (merge), appends out of key order past {@code resort-after}. Every rewrite records the bytes before and after.
 */
final class MemoryCompactor {

    private static final Logger LOG = LoggerFactory.getLogger(MemoryCompactor.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    /** A table worth rewriting: why, and the bytes the rewrite is expected to save. */
    record Candidate(MemoryTable table, String why, long saving, long size) {}

    private final MemoryLake lake;
    private final MemoryLakeSettings.Compaction cfg;
    private final BooleanSupplier quiet;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicLong rewrites = new AtomicLong();
    private final AtomicLong savedTotal = new AtomicLong();
    private final AtomicLong waitedForRoom = new AtomicLong();
    private volatile Instant lastRun;

    MemoryCompactor(MemoryLake lake, MemoryLakeSettings.Compaction cfg, BooleanSupplier quiet) {
        this.lake = lake;
        this.cfg = cfg;
        this.quiet = quiet == null ? () -> true : quiet;
    }

    /** After a commit: a look at that table's store, soon (on the clock, not on the job's thread). */
    void afterCommit(MemoryTable t) {
        if (cfg.enabled()) {
            Thread.ofVirtual().name("memory-lake-compaction").start(this::tick);
        }
    }

    /** One look: in each store, the best candidate rewritten. */
    void tick() {
        if (!cfg.enabled() || (cfg.idleOnly() && !quiet.getAsBoolean()) || !running.compareAndSet(false, true)) {
            return;
        }
        try {
            lastRun = Instant.now();
            for (String store : lake.stores().keySet()) {
                if (lake.owns(store)) {
                    compactBest(store);
                }
            }
        } catch (RuntimeException e) {
            LOG.warn("memory lake: compaction stopped: {}", MemoryLake.valuesFree(e));
        } finally {
            running.set(false);
        }
    }

    /** The candidates of a store, best saving first. */
    List<Candidate> candidates(String storeName) {
        MemoryStorage store = lake.memory().store(storeName);
        long small = (long) cfg.smallFileMb() << 20;
        List<Candidate> out = new ArrayList<>();
        for (MemoryTable t : lake.tables()) {
            if (!t.spec.store().equals(storeName) || t.state() != MemoryTable.State.READY) {
                continue;
            }
            TableUpkeep.Shape shape;
            try {
                shape = TableUpkeep.shape(LakeWriter.engineFor(lake.runtime(), t.spec.path(), Map.of()), t.spec.path(), small);
            } catch (Exception e) {
                continue;
            }
            long dates = Math.max(1, datesOf(t));
            int expired = expired(t);
            if (expired > 0) {
                // rows past the table's retention: the rewrite drops them (the one upkeep, no second mechanism)
                out.add(new Candidate(t, expired + " rows past the retention", shape.bytes() * expired / Math.max(1, t.rows) + 1, shape.bytes()));
            } else if (shape.smallFiles() > dates) {
                // one footer and one dictionary per column per date instead of one per small file
                out.add(new Candidate(t, shape.smallFiles() + " small files", shape.bytes() * (shape.smallFiles() - dates) / Math.max(1, shape.files()) / 3,
                        shape.bytes()));
            } else if (t.spec.mode().equals("merge") && t.rows > 0 && t.rowsReplaced.get() >= cfg.deadRows() * t.rows) {
                out.add(new Candidate(t, t.rowsReplaced.get() + " rows replaced since the last rewrite", shape.bytes() / 5, shape.bytes()));
            } else if (t.spec.mode().equals("append") && t.appendsSinceSort.get() >= cfg.resortAfter()) {
                out.add(new Candidate(t, t.appendsSinceSort.get() + " appends out of key order", shape.bytes() / 4, shape.bytes()));
            }
        }
        out.sort(Comparator.comparingLong(Candidate::saving).reversed());
        return out;
    }

    /** How many rows of the table its retention would drop now (0 without a retention). */
    int expired(MemoryTable t) {
        RowRetention r = t.spec.retention();
        if (r == null) {
            return 0;
        }
        try {
            List<TableUpkeep.Staged> rows = TableUpkeep.rows(LakeWriter.engineFor(lake.runtime(), t.spec.path(), Map.of()), t.spec.path(), pv -> true);
            return rows == null ? 0 : r.expired(rows, s -> r.ageOfLine(s.line(), null), Instant.now());
        } catch (Exception e) {
            return 0;
        }
    }

    private long datesOf(MemoryTable t) {
        try {
            return TableUpkeep.rows(LakeWriter.engineFor(lake.runtime(), t.spec.path(), Map.of()), t.spec.path(), pv -> true).stream()
                    .map(s -> s.partitionValues().get("business_date")).distinct().count();
        } catch (Exception e) {
            return 1;
        }
    }

    private void compactBest(String storeName) {
        MemoryStorage store = lake.memory().store(storeName);
        long cap = store.pool().capBytes();
        long headroom = Math.min((long) cfg.headroomMb() << 20, cap / 4);
        for (Candidate c : candidates(storeName)) {
            long free = cap - store.pool().inUseBytes();
            if (free < headroom + c.size()) {
                waitedForRoom.incrementAndGet();              // no room for the new files beside the old: the next candidate, or wait
                continue;
            }
            if (rewrite(c.table(), c.why())) {
                return;                                       // one rewrite a store a look
            }
        }
    }

    /** Rewrites the whole table sorted by {@code sort-by}, as one commit; old versions expired after it. True when it ran. */
    boolean rewrite(MemoryTable t, String why) {
        if (!t.lock.tryLock()) {
            return false;
        }
        long start = System.nanoTime();
        try {
            String path = t.spec.path();
            MemoryStorage store = lake.memory().store(t.spec.store());
            Engine engine = LakeWriter.engineFor(lake.runtime(), path, Map.of("codec", t.spec.codec()));
            io.delta.kernel.Snapshot snap = io.delta.kernel.Table.forPath(engine, path).getLatestSnapshot(engine);
            List<TableUpkeep.Ranked> ranked = TableUpkeep.ranked(engine, path, snap, pv -> true, 1, null, null);
            if (ranked == null) {
                return false;                                 // a column a staged line cannot carry: left as it is
            }
            int dropped = 0;
            if (t.spec.retention() != null) {
                int before0 = ranked.size();
                ranked = t.spec.retention().keep(ranked, s -> t.spec.retention().ageOfLine(s.row().line(), null), Instant.now());
                dropped = before0 - ranked.size();
            }
            long before = store.bytesUnder(path);
            List<String> partitionColumns = TableUpkeep.partitionColumns(engine, path);
            // the rows readers see (each id's newest copy by commit) sorted by sort-by, every older copy in files of older copies of their own
            List<List<TableUpkeep.Staged>> generations = TableUpkeep.generations(ranked, Comparator.comparing((TableUpkeep.Staged s) -> sortKey(t, s.line())));
            List<LakeManifest.Part> parts = new ArrayList<>();
            java.util.Set<LakeManifest.Part> older = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            for (int gen = 0; gen < generations.size(); gen++) {
                Map<Map<String, String>, List<String>> groups = new LinkedHashMap<>();
                for (TableUpkeep.Staged s : generations.get(gen)) {
                    groups.computeIfAbsent(new TreeMap<>(s.partitionValues()), k -> new ArrayList<>()).add(s.line());
                }
                for (Map.Entry<Map<String, String>, List<String>> g : groups.entrySet()) {
                    StringBuilder b = new StringBuilder();
                    g.getValue().forEach(line -> b.append(line).append('\n'));
                    String text = b.toString();
                    LakeManifest.Part part = LakeManifest.Part.inMemory(() -> new StringReader(text), g.getValue().size(), g.getKey());
                    parts.add(part);
                    if (gen > 0) {
                        older.add(part);
                    }
                }
            }
            if (parts.isEmpty() && dropped > 0) {
                // every row expired: an empty table (one commit removing every file)
                parts.add(LakeManifest.Part.inMemory(() -> new StringReader(""), 0, Map.of("business_date", lake.today().toString())));
            }
            if (parts.isEmpty()) {
                return false;
            }
            List<LakeManifest.Column> columns = TableUpkeep.columns(engine, path);
            List<String> promoted = columns.stream().map(LakeManifest.Column::name)
                    .filter(n -> !n.equals("id") && !n.equals("doc") && !partitionColumns.contains(n)).toList();
            List<String> stats = new ArrayList<>(List.of("id"));
            stats.addAll(partitionColumns.stream().filter(c -> !c.equals("id")).toList());
            stats.addAll(promoted);
            LakeManifest m = new LakeManifest(path, partitionColumns, columns, promoted, "replace", 5_000, stats.stream().distinct().toList(), parts);
            LakeWriter.Result r = LakeWriter.forTable(lake.runtime(), path, Map.of("codec", t.spec.codec())).write(m, n -> { }, older::contains);
            MemoryUpkeep.expire(engine, store, path, 1);       // the old files go now; a reader on them keeps its chunks until it ends
            long after = store.bytesUnder(path);
            long saved = before - after;
            t.version = r.version();
            t.expiredRows.addAndGet(dropped);
            t.rows = Math.max(0, t.rows - dropped);
            t.appendsSinceSort.set(0);
            t.rowsReplaced.set(0);
            t.compactions.incrementAndGet();
            t.saved(saved);
            rewrites.incrementAndGet();
            savedTotal.addAndGet(Math.max(0, saved));
            t.record(new MemoryTable.Run(Instant.now(), "compaction", "ok", r.rows(), after, r.version(), (System.nanoTime() - start) / 1_000_000,
                    "rewritten (" + why + "): " + (before >> 10) + " KB before, " + (after >> 10) + " KB after"));
            LOG.info("memory lake: {} compacted ({}): {} KB to {} KB", t.name(), why, before >> 10, after >> 10);
            lake.changed();
            return true;
        } catch (Exception e) {
            t.record(new MemoryTable.Run(Instant.now(), "compaction", "failed", 0, 0, t.version, (System.nanoTime() - start) / 1_000_000,
                    MemoryLake.valuesFree(e)));
            return false;
        } finally {
            t.lock.unlock();
        }
    }

    private static String sortKey(MemoryTable t, String line) {
        if (t.spec.sortBy().isEmpty()) {
            return "";
        }
        try {
            JsonNode doc = JSON.readTree(JSON.readTree(line).path("doc").asText("{}"));
            StringBuilder b = new StringBuilder();
            for (String k : t.spec.sortBy()) {
                JsonNode v = doc.get(k);
                b.append(v == null || v.isNull() ? "" : v.isTextual() ? v.asText() : v.toString()).append('\u001f');
            }
            return b.toString();
        } catch (java.io.IOException e) {
            return "";
        }
    }

    Map<String, Object> describe() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("enabled", cfg.enabled());
        m.put("idleOnly", cfg.idleOnly());
        m.put("rewrites", rewrites.get());
        m.put("savedTotalBytes", savedTotal.get());
        m.put("waitedForRoom", waitedForRoom.get());
        m.put("lastRun", lastRun == null ? null : lastRun.toString());
        return m;
    }
}
