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
package com.ash.drishtiplatform.lake.rowstore;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** The rows of a database store, in memory, for the log's tests: segments with rows (an id and a load id), and what a reader following a version reads. */
final class MemorySegmentStore implements SegmentStore {

    record Row(String id, String load, Map<String, String> values) {}

    final Map<String, List<Row>> rows = new LinkedHashMap<>();
    final Map<String, Instant> written = new HashMap<>();
    final Set<String> dropped = new HashSet<>();
    private final LongSupplier clock;

    MemorySegmentStore(LongSupplier clock) {
        this.clock = clock;
    }

    /**
     * Writes a segment of {@code date}: each row is {@code id@load|desk=A} ({@code id} alone: no load id; {@code |k=v;k=v}: the row's
     * slice-able column values, else {@code slice}'s). The segment's slice is what the rows have in common, as the writer's tally finds it.
     */
    synchronized Segment write(LocalDate date, String[] partition, Map<String, String> slice, String... rowSpecs) {
        SegmentPlan.Tally t = new SegmentPlan.Tally(date, partition);
        List<Row> list = new ArrayList<>();
        for (String spec : rowSpecs) {
            String[] bar = spec.split("\\|");
            String[] p = bar[0].split("@");
            Map<String, String> values = new LinkedHashMap<>(slice);
            if (bar.length > 1) {
                for (String kv : bar[1].split(";")) {
                    values.put(kv.split("=")[0], kv.split("=")[1]);
                }
            }
            Row r = new Row(p[0], p.length > 1 ? p[1] : null, values);
            list.add(r);
            t.add(r.load(), 10, values);
        }
        rows.put(t.id(), list);
        written.put(t.id(), Instant.ofEpochMilli(clock.getAsLong()));
        return t.finish();
    }

    Segment write(LocalDate date, String... rowSpecs) {
        return write(date, new String[0], Map.of(), rowSpecs);
    }

    /** The ids of the rows of the live segments at {@code snapshot} in the order a reader meets them (the last of a repeated id is the newest copy). */
    synchronized List<String> readInOrder(Snapshot snapshot) {
        List<String> out = new ArrayList<>();
        for (Segment s : snapshot.all()) {
            rows.get(s.id()).forEach(x -> out.add(x.id()));
        }
        return out;
    }

    /** What a reader reads where the newest copy of each id wins: the ids sorted, each with the load that wrote its newest copy ({@code id@load}). */
    synchronized List<String> readNewest(Snapshot snapshot) {
        Map<String, String> newest = new java.util.TreeMap<>();
        for (Segment s : snapshot.all()) {
            rows.get(s.id()).forEach(x -> newest.put(x.id(), x.id() + "@" + x.load()));
        }
        return new ArrayList<>(newest.values());
    }

    /** What a reader reads at {@code snapshot}: the ids of the rows of its live segments, sorted. */
    synchronized List<String> read(Snapshot snapshot) {
        List<String> out = new ArrayList<>();
        for (Segment s : snapshot.all()) {
            List<Row> r = rows.get(s.id());
            if (r == null) {
                throw new IllegalStateException("a live segment has no rows: " + s.id());
            }
            r.forEach(x -> out.add(x.id()));
        }
        out.sort(Comparator.naturalOrder());
        return out;
    }

    @Override
    public synchronized List<Segment> rewrite(Supplier<String> ids, List<Segment> from, Predicate<String> keepLoad, boolean sorted, long targetBytes,
            java.util.function.BiPredicate<String, Long> keepRow) {
        List<Row> kept = new ArrayList<>();
        for (Segment s : from) {
            long at = 0;
            for (Row r : rows.get(s.id())) {
                long n = at++;
                if (keepLoad.test(r.load() == null ? "" : r.load()) && keepRow.test(s.id(), n)) {
                    kept.add(r);
                }
            }
        }
        if (sorted) {
            kept.sort(Comparator.comparing(Row::id));       // stable: a repeated id keeps its order
        }
        Segment first = from.get(0);
        List<Segment> out = new ArrayList<>();
        SegmentPlan.Tally t = null;
        List<Row> chunk = new ArrayList<>();
        for (Row r : kept) {
            if (t == null) {
                t = new SegmentPlan.Tally(first.date(), first.partition().toArray(new String[0]));
            }
            t.add(r.load(), 10, r.values());
            chunk.add(r);
            if (t.bytes() >= targetBytes) {
                out.add(close(t, chunk));
                t = null;
                chunk = new ArrayList<>();
            }
        }
        if (t != null) {
            out.add(close(t, chunk));
        }
        return out;
    }

    private Segment close(SegmentPlan.Tally t, List<Row> chunk) {
        rows.put(t.id(), chunk);
        written.put(t.id(), Instant.ofEpochMilli(clock.getAsLong()));
        return t.finish();
    }

    @Override
    public synchronized void drop(Segment segment) {
        dropOrphan(segment.id());
    }

    @Override
    public synchronized void dropOrphan(String id) {
        rows.remove(id);
        written.remove(id);
        dropped.add(id);
    }

    @Override
    public synchronized Map<String, Instant> listSegments() {
        return new HashMap<>(written);
    }

    synchronized Set<String> held() {
        return new TreeSet<>(rows.keySet());
    }
}
