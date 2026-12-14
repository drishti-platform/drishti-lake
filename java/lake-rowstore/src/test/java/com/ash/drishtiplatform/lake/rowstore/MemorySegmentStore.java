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

/** The rows of a database store, in memory, for the log's tests: segments with rows (an id and a load id), and what a reader following a version reads. */
final class MemorySegmentStore implements SegmentStore {

    record Row(String id, String load) {}

    final Map<String, List<Row>> rows = new LinkedHashMap<>();
    final Map<String, Instant> written = new HashMap<>();
    final Set<String> dropped = new HashSet<>();
    private final LongSupplier clock;

    MemorySegmentStore(LongSupplier clock) {
        this.clock = clock;
    }

    /** Writes a segment of {@code date}: each row is {@code id@load} ({@code id} alone: no load id). */
    synchronized Segment write(LocalDate date, String[] partition, Map<String, String> slice, String... rowSpecs) {
        SegmentPlan.Tally t = new SegmentPlan.Tally(date, partition, slice);
        List<Row> list = new ArrayList<>();
        for (String spec : rowSpecs) {
            String[] p = spec.split("@");
            Row r = new Row(p[0], p.length > 1 ? p[1] : null);
            list.add(r);
            t.add(r.load(), 10);
        }
        rows.put(t.id(), list);
        written.put(t.id(), Instant.ofEpochMilli(clock.getAsLong()));
        return t.finish();
    }

    Segment write(LocalDate date, String... rowSpecs) {
        return write(date, new String[0], Map.of(), rowSpecs);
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
    public synchronized Segment rewrite(String newId, List<Segment> from, Predicate<String> keepLoad, boolean sorted) {
        List<Row> kept = new ArrayList<>();
        for (Segment s : from) {
            for (Row r : rows.get(s.id())) {
                if (keepLoad.test(r.load() == null ? "" : r.load())) {
                    kept.add(r);
                }
            }
        }
        if (kept.isEmpty()) {
            return null;
        }
        if (sorted) {
            kept.sort(Comparator.comparing(Row::id));
        }
        Segment first = from.get(0);
        SegmentPlan.Tally t = new SegmentPlan.Tally(first.date(), first.partition().toArray(new String[0]), first.slice());
        kept.forEach(r -> t.add(r.load(), 10));
        rows.put(t.id(), kept);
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
