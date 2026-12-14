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

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Compact, relayout and sort for a database store, as one replace commit of one date: the date's small segments are written again as
 * fewer, larger ones (or, sorted, as sorted runs of the target size), and the log swaps them in one entry. The answers do not change: the
 * same rows are read before and after. It commits only when no entry touched the date meanwhile; otherwise what it wrote is dropped and
 * nothing changes (run it again). The old segments stay until the sweep.
 */
public final class Rewrite {

    /**
     * {@code targetBytes}: the size a segment is packed or cut at; {@code sorted}: each run of adjacent segments of one partition and slice
     * becomes sorted segments. A run is only ever formed from segments next to each other in the date's order (the newest copy of an id
     * keeps winning), and its output takes the newest rank of the run.
     */
    public record Plan(long targetBytes, boolean sorted) {}

    /** The version committed (-1 when there was nothing to do, or the date changed meanwhile), and the segments taken out and put in. */
    public record Result(long version, int segmentsIn, int segmentsOut) {}

    private Rewrite() {
    }

    public static Result run(SegmentLog log, SegmentStore store, LocalDate date, Plan plan) throws IOException {
        return run(log, store, date, plan, java.util.Map.of());
    }

    /**
     * As {@link #run(SegmentLog, SegmentStore, LocalDate, Plan)}, leaving out the rows of {@code dropped} (by segment id and row ordinal):
     * a relayout drops the older copies of an id as it sorts the date.
     */
    public static Result run(SegmentLog log, SegmentStore store, LocalDate date, Plan plan, java.util.Map<String, java.util.Set<Long>> dropped) throws IOException {
        long base = log.head();
        Snapshot snap = log.snapshot(base);
        List<List<Segment>> chains = new ArrayList<>();           // the date's segments in order, cut where the partition or slice changes
        List<Object> key = null;
        for (Segment s : snap.segments(date)) {
            List<Object> k = List.of(String.valueOf(s.partition()), String.valueOf(s.slice()));
            if (!k.equals(key)) {
                chains.add(new ArrayList<>());
                key = k;
            }
            chains.get(chains.size() - 1).add(s);
        }
        List<String> removed = new ArrayList<>();
        List<Segment> added = new ArrayList<>();
        try {
            for (List<Segment> chain : chains) {
                for (List<Segment> run : plan.sorted() ? List.of(chain) : runs(chain, plan.targetBytes())) {
                    if (run.size() < 2 && !plan.sorted()) {
                        continue;
                    }
                    long rank = run.stream().mapToLong(Segment::rank).max().orElse(0);
                    List<Segment> made = store.rewrite(() -> SegmentPlan.newId(date), run, l -> true, plan.sorted(), plan.targetBytes(),
                            (seg, row) -> !dropped.getOrDefault(seg, java.util.Set.of()).contains(row));
                    run.forEach(s -> removed.add(s.id()));
                    made.forEach(m -> added.add(m.withRank(rank)));
                }
            }
            if (removed.isEmpty()) {
                return new Result(-1, 0, 0);
            }
            if (log.commitRewrite(date, base, removed, added)) {
                return new Result(log.head(), removed.size(), added.size());
            }
        } catch (IOException | RuntimeException e) {
            drop(store, added);
            throw e;
        }
        drop(store, added);                                      // the date changed meanwhile: nothing was committed
        return new Result(-1, 0, 0);
    }

    /**
     * Writes the date's segments that hold rows of {@code dropped} (the rows to remove, by segment id and row ordinal) again without them,
     * each in place of the one it replaces (same rank, so the newest copy of an id keeps winning), in one commit: a reader sees the date
     * before or after, never half. Returns the version committed (-1 when nothing was dropped, or when the date changed meanwhile: nothing
     * was committed, run it again). The segments replaced stay until the sweep.
     */
    public static Result dropRows(SegmentLog log, SegmentStore store, LocalDate date, java.util.Map<String, java.util.Set<Long>> dropped) throws IOException {
        long base = log.head();
        Snapshot snap = log.snapshot(base);
        List<String> removed = new ArrayList<>();
        List<Segment> added = new ArrayList<>();
        try {
            for (Segment s : snap.segments(date)) {
                java.util.Set<Long> rows = dropped.get(s.id());
                if (rows == null || rows.isEmpty()) {
                    continue;
                }
                List<Segment> made = store.rewrite(() -> SegmentPlan.newId(date), List.of(s), l -> true, false, Long.MAX_VALUE, (seg, row) -> !rows.contains(row));
                removed.add(s.id());
                made.forEach(m -> added.add(m.withRank(s.rank())));
            }
            if (removed.isEmpty()) {
                return new Result(-1, 0, 0);
            }
            if (log.commitRewrite(date, base, removed, added)) {
                return new Result(log.head(), removed.size(), added.size());
            }
        } catch (IOException | RuntimeException e) {
            drop(store, added);
            throw e;
        }
        drop(store, added);
        return new Result(-1, 0, 0);
    }

    /** The group's segments in order, packed into runs of at most {@code target} bytes (a segment larger than it is a run of its own). */
    private static List<List<Segment>> runs(List<Segment> group, long target) {
        List<List<Segment>> out = new ArrayList<>();
        List<Segment> run = new ArrayList<>();
        long bytes = 0;
        for (Segment s : group) {
            if (!run.isEmpty() && bytes + s.bytes() > target) {
                out.add(run);
                run = new ArrayList<>();
                bytes = 0;
            }
            run.add(s);
            bytes += s.bytes();
        }
        if (!run.isEmpty()) {
            out.add(run);
        }
        return out;
    }

    private static void drop(SegmentStore store, List<Segment> made) throws IOException {
        for (Segment s : made) {
            store.drop(s);
        }
    }
}
