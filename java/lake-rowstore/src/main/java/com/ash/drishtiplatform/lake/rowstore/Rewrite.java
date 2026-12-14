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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Compact, relayout and sort for a database store, as one replace commit of one date: the date's small segments are written again as
 * fewer, larger ones (or, sorted, as one per partition and slice), and the log swaps them in one entry. The answers do not change: the
 * same rows are read before and after. It commits only when no entry touched the date meanwhile; otherwise what it wrote is dropped and
 * nothing changes (run it again). The old segments stay until the sweep.
 */
public final class Rewrite {

    /** {@code targetBytes}: the size a compacted segment is packed up to; {@code sorted}: one sorted segment per partition and slice. */
    public record Plan(long targetBytes, boolean sorted) {}

    /** The version committed (-1 when there was nothing to do, or the date changed meanwhile), and the segments taken out and put in. */
    public record Result(long version, int segmentsIn, int segmentsOut) {}

    private Rewrite() {
    }

    public static Result run(SegmentLog log, SegmentStore store, LocalDate date, Plan plan) throws IOException {
        long base = log.head();
        Snapshot snap = log.snapshot(base);
        Map<List<Object>, List<Segment>> groups = new LinkedHashMap<>();
        for (Segment s : snap.segments(date)) {
            groups.computeIfAbsent(List.of(String.valueOf(s.partition()), String.valueOf(s.slice())), k -> new ArrayList<>()).add(s);
        }
        List<String> removed = new ArrayList<>();
        List<Segment> added = new ArrayList<>();
        try {
            for (List<Segment> group : groups.values()) {
                for (List<Segment> run : plan.sorted() ? List.of(group) : runs(group, plan.targetBytes())) {
                    if (run.size() < 2 && !plan.sorted()) {
                        continue;
                    }
                    Segment made = store.rewrite(SegmentPlan.newId(date), run, l -> true, plan.sorted());
                    run.forEach(s -> removed.add(s.id()));
                    if (made != null) {
                        added.add(made);
                    }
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
