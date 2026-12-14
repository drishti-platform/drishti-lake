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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The sweep of a database store (Delta's vacuum): the rows of segments no kept version lists are deleted, and so are the rows of segments
 * a load wrote and never committed once they are older than the retention. The versions kept are the one in effect at the cut (the
 * newest committed at or before now minus the retention) and every later one: time travel reaches back the retention. A segment a kept
 * version lists is never deleted, however long ago it was added. The retention is the one setting {@code lake maintain} gives every store.
 */
public final class Sweep {

    /** The version the sweep cut at (-1: nothing old enough to cut), the segments whose rows it deleted, the unlisted ones it deleted. */
    public record Result(long cut, List<String> dropped, List<String> orphans) {}

    private Sweep() {
    }

    public static Result run(SegmentLog log, SegmentStore store, Duration retention, boolean dryRun) throws IOException {
        List<LogEntry> entries = log.entries();
        long cutoff = log.now() - retention.toMillis();
        long cut = -1;
        for (LogEntry e : entries) {
            if (e.at() <= cutoff) {
                cut = e.version();
            }
        }
        long before = log.backend().sweptThrough();
        List<String> dropped = new ArrayList<>();
        if (cut > before) {
            Set<String> keep = new HashSet<>(log.snapshot(cut).liveIds());
            for (int i = (int) cut + 1; i < entries.size(); i++) {
                entries.get(i).added().forEach(s -> keep.add(s.id()));
            }
            Set<String> candidates = new HashSet<>();
            if (before >= 0) {
                candidates.addAll(log.snapshot(before).liveIds());
            }
            for (int i = (int) Math.max(0, before + 1); i <= cut; i++) {
                entries.get(i).added().forEach(s -> candidates.add(s.id()));
            }
            candidates.removeAll(keep);
            for (String id : new java.util.TreeSet<>(candidates)) {
                dropped.add(id);
                if (!dryRun) {
                    store.drop(log.segment(id));
                }
            }
            if (!dryRun) {
                log.backend().sweptThrough(cut);
            }
        }
        List<String> orphans = new ArrayList<>();
        Set<String> known = log.knownIds();
        for (Map.Entry<String, Instant> e : store.listSegments().entrySet()) {
            if (!known.contains(e.getKey()) && e.getValue().toEpochMilli() <= cutoff) {
                orphans.add(e.getKey());
                if (!dryRun) {
                    store.dropOrphan(e.getKey());
                }
            }
        }
        return new Result(cut > before ? cut : before, dropped, orphans);
    }
}
