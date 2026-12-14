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
import java.util.TreeSet;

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

    /**
     * Cuts at the newest version old enough, then deletes. The cut is an entry of the log first (op {@code sweep}), so no undo can restore
     * a segment the sweep is about to delete; the rows go after, and a sweep that stopped between the two is finished by the next one: what
     * is deleted is always the segments the store holds and the log knows, less those a kept version lists, so a repeat is harmless.
     */
    public static Result run(SegmentLog log, SegmentStore store, Duration retention, boolean dryRun) throws IOException {
        List<LogEntry> entries = log.entries();
        long cutoff = log.now() - retention.toMillis();
        long cut = -1;
        for (LogEntry e : entries) {
            if (e.at() <= cutoff) {
                cut = e.version();
            }
        }
        long before = log.sweptThrough();
        if (cut > before && !dryRun) {
            log.recordSweep(cut);
        }
        long at = Math.max(cut, before);
        entries = log.entries();                                 // after the cut: what a commit added up to here is kept and known
        Set<String> known = new HashSet<>();
        entries.forEach(e -> e.added().forEach(s -> known.add(s.id())));
        List<String> dropped = new ArrayList<>();
        if (at >= 0) {
            Set<String> keep = new HashSet<>(log.snapshot(at).liveIds());
            for (int i = (int) at + 1; i < entries.size(); i++) {
                entries.get(i).added().forEach(s -> keep.add(s.id()));
            }
            Map<String, Instant> listed = store.listSegments();
            for (String id : new TreeSet<>(listed.keySet())) {
                if (known.contains(id) && !keep.contains(id)) {
                    dropped.add(id);
                    if (!dryRun) {
                        store.drop(log.segment(id));
                    }
                }
            }
        }
        List<String> orphans = new ArrayList<>();
        for (Map.Entry<String, Instant> e : store.listSegments().entrySet()) {
            if (!known.contains(e.getKey()) && e.getValue().toEpochMilli() <= cutoff) {
                orphans.add(e.getKey());
                if (!dryRun) {
                    store.dropOrphan(e.getKey());
                }
            }
        }
        return new Result(at, dropped, orphans);
    }
}
