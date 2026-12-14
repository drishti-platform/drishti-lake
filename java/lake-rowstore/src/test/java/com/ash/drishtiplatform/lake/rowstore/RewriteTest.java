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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Compact, relayout and sort as one replace commit: the answers do not change; a date that changed meanwhile is left as it is. */
class RewriteTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final Map<String, String> COLUMNS = Map.of("id", "string");

    final AtomicLong clock = new AtomicLong(1_000_000);
    final MemoryLogBackend backend = new MemoryLogBackend();
    final MemorySegmentStore store = new MemorySegmentStore(clock::get);
    final SegmentLog log = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));

    void append(String load, Segment s) throws IOException {
        log.commit(new SegmentLog.Commit("append", D1, List.of(load), null, List.of(s), Map.of(), false, -1, COLUMNS, Map.of()));
    }

    @Test
    void compactPacksSmallSegmentsIntoFewerAndTheAnswersAreTheSame() throws IOException {
        append("L1", store.write(D1, "e@L1", "b@L1"));
        append("L2", store.write(D1, "d@L2"));
        append("L3", store.write(D1, "a@L3", "c@L3"));
        List<String> before = store.read(log.latest());
        Rewrite.Result r = Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));
        assertEquals(3, r.segmentsIn());
        assertEquals(1, r.segmentsOut());
        assertEquals(3, r.version());
        assertEquals(1, log.latest().segments(D1).size());
        assertEquals(before, store.read(log.latest()), "the same rows");
        assertEquals(before, store.read(log.snapshot(2)), "the version before still reads its segments (they stay until the sweep)");
        assertEquals(5, log.latest().rows(D1));
        assertEquals(Map.of("L1", 2L, "L2", 1L, "L3", 2L), log.latest().segments(D1).get(0).loadRows(), "undo by load still finds its rows");
    }

    @Test
    void compactKeepsPartitionsApartAndPacksToTheTarget() throws IOException {
        append("L1", store.write(D1, new String[] {"EUR"}, Map.of(), "a@L1"));
        append("L1", store.write(D1, new String[] {"EUR"}, Map.of(), "c@L1"));
        append("L1", store.write(D1, new String[] {"USD"}, Map.of(), "b@L1"));
        Rewrite.Result r = Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));
        assertEquals(2, r.segmentsIn(), "the two EUR segments next to each other joined; USD had no partner");
        assertEquals(1, r.segmentsOut());
        assertEquals(List.of("a", "b", "c"), store.read(log.latest()));
        append("L2", store.write(D1, new String[] {"EUR"}, Map.of(), "d@L2"));
        Rewrite.Result small = Rewrite.run(log, store, D1, new Rewrite.Plan(10, false));
        assertEquals(-1, small.version(), "segments of 10 bytes or more are not packed together under a 10 byte target");
    }

    @Test
    void sortWritesOneSortedSegmentPerPartitionAndSlice() throws IOException {
        append("L1", store.write(D1, "c@L1", "a@L1"));
        append("L2", store.write(D1, "b@L2"));
        Rewrite.run(log, store, D1, new Rewrite.Plan(1000, true));
        Segment only = log.latest().segments(D1).get(0);
        assertEquals(1, log.latest().segments(D1).size());
        assertEquals(List.of("a", "b", "c"), store.rows.get(only.id()).stream().map(MemorySegmentStore.Row::id).toList(), "in id order inside the segment");
    }

    @Test
    void aDateThatChangedMeanwhileIsLeftAsItIsAndWhatWasWrittenIsDropped() throws IOException {
        append("L1", store.write(D1, "a@L1"));
        append("L2", store.write(D1, "b@L2"));
        // another writer commits to the date between the rewrite's read of the log and its commit: the store's rewrite is that moment
        SegmentStore racing = new SegmentStore() {
            @Override
            public List<Segment> rewrite(java.util.function.Supplier<String> ids, List<Segment> from, java.util.function.Predicate<String> keep, boolean sorted,
                    long target, java.util.function.BiPredicate<String, Long> keepRow) {
                List<Segment> made = store.rewrite(ids, from, keep, sorted, target, keepRow);
                try {
                    new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10))
                            .commit(new SegmentLog.Commit("append", D1, List.of("L9"), null, List.of(store.write(D1, "x@L9")), Map.of(), false, -1, COLUMNS, Map.of()));
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
                return made;
            }

            @Override
            public void drop(Segment s) {
                store.drop(s);
            }

            @Override
            public void dropOrphan(String id) {
                store.dropOrphan(id);
            }

            @Override
            public Map<String, java.time.Instant> listSegments() {
                return store.listSegments();
            }
        };
        Rewrite.Result r = Rewrite.run(log, racing, D1, new Rewrite.Plan(1000, false));
        assertEquals(-1, r.version());
        assertEquals(List.of("a", "b", "x"), store.read(log.latest()), "the other writer's rows stand and nothing was swapped");
        assertEquals(3, log.latest().segments(D1).size());
        assertTrue(store.dropped.size() >= 1, "the segment the rewrite wrote was dropped");
    }
}
