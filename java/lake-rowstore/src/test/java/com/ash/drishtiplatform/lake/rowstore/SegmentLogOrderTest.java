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
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.ash.drishtiplatform.lake.spi.TableWriter.LostReplace;
import java.io.IOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Readers' order and slices, as Delta and the files store have them: of an id held by two segments the newest copy wins, whatever undo,
 * rewrite or compact did to the segments since; and a segment's slice is what its rows have in common, whatever the load declared.
 */
class SegmentLogOrderTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final Map<String, String> COLUMNS = Map.of("id", "string");
    static final Map<String, String> A = Map.of("desk", "A");
    static final Map<String, String> B = Map.of("desk", "B");

    final AtomicLong clock = new AtomicLong(1_000_000);
    final MemoryLogBackend backend = new MemoryLogBackend();
    final MemorySegmentStore store = new MemorySegmentStore(clock::get);
    final SegmentLog log = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));

    long append(String load, Segment... segs) throws IOException {
        return log.commit(new SegmentLog.Commit("append", D1, List.of(load), null, List.of(segs), Map.of(), false, -1, COLUMNS, Map.of()));
    }

    long replace(String load, Map<String, String> slice, long base, Segment... segs) throws IOException {
        return log.commit(new SegmentLog.Commit("replace", D1, List.of(load), null, List.of(segs), slice, false, base, COLUMNS, Map.of()));
    }

    List<String> newest() throws IOException {
        return store.readNewest(log.latest());
    }

    @Test
    void aDuplicateIdAcrossSegmentsTakesTheNewestCopyAndTheRankFollowsTheEntry() throws IOException {
        append("L1", store.write(D1, "x@L1"));
        append("L2", store.write(D1, "x@L2"), store.write(D1, "y@L2"));
        assertEquals(List.of("x@L2", "y@L2"), newest());
        List<Segment> segs = log.latest().segments(D1);
        assertEquals(0, segs.get(0).rank());
        assertEquals(Segment.STEP, segs.get(1).rank());
        assertEquals(Segment.STEP + 1, segs.get(2).rank(), "the index in 'added' breaks the tie inside one entry");
    }

    @Test
    void anUndoThatRestoresSegmentsPutsThemBackWhereTheyWereNotLast() throws IOException {
        replace("L1", Map.of(), -1, store.write(D1, "x@L1"));
        replace("L2", Map.of(), 0, store.write(D1, "z@L2"));
        append("L3", store.write(D1, "x@L3"));
        log.undo("L2", false, store);
        assertEquals(List.of("x@L3"), newest(), "L1's restored copy is older than L3's append, as in Delta and the files store");
        assertEquals(0, log.latest().segments(D1).get(0).rank(), "the restored segment kept its rank");
    }

    @Test
    void aMixedUndoLeavesTheRemainderWhereTheSegmentStood() throws IOException {
        append("L1", store.write(D1, "x@L1", "y@L2"));
        append("L3", store.write(D1, "x@L3"));
        log.undo("L2", false, store);
        assertEquals(List.of("x@L3"), newest(), "the remainder of the first segment is still older than L3's append");
        assertEquals(List.of("x", "x"), store.readInOrder(log.latest()));
        assertEquals(0, log.latest().segments(D1).get(0).rank());
    }

    @Test
    void compactJoinsOnlySegmentsNextToEachOtherAndTheNewestCopyStillWins() throws IOException {
        append("L1", store.write(D1, new String[] {"EUR"}, Map.of(), "x@L1"));
        append("L2", store.write(D1, new String[] {"USD"}, Map.of(), "x@L2"));
        append("L3", store.write(D1, new String[] {"EUR"}, Map.of(), "z@L3"));
        assertEquals(List.of("x@L2", "z@L3"), newest());
        Rewrite.Result none = Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));
        assertEquals(-1, none.version(), "the two EUR segments are not next to each other: nothing is joined across USD");
        assertEquals(List.of("x@L2", "z@L3"), newest());
        append("L4", store.write(D1, new String[] {"EUR"}, Map.of(), "y@L4"));
        Rewrite.Result r = Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));
        assertEquals(2, r.segmentsIn(), "L3 and L4 are EUR and next to each other");
        assertEquals(1, r.segmentsOut());
        assertEquals(List.of("x@L2", "y@L4", "z@L3"), newest());
        assertEquals(3, log.latest().segments(D1).size());
    }

    @Test
    void compactOfNeighboursKeepsTheirOrderAgainstLaterAndEarlierSegments() throws IOException {
        append("L1", store.write(D1, "x@L1"));
        append("L2", store.write(D1, "x@L2"));
        append("L3", store.write(D1, "x@L3"));
        // a target that fits two of them (10 bytes each) but not three: the first two join, the third is left alone
        Rewrite.Result r = Rewrite.run(log, store, D1, new Rewrite.Plan(25, false));
        assertEquals(2, r.segmentsIn());
        assertEquals(1, r.segmentsOut());
        assertEquals(List.of("x", "x", "x"), store.readInOrder(log.latest()));
        assertEquals(List.of("x@L3"), newest());
    }

    @Test
    void aRewriteOutputTakesTheNewestRankOfItsRunAndIsTiedOnlyToItsOwnSiblings() throws IOException {
        append("L1", store.write(D1, "x@L1"));
        append("L2", store.write(D1, "x@L2"));
        append("L3", store.write(D1, "x@L3"));
        Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));
        assertEquals(1, log.latest().segments(D1).size());
        assertEquals(2 * Segment.STEP, log.latest().segments(D1).get(0).rank(), "the newest rank of the run");
        append("L4", store.write(D1, "x@L4"));
        assertEquals(List.of("x@L4"), newest());
        assertEquals(List.of("x", "x", "x", "x"), store.readInOrder(log.latest()));
        log.undo("L4", false, store);
        assertEquals(List.of("x@L3"), newest(), "after the compact the rows of the run are in their order inside it");
    }

    @Test
    void sortedRunsStayInTheirPlaceAmongTheOtherSegments() throws IOException {
        append("L1", store.write(D1, "x@L1", "a@L1"));
        append("L2", store.write(D1, "x@L2"));
        Rewrite.run(log, store, D1, new Rewrite.Plan(1000, true));
        assertEquals(List.of("a@L1", "x@L2"), newest());
        append("L3", store.write(D1, "x@L3"));
        assertEquals(List.of("a@L1", "x@L3"), newest());
    }

    @Test
    void sortedRewriteCutsAtTheTargetSize() throws IOException {
        append("L1", store.write(D1, "d@L1", "b@L1", "c@L1", "a@L1"));
        Rewrite.Result r = Rewrite.run(log, store, D1, new Rewrite.Plan(20, true));
        assertEquals(1, r.segmentsIn());
        assertEquals(2, r.segmentsOut(), "four rows of 10 bytes cut at 20 bytes");
        assertEquals(List.of("a", "b", "c", "d"), store.readInOrder(log.latest()));
        assertEquals(List.of(0L, 0L), log.latest().segments(D1).stream().map(Segment::rank).toList(), "siblings tie; 'added' orders them");
    }

    @Test
    void aSegmentWrittenWithoutASliceButConstantInTheColumnIsTakenOutByThatSlicesReplace() throws IOException {
        Segment old = store.write(D1, "a1@L1|desk=A", "a2@L1|desk=A");      // written before the table was shared: no slice declared
        assertEquals(A, old.slice(), "the tally records the values the rows have in common");
        append("L1", old);
        append("L2", store.write(D1, "b1@L2|desk=B"));
        Segment mixed = store.write(D1, "m1@L3|desk=A", "m2@L3|desk=B");
        assertEquals(Map.of(), mixed.slice(), "a mixed segment is in no slice");
        append("L3", mixed);
        replace("L4", A, log.head(), store.write(D1, "a3@L4|desk=A"));
        assertEquals(List.of("a3", "b1", "m1", "m2"), store.read(log.latest()), "desk A's old segment went; the mixed one is another slice's");
    }

    @Test
    void aSlicedReplaceIsLostToAnUnslicedLoadOfThatSliceOnly() throws IOException {
        append("L1", store.write(D1, "a0@L1|desk=A"));
        long base = log.head();
        append("L9", store.write(D1, "b1@L9|desk=B"));
        replace("L2", A, base, store.write(D1, "a1@L2|desk=A"));         // desk B's append is not desk A's
        long again = log.head();
        append("L8", store.write(D1, "a9@L8|desk=A"));                    // no slice declared by that load, but constant desk=A
        assertThrows(LostReplace.class, () -> replace("L3", A, again, store.write(D1, "a2@L3|desk=A")));
        assertEquals(List.of("a1", "a9", "b1"), store.read(log.latest()));
    }

    @Test
    void theTallyKeepsOnlyTheValuesEveryRowShares() {
        SegmentPlan.Tally t = new SegmentPlan.Tally(D1, new String[0]);
        t.add("L1", 5, Map.of("desk", "A", "book", "1"));
        t.add("L1", 5, Map.of("desk", "A", "book", "2"));
        t.add(null, 5, Map.of("desk", "A"));
        Segment s = t.finish();
        assertEquals(A, s.slice());
        assertEquals(3, s.rows());
        assertEquals(Map.of("L1", 2L), s.loadRows());
        assertEquals(Map.of(), new SegmentPlan.Tally(D1, new String[0]).finish().slice());
    }
}
