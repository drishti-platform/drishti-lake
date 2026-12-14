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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The sweep: dead segments go only past the retention, a kept version's segments never go, a load that never committed is cleaned up late. */
class SweepTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final Duration DAY = Duration.ofDays(1);
    static final Map<String, String> COLUMNS = Map.of("id", "string");

    final AtomicLong clock = new AtomicLong(10 * DAY.toMillis());
    final MemoryLogBackend backend = new MemoryLogBackend();
    final MemorySegmentStore store = new MemorySegmentStore(clock::get);
    final SegmentLog log = new SegmentLog("risk/trade", backend, clock::get);

    long replace(String load, long base, Segment... segs) throws IOException {
        return log.commit(new SegmentLog.Commit("replace", D1, List.of(load), null, List.of(segs), Map.of(), false, base, COLUMNS, Map.of()));
    }

    void later(Duration d) {
        clock.addAndGet(d.toMillis());
    }

    @Test
    void aDeadSegmentGoesOnlyOncePastTheRetentionAndAKeptVersionNeverLosesRows() throws IOException {
        Segment a = store.write(D1, "a@L1");
        replace("L1", -1, a);                                // v0 at day 10
        later(DAY);
        Segment b = store.write(D1, "b@L2");
        replace("L2", 0, b);                                 // v1 at day 11: a is dead from here
        later(Duration.ofHours(12));                         // day 11.5: v0 is 1.5 days old, v1 is 12 hours old
        Sweep.Result young = Sweep.run(log, store, Duration.ofDays(3), false);
        assertEquals(-1, young.cut(), "nothing is three days old");
        assertEquals(List.of(), young.dropped());
        assertTrue(store.held().contains(a.id()));

        Sweep.Result dry = Sweep.run(log, store, Duration.ofHours(24), true);
        assertEquals(List.of(), dry.dropped(), "the cut is v0, which lists a: nothing is dead yet");
        assertEquals(-1, log.sweptThrough(), "a dry run records nothing");

        later(DAY);                                          // day 12.5: v1 is 1.5 days old, so v1 is in effect at the cut
        Sweep.Result done = Sweep.run(log, store, Duration.ofHours(24), false);
        assertEquals(1, done.cut());
        assertEquals(List.of(a.id()), done.dropped(), "a is listed by no kept version");
        assertFalse(store.held().contains(a.id()));
        assertTrue(store.held().contains(b.id()), "the live segment stays");
        assertEquals(List.of("b"), store.read(log.latest()));
        assertEquals(List.of(1L, 2L), log.versions().stream().map(v -> v.version()).toList(), "time travel starts at the cut; the sweep is an entry of its own");
        assertThrows(IOException.class, () -> log.snapshot(0), "version 0 is no longer held");
        assertEquals(List.of("b"), store.read(log.snapshot(1)));
        assertEquals(List.of(), Sweep.run(log, store, Duration.ofHours(24), false).dropped(), "a second sweep finds nothing");
    }

    @Test
    void aSegmentAKeptVersionListsNeverGoEvenWhenAnOlderVersionDroppedIt() throws IOException {
        Segment a = store.write(D1, "a@L1");
        replace("L1", -1, a);                                // v0
        later(DAY);
        replace("L2", 0, store.write(D1, "b@L2"));           // v1: a dead
        later(DAY);
        log.undo("L2", false, store);                        // v2: a is back (restored), b dead
        later(DAY);
        Sweep.Result r = Sweep.run(log, store, Duration.ofHours(1), false);
        assertEquals(2, r.cut());
        assertFalse(r.dropped().contains(a.id()), "a is live in the kept version");
        assertEquals(1, r.dropped().size(), "only b went");
        assertEquals(List.of("a"), store.read(log.latest()));
    }

    @Test
    void aSegmentOfALoadThatNeverCommittedGoesOnlyOncePastTheRetention() throws IOException {
        replace("L1", -1, store.write(D1, "a@L1"));
        Segment orphan = store.write(D1, "z@L9");            // written, never listed: its load stopped before its commit
        later(Duration.ofHours(2));
        Sweep.Result young = Sweep.run(log, store, Duration.ofHours(24), false);
        assertEquals(List.of(), young.orphans(), "a load may still be running");
        assertTrue(store.held().contains(orphan.id()));
        later(DAY);
        Sweep.Result old = Sweep.run(log, store, Duration.ofHours(24), false);
        assertEquals(List.of(orphan.id()), old.orphans());
        assertFalse(store.held().contains(orphan.id()));
        assertEquals(List.of("a"), store.read(log.latest()));
    }

    @Test
    void anUndoOfALoadWhoseReplacedRowsTheSweepRemovedIsRefused() throws IOException {
        Segment a = store.write(D1, "a@L1");
        replace("L1", -1, a);                                // v0
        later(DAY);
        replace("L2", 0, store.write(D1, "b@L2"));           // v1: a dead
        later(DAY);
        log.commit(new SegmentLog.Commit("append", D1, List.of("L3"), null, List.of(store.write(D1, "c@L3")), Map.of(), false, -1, COLUMNS, Map.of()));    // v2
        later(DAY);
        Sweep.Result r = Sweep.run(log, store, Duration.ofHours(1), false);
        assertEquals(2, r.cut());
        assertEquals(List.of(a.id()), r.dropped());
        IOException refused = assertThrows(IOException.class, () -> log.undo("L2", false, store));
        assertTrue(refused.getMessage().contains("no longer held"), refused.getMessage());
        assertEquals(List.of("b", "c"), store.read(log.latest()), "nothing changed");
        assertEquals("sweep", log.entries().get(3).op(), "the cut is an entry of the log");
        assertEquals(2, log.entries().get(3).cut());
    }

    @Test
    void aSweepThatStoppedBetweenItsEntryAndTheDropsIsFinishedByTheNextAndNoUndoRestoresWhatIsDue() throws IOException {
        Segment a = store.write(D1, "a@L1");
        replace("L1", -1, a);
        later(DAY);
        replace("L2", 0, store.write(D1, "b@L2"));
        later(DAY);
        boolean[] fail = {true};
        SegmentStore flaky = new SegmentStore() {
            @Override
            public List<Segment> rewrite(java.util.function.Supplier<String> ids, List<Segment> from, java.util.function.Predicate<String> keep, boolean sorted,
                    long target, java.util.function.BiPredicate<String, Long> keepRow) {
                return store.rewrite(ids, from, keep, sorted, target, keepRow);
            }

            @Override
            public void drop(Segment s) {
                if (fail[0]) {
                    throw new IllegalStateException("the database went away");
                }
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
        assertThrows(IllegalStateException.class, () -> Sweep.run(log, flaky, Duration.ofHours(1), false));
        assertEquals(1, log.sweptThrough(), "the cut was recorded first");
        assertTrue(store.held().contains(a.id()), "the rows were not dropped yet");
        assertThrows(IOException.class, () -> log.undo("L2", false, store), "an undo cannot restore a segment the sweep is about to drop");
        fail[0] = false;
        Sweep.Result done = Sweep.run(log, flaky, Duration.ofHours(1), false);
        assertEquals(List.of(a.id()), done.dropped(), "listed, known and kept by no version");
        assertFalse(store.held().contains(a.id()));
        assertEquals(List.of("b"), store.read(log.latest()));
        assertEquals(List.of(), Sweep.run(log, flaky, Duration.ofHours(1), false).dropped(), "a repeat finds nothing");
    }

    @Test
    void aSegmentAnotherWriterAddedWhileTheSweepRanIsNeverDropped() throws IOException {
        Segment a = store.write(D1, "a@L1");
        replace("L1", -1, a);
        later(DAY);
        replace("L2", 0, store.write(D1, "b@L2"));
        later(DAY);
        Segment late = store.write(D1, "c@L3");
        log.commit(new SegmentLog.Commit("append", D1, List.of("L3"), null, List.of(late), Map.of(), false, -1, COLUMNS, Map.of()));
        Sweep.run(log, store, Duration.ofHours(1), false);
        assertTrue(store.held().contains(late.id()), "added after the cut: kept");
        assertEquals(List.of("b", "c"), store.read(log.latest()));
    }
}
