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

import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.DateChange;
import com.ash.drishtiplatform.lake.spi.TableWriter.LostReplace;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** The segment log on the memory backend: commits, the optimistic replace, concurrent appends, undo, delete, time travel, batch-once. */
class SegmentLogTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final LocalDate D2 = LocalDate.of(2026, 12, 2);
    static final Map<String, String> COLUMNS = new LinkedHashMap<>(Map.of("id", "string"));

    final AtomicLong clock = new AtomicLong(1_000_000);
    final MemoryLogBackend backend = new MemoryLogBackend();
    final MemorySegmentStore store = new MemorySegmentStore(clock::get);
    final SegmentLog log = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));

    SegmentLog.Commit replace(LocalDate d, String load, long base, Segment... segs) {
        return new SegmentLog.Commit("replace", d, List.of(load), null, List.of(segs), Map.of(), false, base, COLUMNS, Map.of());
    }

    SegmentLog.Commit append(LocalDate d, String load, String batch, Segment... segs) {
        return new SegmentLog.Commit("append", d, List.of(load), batch, List.of(segs), Map.of(), false, -1, COLUMNS, Map.of());
    }

    @Test
    void aReplaceTakesTheDatesEarlierSegmentsOutInOneCommitAndAnOlderVersionStillReadsThem() throws IOException {
        long v0 = log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1", "b@L1")));
        long v1 = log.commit(replace(D1, "L2", v0, store.write(D1, "c@L2")));
        assertEquals(0, v0);
        assertEquals(1, v1);
        assertEquals(List.of("c"), store.read(log.latest()));
        assertEquals(List.of("a", "b"), store.read(log.snapshot(v0)), "time travel to the version before");
        assertEquals(Map.of(D1, 1L), log.dates());
        assertEquals(COLUMNS, log.latest().columns());
    }

    @Test
    void aCommitAddsItsColumnsToTheTablesAndNeverTakesOneAway() throws IOException {
        Map<String, String> early = new LinkedHashMap<>(Map.of("id", "string"));
        Map<String, String> wider = new LinkedHashMap<>(early);
        wider.put("y", "double");
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        log.commit(new SegmentLog.Commit("append", D2, List.of("L2"), null, List.of(store.write(D2, "b@L2")), Map.of(), false, -1, wider, Map.of()));
        log.commit(new SegmentLog.Commit("append", D1, List.of("L3"), null, List.of(store.write(D1, "c@L3")), Map.of(), false, -1, early, Map.of()));
        assertEquals(wider, log.latest().columns(), "a writer that began with the earlier columns did not remove y");
    }

    @Test
    void anAppendAddsToTheDate() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        log.commit(append(D1, "L2", null, store.write(D1, "b@L2")));
        assertEquals(List.of("a", "b"), store.read(log.latest()));
        assertEquals(2, log.latest().segments(D1).size());
    }

    @Test
    void aReplaceThatLostToAnotherWriterCommitsNothingAndTheOtherRowsStand() throws IOException {
        long base = log.head();                              // the load began on an empty table
        SegmentLog other = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));
        other.commit(append(D1, "L9", null, store.write(D1, "x@L9")));
        Segment mine = store.write(D1, "m@L1");
        LostReplace lost = assertThrows(LostReplace.class, () -> log.commit(replace(D1, "L1", base, mine)));
        assertTrue(lost.getMessage().contains("risk/trade") && lost.getMessage().contains(D1.toString()));
        assertEquals(List.of("x"), store.read(log.latest()));
        assertEquals(0, log.head(), "nothing of the lost replace was committed");
    }

    @Test
    void aReplaceOfAnotherDateIsNotLost() throws IOException {
        long base = log.head();
        log.commit(append(D2, "L9", null, store.write(D2, "x@L9")));
        log.commit(replace(D1, "L1", base, store.write(D1, "m@L1")));
        assertEquals(List.of("m", "x"), store.read(log.latest()));
    }

    @Test
    void aSlicedReplaceTakesOutOnlyItsSliceAndIsLostOnlyToItsSlice() throws IOException {
        Map<String, String> a = Map.of("desk", "A");
        Map<String, String> b = Map.of("desk", "B");
        long base = log.head();
        log.commit(new SegmentLog.Commit("replace", D1, List.of("LA"), null, List.of(store.write(D1, new String[0], a, "a1@LA")), a, false, base, COLUMNS, Map.of()));
        // desk B began on the same base: desk A's commit is not B's slice, so B commits
        log.commit(new SegmentLog.Commit("replace", D1, List.of("LB"), null, List.of(store.write(D1, new String[0], b, "b1@LB")), b, false, base, COLUMNS, Map.of()));
        assertEquals(List.of("a1", "b1"), store.read(log.latest()));
        long head = log.head();
        log.commit(new SegmentLog.Commit("replace", D1, List.of("LA2"), null, List.of(store.write(D1, new String[0], a, "a2@LA2")), a, false, head, COLUMNS, Map.of()));
        assertEquals(List.of("a2", "b1"), store.read(log.latest()), "desk A's earlier segment went, desk B's stayed");
        assertThrows(LostReplace.class, () -> log.commit(new SegmentLog.Commit("replace", D1, List.of("LA3"), null,
                List.of(store.write(D1, new String[0], a, "a3@LA3")), a, false, head, COLUMNS, Map.of())), "desk A changed since this load's base");
    }

    @Test
    void aReplaceOfPartitionsTakesOutOnlyThePartitionsItWrites() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, new String[] {"EUR"}, Map.of(), "e1@L1"), store.write(D1, new String[] {"USD"}, Map.of(), "u1@L1")));
        long base = log.head();
        log.commit(new SegmentLog.Commit("replace", D1, List.of("L2"), null, List.of(store.write(D1, new String[] {"USD"}, Map.of(), "u2@L2")), Map.of(), true,
                base, COLUMNS, Map.of()));
        assertEquals(List.of("e1", "u2"), store.read(log.latest()));
    }

    @Test
    void anEmptyReplaceRemovesTheDateAndNothingToRemoveCommitsNothing() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        assertEquals(1, log.commit(replace(D1, "L2", 0)), "the date removed");
        assertEquals(List.of(), store.read(log.latest()));
        assertEquals(-1, log.commit(replace(D2, "L2", 1)), "nothing there, nothing to add");
        assertEquals(-1, log.commit(append(D2, "L2", null)));
        assertEquals(1, log.head());
    }

    @Test
    void fourWritersAppendingTheSameDateAtOnceAllLand() throws Exception {
        int writers = 4;
        int each = 25;
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failed = java.util.Collections.synchronizedList(new ArrayList<>());
        for (int w = 0; w < writers; w++) {
            int n = w;
            Thread t = new Thread(() -> {
                try {
                    SegmentLog mine = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(1));   // a process of its own on the one backend
                    go.await();
                    for (int i = 0; i < each; i++) {
                        mine.commit(append(D1, "L" + n, null, store.write(D1, "w" + n + "-" + i + "@L" + n)));
                    }
                } catch (Throwable e) {
                    failed.add(e);
                }
            });
            threads.add(t);
            t.start();
        }
        go.countDown();
        for (Thread t : threads) {
            t.join();
        }
        assertEquals(List.of(), failed);
        assertEquals(writers * each - 1, log.head(), "every append took its own version");
        assertEquals(writers * each, log.latest().segments(D1).size());
        assertEquals(writers * each, store.read(log.latest()).size());
    }

    @Test
    void aBatchIsCommittedOncePerDate() throws IOException {
        assertFalse(log.appended(D1, "B1"));
        assertEquals(0, log.commit(append(D1, "L1", "B1", store.write(D1, "a@L1"))));
        assertTrue(log.appended(D1, "B1"));
        assertFalse(log.appended(D2, "B1"));
        assertEquals(-1, log.commit(append(D1, "L1", "B1", store.write(D1, "a@L1"))), "the retry of the same batch is skipped");
        assertEquals(List.of("a"), store.read(log.latest()));
        assertEquals(1, log.commit(append(D1, "L1", "B2", store.write(D1, "b@L1"))));
    }

    @Test
    void undoRemovesTheLoadAndBringsBackWhatItsReplaceTookOut() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1", "b@L1")));
        log.commit(replace(D1, "L2", 0, store.write(D1, "c@L2")));
        log.commit(append(D1, "L3", null, store.write(D1, "d@L3")));
        List<DateChange> dry = log.undo("L2", true, store);
        assertEquals(1, dry.size());
        assertEquals(new DateChange(D1, 1, 2, -1), dry.get(0));
        assertEquals(2, log.head(), "a dry run changes nothing");
        List<DateChange> done = log.undo("L2", false, store);
        assertEquals(new DateChange(D1, 1, 2, 3), done.get(0));
        assertEquals(List.of("a", "b", "d"), store.read(log.latest()), "L1's rows are back, L3's append is kept");
        assertEquals(List.of(), log.undo("L2", false, store), "nothing of L2 is left");
        assertEquals(List.of("c", "d"), store.read(log.snapshot(2)), "the version before the undo is still readable");
    }

    @Test
    void undoOfAnAppendRemovesItsSegmentsAndRewritesAMixedSegmentWithoutTheLoadsRows() throws IOException {
        log.commit(append(D1, "L1", null, store.write(D1, "a@L1", "b@L2", "c@L2")));      // one segment holds two loads
        assertThrows(IllegalStateException.class, () -> new SegmentLog("risk/trade", backend, clock::get).undo("L2", false, null),
                "a mixed segment needs the segment store");
        log.commit(append(D1, "L3", null, store.write(D1, "d@L3")));
        List<DateChange> done = log.undo("L2", false, store);
        assertEquals(new DateChange(D1, 2, 0, 2), done.get(0));
        assertEquals(List.of("a", "d"), store.read(log.latest()));
        assertEquals(List.of("a", "b", "c", "d"), store.read(log.snapshot(1)));
        log.undo("L3", false, store);
        assertEquals(List.of("a"), store.read(log.latest()));
    }

    @Test
    void deleteDatesRemovesWholeDatesInOneCommit() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        log.commit(replace(D2, "L1", 0, store.write(D2, "b@L1", "c@L1")));
        assertEquals(List.of(new DateChange(D1, 1, 0, -1), new DateChange(D2, 2, 0, -1)), log.deleteDates(Set.of(D1, D2), true));
        assertEquals(1, log.head());
        List<DateChange> done = log.deleteDates(Set.of(D2, LocalDate.of(2026, 1, 1)), false);
        assertEquals(List.of(new DateChange(D2, 2, 0, 2)), done, "a date the table does not hold is not a line");
        assertEquals(List.of("a"), store.read(log.latest()));
        assertEquals(List.of("a", "b", "c"), store.read(log.snapshot(1)));
    }

    @Test
    void versionsHistoryAndAsOfFollowTheCommits() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        long t1 = clock.get();
        clock.addAndGet(1000);
        log.commit(append(D1, "L2", "B7", store.write(D1, "b@L2")));
        assertEquals(List.of(0L, 1L), log.versions().stream().map(v -> v.version()).toList());
        var history = log.history(5);
        assertEquals(List.of("append", "replace"), history.stream().map(h -> h.operation()).toList(), "newest first");
        assertEquals("B7", history.get(0).parameters().get("batch"));
        assertEquals("1", history.get(0).metrics().get("rows"));
        assertEquals(SegmentLog.ENGINE, history.get(0).engine());
        assertEquals(1, log.history(1).size());
        assertThrows(IllegalArgumentException.class, () -> log.history(0));
        assertEquals(List.of("a"), store.read(log.snapshot(AsOf.time(Instant.ofEpochMilli(t1)))));
        assertEquals(List.of("a"), store.read(log.snapshot(AsOf.version(0))));
        assertEquals(List.of("a", "b"), store.read(log.snapshot(AsOf.LATEST)));
        assertThrows(IOException.class, () -> log.snapshot(AsOf.version(9)));
        assertThrows(IOException.class, () -> log.snapshot(AsOf.time(Instant.ofEpochMilli(5))), "before the first commit");
    }

    @Test
    void reservedColumnsGetTheirOwnPositionsAndAPositionalCommitThatFindsThemMovedFailsBeforeListingAnything() throws IOException {
        log.declare(COLUMNS, Map.of());
        Map<String, String> withX = new LinkedHashMap<>(COLUMNS);
        withX.put("x", "double");
        Map<String, String> withY = new LinkedHashMap<>(COLUMNS);
        withY.put("y", "double");
        assertEquals(List.of("id", "x"), new ArrayList<>(log.ensureColumns(withX, Map.of()).keySet()));
        assertEquals(List.of("id", "x", "y"), new ArrayList<>(log.ensureColumns(withY, Map.of()).keySet()), "the second writer's column goes after the first's");
        assertEquals(List.of("id", "x", "y"), new ArrayList<>(log.ensureColumns(withX, Map.of()).keySet()), "reserved already: no entry");
        long head = log.head();
        assertEquals(head, log.head());
        // rows written with y at position 1 (before x was reserved) cannot be committed: nothing is listed
        var moved = assertThrows(SegmentLog.ColumnsMoved.class, () -> log.commitPositional(new SegmentLog.Commit("append", D1, List.of("L1"), null,
                List.of(store.write(D1, "a@L1")), Map.of(), false, -1, withY, Map.of())));
        assertTrue(moved.getMessage().contains("run the load again"), moved.getMessage());
        assertEquals(head, log.head());
        Map<String, String> placed = new LinkedHashMap<>(withX);
        placed.put("y", "double");
        assertEquals(head + 1, log.commitPositional(new SegmentLog.Commit("append", D1, List.of("L1"), null, List.of(store.write(D1, "a@L1")), Map.of(), false, -1,
                placed, Map.of())));
    }

    @Test
    void columnsAreDeclaredAndGrowWithTheLoadsThatBringThem() throws IOException {
        assertFalse(log.latest().exists());
        assertEquals(0, log.declare(COLUMNS, Map.of("append-only", "false")));
        assertEquals(-1, log.declare(COLUMNS, Map.of()), "unchanged: no entry");
        assertEquals(Map.of("append-only", "false"), log.latest().properties());
        Map<String, String> wider = new LinkedHashMap<>(COLUMNS);
        wider.put("desk", "string");
        long v = log.commit(new SegmentLog.Commit("append", D1, List.of("L1"), null, List.of(store.write(D1, "a@L1")), Map.of(), false, -1, wider, Map.of()));
        assertEquals(1, v);
        assertEquals(List.of("id", "desk"), new ArrayList<>(log.latest().columns().keySet()));
        assertEquals(COLUMNS, log.snapshot(0).columns(), "the version before has its columns");
    }

    @Test
    void anEntryIsKeptAsTextAndReadBackEqual() {
        Segment s = new Segment("20261201-ab", D1, 3, 30, java.util.Arrays.asList("EUR", null), Map.of("desk", "A"), Map.of("L1", 2L, "L2", 1L));
        LogEntry e = new LogEntry(4, 99, "replace", List.of(D1), List.of("L1", "L2"), "B", List.of(s.withRank(7)), List.of("x", "y"), COLUMNS, Map.of("k", "v"));
        assertEquals(e, LogEntry.fromJson(e.toJson()));
        assertEquals(7, LogEntry.fromJson(e.toJson()).added().get(0).rank());
        LogEntry sweep = new LogEntry(6, 101, "sweep", List.of(), List.of(), null, List.of(), List.of(), null, null, 3);
        assertEquals(sweep, LogEntry.fromJson(sweep.toJson()));
        assertEquals(3, LogEntry.fromJson(sweep.toJson()).cut());
        LogEntry bare = new LogEntry(5, 100, "delete", List.of(D1, D2), List.of(), null, List.of(), List.of("z"), null, null);
        assertEquals(bare, LogEntry.fromJson(bare.toJson()));
    }

    /** A backend that lets another writer commit just before the first append of the log under test (its compare-and-set then fails). */
    static final class RacingBackend implements LogBackend {
        final MemoryLogBackend inner;
        Runnable beforeAppend;

        RacingBackend(MemoryLogBackend inner) {
            this.inner = inner;
        }

        @Override
        public boolean append(long expectedHead, LogEntry entry) throws IOException {
            Runnable r = beforeAppend;
            beforeAppend = null;
            if (r != null) {
                r.run();
            }
            return inner.append(expectedHead, entry);
        }

        @Override
        public List<LogEntry> entries(long from) throws IOException {
            return inner.entries(from);
        }
    }

    @Test
    void aReplaceThatLosesTheCompareAndSetToAnotherDatesCommitLandsOnTheRetry() throws IOException {
        RacingBackend racing = new RacingBackend(backend);
        SegmentLog mine = new SegmentLog("risk/trade", racing, () -> clock.addAndGet(10));
        SegmentLog other = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));
        long base = mine.head();
        racing.beforeAppend = () -> {
            try {
                other.commit(append(D2, "L9", null, store.write(D2, "x@L9")));
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        };
        long v = mine.commit(replace(D1, "L1", base, store.write(D1, "m@L1")));
        assertEquals(1, v, "the other date's commit took version 0; the replace retried and took 1");
        assertEquals(List.of("m", "x"), store.read(mine.latest()));
    }

    @Test
    void aReplaceIsLostToADeleteAnUndoAndARewriteOfTheDate() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, "a@L1")));
        log.commit(append(D1, "L2", null, store.write(D1, "b@L2")));
        long base = log.head();
        log.deleteDates(Set.of(D1), false);
        assertThrows(LostReplace.class, () -> log.commit(replace(D1, "L5", base, store.write(D1, "m@L5"))), "a delete of the date");
        log.commit(append(D1, "L3", null, store.write(D1, "c@L3")));
        long b2 = log.head();
        log.undo("L3", false, store);
        assertThrows(LostReplace.class, () -> log.commit(replace(D1, "L5", b2, store.write(D1, "m@L5"))), "an undo that touched the date");
        log.commit(append(D1, "L4", null, store.write(D1, "d@L4")));
        log.commit(append(D1, "L6", null, store.write(D1, "e@L6")));
        long b3 = log.head();
        assertEquals(2, Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false)).segmentsIn());
        assertThrows(LostReplace.class, () -> log.commit(replace(D1, "L5", b3, store.write(D1, "m@L5"))), "a compact of the date");
        assertEquals(List.of("d", "e"), store.read(log.latest()));
    }

    @Test
    void aSlicedReplaceIsLostToARewriteOfItsSliceOnly() throws IOException {
        Map<String, String> a = Map.of("desk", "A");
        log.commit(append(D1, "L1", null, store.write(D1, new String[0], a, "a1@L1")));
        log.commit(append(D1, "L2", null, store.write(D1, new String[0], a, "a2@L2")));
        log.commit(append(D1, "L3", null, store.write(D1, new String[0], Map.of("desk", "B"), "b1@L3")));
        long base = log.head();
        Rewrite.run(log, store, D1, new Rewrite.Plan(1000, false));          // joins desk A's two segments
        assertThrows(LostReplace.class, () -> log.commit(new SegmentLog.Commit("replace", D1, List.of("L5"), null,
                List.of(store.write(D1, new String[0], a, "a3@L5")), a, false, base, COLUMNS, Map.of())));
        Map<String, String> b = Map.of("desk", "B");
        log.commit(new SegmentLog.Commit("replace", D1, List.of("L7"), null, List.of(store.write(D1, new String[0], b, "b2@L7")), b, false, base, COLUMNS,
                Map.of()));                                                    // desk A's compact is not desk B's change
        long moved = log.head();
        Rewrite.run(log, store, D1, new Rewrite.Plan(1000, true));            // sorts every run again
        assertThrows(LostReplace.class, () -> log.commit(new SegmentLog.Commit("replace", D1, List.of("L6"), null,
                List.of(store.write(D1, new String[0], b, "b3@L6")), b, false, moved, COLUMNS, Map.of())));
    }

    @Test
    void partitionsOnlyAndASliceTogetherTakeOutOnlyThePartitionsAndTheSliceItWrites() throws IOException {
        Map<String, String> a = Map.of("desk", "A");
        Map<String, String> b = Map.of("desk", "B");
        log.commit(replace(D1, "L1", -1, store.write(D1, new String[] {"EUR"}, a, "ea@L1"), store.write(D1, new String[] {"EUR"}, b, "eb@L1"),
                store.write(D1, new String[] {"USD"}, a, "ua@L1")));
        long base = log.head();
        log.commit(new SegmentLog.Commit("replace", D1, List.of("L2"), null, List.of(store.write(D1, new String[] {"EUR"}, a, "ea2@L2")), a, true,
                base, COLUMNS, Map.of()));
        assertEquals(List.of("ea2", "eb", "ua"), store.read(log.latest()), "only EUR and only desk A went");
    }

    @Test
    void anEmptyPartitionValueIsTheSamePartitionAsNull() throws IOException {
        log.commit(replace(D1, "L1", -1, store.write(D1, new String[] {""}, Map.of(), "n1@L1"), store.write(D1, new String[] {"USD"}, Map.of(), "u1@L1")));
        long base = log.head();
        log.commit(new SegmentLog.Commit("replace", D1, List.of("L2"), null, List.of(store.write(D1, new String[] {null}, Map.of(), "n2@L2")), Map.of(), true,
                base, COLUMNS, Map.of()));
        assertEquals(List.of("n2", "u1"), store.read(log.latest()));
    }

    @Test
    void aBatchStaysCommittedAfterItsLoadWasUndoneAsInTheFilesStore() throws IOException {
        log.commit(append(D1, "L1", "B1", store.write(D1, "a@L1")));
        log.undo("L1", false, store);
        assertEquals(List.of(), store.read(log.latest()));
        assertTrue(log.appended(D1, "B1"), "the log keeps the batch's commit");
        assertEquals(-1, log.commit(append(D1, "L1", "B1", store.write(D1, "a@L1"))), "the retry of the batch is still skipped");
        assertEquals(List.of(), store.read(log.latest()));
        assertEquals(2, log.commit(append(D1, "L1", "B2", store.write(D1, "a@L1"))), "a new batch lands");
    }

    @Test
    void anEntryNeverTakesATimeBeforeTheOneBeforeIt() throws IOException {
        AtomicLong skewed = new AtomicLong(5000);
        SegmentLog l = new SegmentLog("risk/skew", new MemoryLogBackend(), skewed::get);
        l.commit(new SegmentLog.Commit("append", D1, List.of("L1"), null, List.of(store.write(D1, "a@L1")), Map.of(), false, -1, COLUMNS, Map.of()));
        skewed.set(1000);                                    // the clock went back
        l.commit(new SegmentLog.Commit("append", D1, List.of("L2"), null, List.of(store.write(D1, "b@L2")), Map.of(), false, -1, COLUMNS, Map.of()));
        l.deleteDates(Set.of(D1), false);
        assertEquals(List.of(5000L, 5000L, 5000L), l.history(10).stream().map(h -> h.committed().toEpochMilli()).toList());
    }
}
