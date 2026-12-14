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

/** The log's checkpoint: a process opens the table from it, the identity time, the sweep cut, time travel and the batch check survive it. */
class SegmentLogCheckpointTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final LocalDate D2 = LocalDate.of(2026, 12, 2);
    static final Map<String, String> COLUMNS = Map.of("id", "string");

    final AtomicLong clock = new AtomicLong(1_000_000);
    final MemoryLogBackend backend = new MemoryLogBackend();
    final MemorySegmentStore store = new MemorySegmentStore(clock::get);
    final SegmentLog log = new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));

    private SegmentLog.Commit append(LocalDate d, String load, String batch, Segment... segs) {
        return new SegmentLog.Commit("append", d, List.of(load), batch, List.of(segs), Map.of(), false, -1, COLUMNS, Map.of());
    }

    private SegmentLog reopened() {
        return new SegmentLog("risk/trade", backend, () -> clock.addAndGet(10));
    }

    private long load(int n) throws IOException {
        long last = -1;
        for (int i = 0; i < n; i++) {
            last = log.commit(append(i % 2 == 0 ? D1 : D2, "L" + i, null, store.write(i % 2 == 0 ? D1 : D2, "id" + i + "@L" + i)));
        }
        return last;
    }

    @Test
    void theIdentityTimeIsTheFirstEntrysBeforeAndAfterACheckpoint() throws IOException {
        load(6);
        long first = log.versions().get(0).committed().toEpochMilli();
        assertEquals(first, log.origin());
        long cp = log.checkpoint();
        assertEquals(6, cp);
        load(2);
        SegmentLog fresh = reopened();
        assertEquals(first, fresh.origin(), "a process that read from the checkpoint keeps the table's identity time");
        assertEquals(first, log.origin());
        long second = fresh.checkpoint();
        assertEquals(9, second);
        assertEquals(first, reopened().origin(), "a checkpoint of a checkpoint keeps it too");
    }

    @Test
    void aProcessReadsFromTheCheckpointNotFromTheFirstEntry() throws IOException {
        load(40);
        log.checkpoint();
        load(3);
        backend.read = 0;
        SegmentLog fresh = reopened();
        var mine = fresh.latest().rowsByDate();
        assertEquals(1 + 3, backend.read, "the checkpoint and the three entries after it: not the forty before");
        assertEquals(log.latest().rowsByDate(), mine);
        assertEquals(log.head(), fresh.head());
        backend.read = 0;
        fresh.commit(append(D1, "Lnew", null, store.write(D1, "z@Lnew")));
        fresh.latest();
        assertTrue(backend.read <= 2, "a commit reads no more than the entries since");
    }

    @Test
    void aCheckpointChangesNothingAReaderSees() throws IOException {
        load(5);
        Snapshot before = log.latest();
        long cp = log.checkpoint();
        Snapshot after = reopened().latest();
        assertEquals(before.rowsByDate(), after.rowsByDate());
        assertEquals(before.columns(), after.columns());
        assertEquals(before.segments(D1).stream().map(Segment::id).toList(), after.segments(D1).stream().map(Segment::id).toList());
        assertEquals(before.segments(D1).stream().map(Segment::rank).toList(), after.segments(D1).stream().map(Segment::rank).toList());
        assertEquals(-1, log.checkpoint(), "nothing since the checkpoint: nothing written");
        assertEquals(cp, log.head());
    }

    @Test
    void timeTravelFromBeforeTheCheckpointStillWorksAndTheHistoryIsWhole() throws IOException {
        load(6);
        log.checkpoint();
        load(2);
        SegmentLog fresh = reopened();
        Snapshot v2 = fresh.snapshot(2);
        assertEquals(2, v2.version());
        assertEquals(3L, v2.rowsByDate().values().stream().mapToLong(Long::longValue).sum());
        assertEquals(9, fresh.versions().size());
        assertEquals(9, fresh.history(100).size());
        assertEquals("checkpoint", fresh.history(100).stream().filter(c -> c.version() == 6).findFirst().orElseThrow().operation());
        assertEquals("0", fresh.history(100).stream().filter(c -> c.version() == 6).findFirst().orElseThrow().metrics().get("rows"));
    }

    @Test
    void aSweepBeforeTheCheckpointStillRefusesTheVersionsItCut() throws IOException {
        load(6);
        clock.addAndGet(Duration.ofDays(3).toMillis());
        Sweep.Result r = Sweep.run(log, store, Duration.ofHours(24), false);
        assertTrue(r.cut() >= 5, "cut at " + r.cut());
        long swept = log.sweptThrough();
        log.checkpoint();
        load(1);
        SegmentLog fresh = reopened();
        assertEquals(swept, fresh.sweptThrough(), "the cut is carried by the checkpoint");
        IOException e = assertThrows(IOException.class, () -> fresh.snapshot(1));
        assertTrue(e.getMessage().contains("no longer held"), e.getMessage());
        assertEquals(fresh.snapshot(swept).version(), swept, "the cut itself is held");
        assertEquals(Math.max(0, swept), fresh.versions().get(0).version());
    }

    @Test
    void aBatchCommittedBeforeTheCheckpointIsNotCommittedAgain() throws IOException {
        assertTrue(log.commit(append(D1, "L1", "B1", store.write(D1, "a@L1"))) >= 0);
        load(4);
        log.checkpoint();
        SegmentLog fresh = reopened();
        assertEquals(-1, fresh.commit(append(D1, "L9", "B1", store.write(D1, "q@L9"))), "the batch is in already");
        assertTrue(fresh.appended(D1, "B1"));
        assertFalse(fresh.appended(D2, "B1"));
    }

    @Test
    void aLostReplaceAcrossACheckpointIsStillLost() throws IOException {
        long v0 = log.commit(append(D1, "L0", null, store.write(D1, "a@L0")));
        log.checkpoint();
        SegmentLog fresh = reopened();
        SegmentLog.Commit replace = new SegmentLog.Commit("replace", D1, List.of("L1"), null, List.of(store.write(D1, "b@L1")), Map.of(), false, v0 - 1, COLUMNS, Map.of());
        assertThrows(com.ash.drishtiplatform.lake.spi.TableWriter.LostReplace.class, () -> fresh.commit(replace));
    }

    @Test
    void aPointerThatNamesNoCheckpointIsIgnored() throws IOException {
        load(3);
        backend.checkpointed(2);                                 // entry 2 is an append
        SegmentLog fresh = reopened();
        assertEquals(3, fresh.latest().rowsByDate().values().stream().mapToLong(Long::longValue).sum());
        assertEquals(log.origin(), fresh.origin());
    }
}
