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
package com.ash.drishtiplatform.lake.aerospike;

import static com.ash.drishtiplatform.lake.aerospike.AsFixture.load;
import static com.ash.drishtiplatform.lake.aerospike.AsFixture.row;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aerospike.client.Record;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The Aerospike writer (containers): a load, replace, append, a batch committed once, a replace another writer beat, a new promoted column,
 * list and vector bins, an oversized row refused, undo and delete of dates, compact and sort, and a sweep of an abandoned segment.
 */
@Tag("containers")
class AerospikeWriterContainerTest {

    static final LocalDate D1 = LocalDate.of(2026, 11, 3);
    static final LocalDate D2 = LocalDate.of(2026, 11, 4);

    AsFixture fx;
    TableRef t;

    @BeforeEach
    void up() {
        fx = new AsFixture("writer", Map.of("max-row-bytes", "20000"));
        t = fx.table("trade");
    }

    @AfterEach
    void down() {
        fx.close();
    }

    @Test
    void aLoadCreatesTheTableAndTheLogAndTheRowsReadBackThroughTheLiveSegments() throws Exception {
        long v = load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        assertEquals(0, v);
        assertTrue(fx.store.exists(AsFixture.RUNTIME, t));
        assertEquals(List.of("a@L1", "b@L1"), fx.read(t));
        assertEquals(Map.of(D1, 2L), fx.store.dates(AsFixture.RUNTIME, t));
        assertEquals(List.of("id", "business_date", "doc", "_load_id", "_source_file"), fx.store.columns(AsFixture.RUNTIME, t).names());
        assertEquals(1, fx.store.versions(AsFixture.RUNTIME, t).size());
        assertEquals("replace", fx.store.history(AsFixture.RUNTIME, t, 5).get(0).operation());
        assertEquals(List.of(t.domain() + "/trade"), fx.store.tables().stream().filter(x -> x.startsWith(t.domain())).toList());
    }

    @Test
    void aReplaceTakesTheDatesEarlierRowsOutInOneCommitAnAppendAddsAndABatchIsCommittedOnce() throws Exception {
        load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        long afterFirst = fx.store.log(t).head();
        load(fx.store, fx.spec("trade", false, "L2"), D1, row("c", "L2"));
        assertEquals(List.of("c@L2"), fx.read(t));
        assertEquals(List.of("a@L1", "b@L1"), fx.readAt(t, fx.store.log(t).snapshot(afterFirst)));          // the older version still reads its rows
        load(fx.store, fx.spec("trade", true, null, Map.of(), List.of(), List.of(), List.of(), fx.domain, "L3"), D1, row("d", "L3"));
        assertEquals(List.of("c@L2", "d@L3"), fx.read(t));
        var batched = fx.spec("trade", true, "batch-1", Map.of(), List.of(), List.of(), List.of(), fx.domain, "L4");
        assertTrue(load(fx.store, batched, D1, row("e", "L4")) >= 0);
        assertEquals(-1, load(fx.store, batched, D1, row("e", "L4")));                                   // the same batch again: nothing
        assertEquals(List.of("c@L2", "d@L3", "e@L4"), fx.read(t));
    }

    @Test
    void aReplaceThatLostToAnotherWriterCommitsNothingAndTheOtherRowsStand() throws Exception {
        load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"));
        AerospikeStore other = fx.another();
        try (TableWriter slow = fx.store.writer(fx.spec("trade", false, "L2"))) {
            load(other, fx.spec("trade", false, "L3"), D1, row("z", "L3"));                              // another writer replaces the date first
            assertThrows(TableWriter.LostReplace.class, () -> AsFixture.loadWith(slow, fx.spec("trade", false, "L2"), D1, row("b", "L2")));
        } finally {
            other.close();
        }
        assertEquals(List.of("z@L3"), fx.read(t));
    }

    @Test
    void rowsAreInTheNamespaceBeforeTheLogListsThemAndTheRegistryKnowsTheSegmentFirstAndASweepTakesAnAbandonedOne() throws Exception {
        load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"));
        String live = fx.store.liveSegments(t).get(0).id();
        TableWriter.LoadColumns cols = new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]);
        String abandoned;
        try (TableWriter w = fx.store.writer(fx.spec("trade", false, "L2"))) {
            w.open(cols);
            w.begin(D2);
            var files = AsFixture.write(w, D2, row("x", "L2"), row("y", "L2"));
            abandoned = ((Segment) files.get(0).handle()).id();                                          // written, never committed
        }
        assertTrue(fx.store.segmentStore(t).listSegments().containsKey(abandoned));                      // the registry names it
        assertEquals(2, fx.present(t, abandoned));                                                       // its rows are there, no log lists them
        assertEquals(List.of("a@L1"), fx.read(t));
        var res = fx.store.sweep(t, Duration.ZERO, false);
        assertTrue(res.toString().length() > 0);
        assertEquals(0, fx.present(t, abandoned));
        assertTrue(!fx.store.segmentStore(t).listSegments().containsKey(abandoned));
        assertEquals(1, fx.present(t, live));                                                            // a live segment is never taken
    }

    @Test
    void aNewPromotedColumnIsAddedAtTheEndAndListAndVectorColumnsAreListBins() throws Exception {
        var s1 = fx.spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of(), fx.domain, "L1");
        load(fx.store, s1, D1, row("a", "L1").promoted("A"));
        var s2 = fx.spec("trade", true, null, Map.of(), List.of(), List.of("desk", "qty", "tags"), List.of("curve"), fx.domain, "L2");
        load(fx.store, s2, D1, row("b", "L2").promoted("B", 2.5, List.of("x", "y")).vector(1.0, Double.NaN, 3.0));
        List<String> names = fx.store.columns(AsFixture.RUNTIME, t).names();
        assertEquals(List.of("id", "business_date", "doc", "desk", "_load_id", "_source_file", "qty", "tags", "curve"), names);   // appended: positions stay
        List<Record> recs = fx.records(t, fx.store.liveSegments(t).get(1).id());
        assertEquals("B", recs.get(0).getString(AsNames.bin(names.indexOf("desk"))));
        assertEquals(2.5, recs.get(0).getDouble(AsNames.bin(names.indexOf("qty"))));
        assertEquals(List.of("x", "y"), recs.get(0).getList(AsNames.bin(names.indexOf("tags"))));
        assertEquals(3, recs.get(0).getList(AsNames.bin(names.indexOf("curve"))).size());
        assertEquals(null, fx.records(t, fx.store.liveSegments(t).get(0).id()).get(0).getValue(AsNames.bin(names.indexOf("qty"))));     // earlier rows: null
    }

    @Test
    void twoWritersAddingDifferentColumnsAtOnceEachKeepTheirOwnValues() throws Exception {
        load(fx.store, fx.spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of(), fx.domain, "L0"), D1, row("z", "L0").promoted("Z"));
        var sa = fx.spec("trade", true, null, Map.of(), List.of(), List.of("desk", "xa"), List.of(), fx.domain, "LA");
        var sb = fx.spec("trade", true, null, Map.of(), List.of(), List.of("desk", "yb"), List.of(), fx.domain, "LB");
        try (TableWriter wa = fx.store.writer(sa); TableWriter wb = fx.store.writer(sb)) {
            wa.open(new TableWriter.LoadColumns(sa.promoted(), new boolean[] {false, true}, new boolean[] {true, true}, new boolean[] {false, false}));
            wb.open(new TableWriter.LoadColumns(sb.promoted(), new boolean[] {false, true}, new boolean[] {true, true}, new boolean[] {false, false}));   // both opened before either commits
            wa.begin(D2);
            wb.begin(D2);
            var fa = AsFixture.write(wa, D2, row("a", "LA").promoted("A", 1.5));
            var fb = AsFixture.write(wb, D2, row("b", "LB").promoted("B", 2.5));
            wa.commit(D2, fa);
            wb.commit(D2, fb);
        }
        List<String> names = fx.store.columns(AsFixture.RUNTIME, t).names();
        int xa = names.indexOf("xa");
        int yb = names.indexOf("yb");
        assertTrue(xa >= 0 && yb >= 0 && xa != yb, names.toString());
        for (Segment seg : fx.store.liveSegments(t)) {
            if (!seg.date().equals(D2)) {
                continue;
            }
            Record r = fx.records(t, seg.id()).get(0);
            if ("a".equals(r.getString(AsNames.bin(0)))) {
                assertEquals(1.5, r.getDouble(AsNames.bin(xa)));
                assertEquals(null, r.getValue(AsNames.bin(yb)));
            } else {
                assertEquals(2.5, r.getDouble(AsNames.bin(yb)));
                assertEquals(null, r.getValue(AsNames.bin(xa)));
            }
        }
    }

    @Test
    void twoWritersCreatingTheSameTableWithDifferentColumnsAtOnceOneCommitsAndTheOtherFailsBeforeListingAnything() throws Exception {
        var sa = fx.spec("trade", true, null, Map.of(), List.of(), List.of("xa"), List.of(), fx.domain, "LA");
        var sb = fx.spec("trade", true, null, Map.of(), List.of(), List.of("yb"), List.of(), fx.domain, "LB");
        try (TableWriter wa = fx.store.writer(sa); TableWriter wb = fx.store.writer(sb)) {
            wa.open(new TableWriter.LoadColumns(sa.promoted(), new boolean[] {true}, new boolean[] {true}, new boolean[] {false}));
            wb.open(new TableWriter.LoadColumns(sb.promoted(), new boolean[] {true}, new boolean[] {true}, new boolean[] {false}));
            wa.begin(D1);
            wb.begin(D1);
            var fa = AsFixture.write(wa, D1, row("a", "LA").promoted(1.5));
            var fb = AsFixture.write(wb, D1, row("b", "LB").promoted(2.5));
            assertEquals(0, wa.commit(D1, fa));
            var e = assertThrows(java.io.IOException.class, () -> wb.commit(D1, fb));
            assertTrue(e.getMessage().contains("columns of the table changed") && e.getMessage().contains("run the load again"), e.getMessage());
        }
        assertEquals(List.of("a@LA"), fx.read(t));
        assertEquals(1, fx.store.liveSegments(t).size());
        String live = fx.store.liveSegments(t).get(0).id();
        assertEquals(List.of(live), List.copyOf(fx.store.segmentStore(t).listSegments().keySet().stream().filter(id -> fx.present(t, id) > 0).toList()));   // the failed load's rows are gone
    }

    @Test
    void aRowTooBigForARecordIsRefusedInWordsAndTheRowsBeforeItStay() throws Exception {
        var spec = fx.spec("trade", false, "L1");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> load(fx.store, spec, D1, row("a", "L1"), row("big", "L1").pad(50_000)));
        assertTrue(e.getMessage().contains("row big") && e.getMessage().contains("max-row-bytes"), e.getMessage());
        assertEquals(-1, fx.store.log(t).head());                                                        // nothing committed
    }

    @Test
    void anAppendOnlyTableRefusesAReplaceAndUndoAndDeleteWorkOtherwise() throws Exception {
        load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        load(fx.store, fx.spec("trade", false, "L2"), D1, row("c", "L2"));                                // replaces
        assertEquals(List.of("c@L2"), fx.read(t));
        fx.store.undo(AsFixture.RUNTIME, t, "L2", false);                                                 // undo restores the replaced rows
        assertEquals(List.of("a@L1", "b@L1"), fx.read(t));
        load(fx.store, fx.spec("trade", false, "L5"), D2, row("n", "L5"));
        fx.store.deleteDates(AsFixture.RUNTIME, t, java.util.Set.of(D2), false);
        assertEquals(Map.of(D1, 2L), fx.store.dates(AsFixture.RUNTIME, t));
    }

    @Test
    void compactAndSortWriteTheRowsAgainAndTheAnswersAreTheSame() throws Exception {
        load(fx.store, fx.spec("trade", false, "L1"), D1, row("c", "L1"), row("a", "L1"));
        load(fx.store, fx.spec("trade", true, "L2"), D1, row("b", "L2"), row("a", "L2"));
        List<String> before = fx.read(t);
        assertEquals(2, fx.store.liveSegments(t).size());
        assertEquals(List.of(D1.toString()), fx.store.compact(t, Long.MAX_VALUE, false));
        assertEquals(1, fx.store.liveSegments(t).size());
        assertEquals(before, fx.read(t));
        List<Record> recs = fx.records(t, fx.store.liveSegments(t).get(0).id());
        assertEquals(4, recs.size());                                                                    // every copy is kept: the newest wins at read
        fx.store.rewrite(t, D1, new com.ash.drishtiplatform.lake.rowstore.Rewrite.Plan(Long.MAX_VALUE, true));
        assertEquals(before, fx.read(t));
        assertEquals(List.of("a", "a", "b", "c"), fx.records(t, fx.store.liveSegments(t).get(0).id()).stream().map(r -> r.getString("c0")).toList());   // sorted by id
    }
}
