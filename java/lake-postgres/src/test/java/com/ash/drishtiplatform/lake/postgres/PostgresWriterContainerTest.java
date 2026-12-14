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
package com.ash.drishtiplatform.lake.postgres;

import static com.ash.drishtiplatform.lake.postgres.PgFixture.load;
import static com.ash.drishtiplatform.lake.postgres.PgFixture.row;
import static com.ash.drishtiplatform.lake.postgres.PgFixture.spec;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.rowstore.Rewrite;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.DateChange;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.TableWriter.LostReplace;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The loader's writer into PostgreSQL (container tests): load, replace, append, the optimistic replace across two writers, columns, arrays, refusals. */
@Tag("containers")
class PostgresWriterContainerTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final LocalDate D2 = LocalDate.of(2026, 12, 2);

    PgFixture fx;
    TableRef t;

    @BeforeEach
    void up() {
        fx = new PgFixture("writer");
        t = fx.table("trade");
    }

    @AfterEach
    void down() {
        fx.close();
    }

    @Test
    void aLoadCreatesTheTypedTableAndTheLogAndReadsBack() throws Exception {
        long v = load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        assertEquals(0, v);
        assertTrue(fx.store.exists(PgFixture.RUNTIME, t));
        assertEquals(List.of("a@L1", "b@L1"), fx.read(fx.store, t));
        assertEquals(Map.of(D1, 2L), fx.store.dates(PgFixture.RUNTIME, t));
        assertEquals(List.of("id", "business_date", "doc", "_load_id", "_source_file"), fx.store.columns(PgFixture.RUNTIME, t).names());
        assertEquals("text", fx.sql("SELECT udt_name FROM information_schema.columns WHERE table_schema = '" + fx.schema
                + "' AND table_name = 'risk__trade' AND column_name = 'doc'").get(0));
        assertEquals("date", fx.sql("SELECT udt_name FROM information_schema.columns WHERE table_schema = '" + fx.schema
                + "' AND table_name = 'risk__trade' AND column_name = 'business_date'").get(0));
        assertEquals(1, fx.store.versions(PgFixture.RUNTIME, t).size());
        assertEquals("replace", fx.store.history(PgFixture.RUNTIME, t, 5).get(0).operation());
    }

    @Test
    void aReplaceTakesTheDatesEarlierRowsOutInOneCommitAndAnOlderVersionStillReadsThem() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        load(fx.store, spec("trade", false, "L2"), D1, row("c", "L2"));
        assertEquals(List.of("c@L2"), fx.read(fx.store, t));
        assertEquals(List.of("a@L1", "b@L1"), fx.readAt(fx.store, t, fx.store.log(t).snapshot(0)), "time travel to the version before");
        assertEquals(3, fx.count("risk__trade"), "the replaced rows stay in the table until the sweep, and no reader reads them");
    }

    @Test
    void anAppendAddsToTheDateAndABatchIsCommittedOnce() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        var appendSpec = spec("trade", true, "B1", Map.of(), List.of(), List.of(), List.of(), "L2");
        assertEquals(1, load(fx.store, appendSpec, D1, row("b", "L2")));
        assertEquals(List.of("a@L1", "b@L2"), fx.read(fx.store, t));
        try (TableWriter w = fx.store.writer(appendSpec)) {
            assertTrue(w.appended(D1), "the batch is in the log for the date");
            assertFalse(w.appended(D2));
        }
        assertEquals(-1, load(fx.store, appendSpec, D1, row("b", "L2")), "a second run of the batch commits nothing");
        assertEquals(List.of("a@L1", "b@L2"), fx.read(fx.store, t));
        assertEquals(2, fx.count("risk__trade"), "the duplicate batch's rows were dropped, not left behind");
    }

    @Test
    void aReplaceThatLostToAnotherWriterCommitsNothingAndTheOtherRowsStand() throws Exception {
        load(fx.store, spec("trade", false, "L0"), D2, row("z", "L0"));
        var mine = spec("trade", false, "L1");
        PostgresStore other = fx.another();
        try (TableWriter w = fx.store.writer(mine)) {           // the load begins here: its base is the log's head
            load(other, spec("trade", true, "L9"), D1, row("x", "L9"));         // another process appends to D1 meanwhile
            LostReplace lost = assertThrows(LostReplace.class, () -> PgFixture.loadWith(w, mine, D1, row("m", "L1")));
            assertTrue(lost.getMessage().contains("risk/trade") && lost.getMessage().contains(D1.toString()));
        }
        assertEquals(List.of("x@L9", "z@L0"), fx.read(fx.store, t));
        assertEquals(2, fx.count("risk__trade"), "the lost load's rows were dropped");
        assertEquals(1, fx.store.log(t).head());
    }

    @Test
    void aReplaceOfAnotherDateIsNotLost() throws Exception {
        var mine = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(mine)) {
            load(fx.another(), spec("trade", true, "L9"), D2, row("x", "L9"));
            PgFixture.loadWith(w, mine, D1, row("m", "L1"));
        }
        assertEquals(List.of("m@L1", "x@L9"), fx.read(fx.store, t));
    }

    @Test
    void rowsAreInTheDatabaseBeforeTheLogListsThemAndTheRegistryKnowsTheSegmentFirst() throws Exception {
        var s = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(s)) {
            w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            var files = PgFixture.write(w, D1, row("a", "L1"), row("b", "L1"));
            assertEquals(2, fx.count("risk__trade"), "the rows are committed in the table before the log entry");
            assertEquals(List.of(), fx.read(fx.store, t), "a reader follows the log: nothing listed, nothing read");
            assertEquals(1, fx.store.segmentStore(t).listSegments().size(), "the registry lists the segment");
            assertEquals(0, w.commit(D1, files));
        }
        assertEquals(List.of("a@L1", "b@L1"), fx.read(fx.store, t));
    }

    @Test
    void anAbandonedLoadsSegmentGoesOnlyPastTheRetentionTheStoreKeepsAndTheSweepNeverTakesALiveOne() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        var s = spec("trade", false, "L2");
        TableWriter w = fx.store.writer(s);
        w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
        w.begin(D2);
        PgFixture.write(w, D2, row("lost", "L2"));              // written, never committed
        w.close();
        assertEquals(2, fx.store.segmentStore(t).listSegments().size());
        PostgresStore standard = PostgresStore.create(fx.connect);          // the production store: 24 h at least
        var kept = standard.sweep(t, Duration.ZERO, false);
        assertEquals(List.of(), kept.orphans(), "a retention shorter than the minimum is raised: a long load is safe");
        assertEquals(2, fx.count("risk__trade"));
        var swept = fx.store.sweep(t, Duration.ZERO, false);                // the test store allows none
        assertEquals(1, swept.orphans().size());
        assertEquals(1, fx.count("risk__trade"));
        assertEquals(List.of("a@L1"), fx.read(fx.store, t), "a live segment is never swept");
        assertEquals(1, fx.store.segmentStore(t).listSegments().size());
    }

    @Test
    void aNewPromotedColumnIsAddedAndEarlierRowsReadItAsNull() throws Exception {
        load(fx.store, spec("trade", false, null, Map.of(), List.of(), List.of("notional"), List.of(), "L1"), D1, row("a", "L1").promoted(10.5));
        var wider = spec("trade", true, null, Map.of(), List.of(), List.of("notional", "book"), List.of(), "L2");
        load(fx.store, wider, D1, row("b", "L2").promoted(7.0, "B1"));
        assertEquals(List.of("id", "business_date", "doc", "notional", "_load_id", "_source_file", "book"), fx.store.columns(PgFixture.RUNTIME, t).names(),
                "the new column follows the table's own");
        assertEquals(ColumnType.STRING, fx.store.columns(PgFixture.RUNTIME, t).get(fx.store.columns(PgFixture.RUNTIME, t).indexOf("book")).type());
        assertEquals(List.of("10.5|", "7|B1"), fx.sql("SELECT notional::numeric::text || '|' || coalesce(book, '') FROM " + PgNames.q(fx.schema, "risk__trade")
                + " ORDER BY id"));
    }

    @Test
    void listAndVectorColumnsAreArraysAndANaNElementIsNull() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("tags"), List.of("pnl"), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted(List.of("x", "y")).vector(1.5, Double.NaN, 3.0), row("b", "L1").promoted(List.of()).vector());
        String rel = PgNames.q(fx.schema, "risk__trade");
        assertEquals(List.of("_text|_float8"), fx.sql("SELECT (SELECT udt_name FROM information_schema.columns WHERE table_schema = '" + fx.schema
                + "' AND table_name = 'risk__trade' AND column_name = 'tags') || '|' || (SELECT udt_name FROM information_schema.columns WHERE table_schema = '"
                + fx.schema + "' AND table_name = 'risk__trade' AND column_name = 'pnl')"));
        assertEquals(List.of("{x,y}|{1.5,NULL,3}"), fx.sql("SELECT tags::text || '|' || pnl::text FROM " + rel + " WHERE id = 'a'"));
        assertEquals(List.of("{}|{}"), fx.sql("SELECT tags::text || '|' || pnl::text FROM " + rel + " WHERE id = 'b'"));
    }

    @Test
    void aFloat32VectorIsARealArray() throws Exception {
        var s = new com.ash.drishtiplatform.lake.spi.WriteSpec(PgFixture.RUNTIME, "postgres", PgFixture.ROOT + "/risk/trade", PgFixture.ROOT, "risk", "trade",
                Map.of(), Map.of(), Map.of(), false, null, Map.of(), List.of(), List.of(), List.of("v"), List.of("id"), true, true, List.of("L1"),
                new com.ash.drishtiplatform.lake.spi.WriteSpec.FileLayout("auto", 0, "auto", false, true));
        load(fx.store, s, D1, row("a", "L1").vector(0.1, 2.0));
        assertEquals(List.of("_float4"), fx.sql("SELECT udt_name FROM information_schema.columns WHERE table_schema = '" + fx.schema
                + "' AND table_name = 'risk__trade' AND column_name = 'v'"));
    }

    @Test
    void aPartitionedLoadWritesASegmentPerPartitionWithItsSliceFromTheData() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of("desk"), List.of(), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").part("A"), row("b", "L1").part("A"), row("c", "L1").part("B"));
        List<Segment> segs = fx.store.liveSegments(t);
        assertEquals(2, segs.size());
        assertEquals(Map.of("desk", "A"), segs.get(0).slice());
        assertEquals(Map.of("desk", "B"), segs.get(1).slice());
        // a later load of desk A only, declaring the slice, takes desk A's segment out and leaves desk B's
        var deskA = spec("trade", false, null, Map.of("desk", "A"), List.of("desk"), List.of(), List.of(), "L2");
        load(fx.store, deskA, D1, row("a2", "L2").part("A"));
        assertEquals(List.of("a2@L2", "c@L1"), fx.read(fx.store, t));
    }

    @Test
    void loaderFileOrderIsTheReadersOrderSoTheNewestCopyOfAnIdWins() throws Exception {
        var s = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(s)) {
            w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            var first = PgFixture.write(w, D1, row("k", "old"));
            var second = PgFixture.write(w, D1, row("k", "new"));
            var files = new java.util.ArrayList<>(first);
            files.addAll(second);
            w.commit(D1, files);
        }
        assertEquals(List.of("k@new"), fx.read(fx.store, t));
        assertEquals(List.of("new"), fx.sql("SELECT coalesce(\"_load_id\", '') FROM " + PgNames.q(fx.schema, "risk__trade") + " WHERE _segment = '"
                + fx.store.liveSegments(t).get(1).id() + "'"));
    }

    @Test
    void anAppendOnlyTableRefusesAReplaceADeleteAndAnUndo() throws Exception {
        var props = Map.of("lake.append-only", "true");
        var create = new com.ash.drishtiplatform.lake.spi.WriteSpec(PgFixture.RUNTIME, "postgres", PgFixture.ROOT + "/risk/trade", PgFixture.ROOT, "risk",
                "trade", Map.of(), Map.of(), props, true, null, Map.of(), List.of(), List.of(), List.of(), List.of("id"), true, true, List.of("L1"),
                new com.ash.drishtiplatform.lake.spi.WriteSpec.FileLayout("auto", 0, "auto", false, false));
        load(fx.store, create, D1, row("a", "L1"));
        var e1 = assertThrows(IllegalStateException.class, () -> load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2")));
        assertTrue(e1.getMessage().contains("append-only"), e1.getMessage());
        var e2 = assertThrows(IllegalStateException.class, () -> fx.store.deleteDates(PgFixture.RUNTIME, t, Set.of(D1), false));
        assertTrue(e2.getMessage().contains("a delete of dates"), e2.getMessage());
        var e3 = assertThrows(IllegalStateException.class, () -> fx.store.undo(PgFixture.RUNTIME, t, "L1", false));
        assertTrue(e3.getMessage().contains("an undo"), e3.getMessage());
        assertEquals(1, fx.store.deleteDates(PgFixture.RUNTIME, t, Set.of(D1), true).size(), "a dry run is allowed");
        assertEquals(List.of("a@L1"), fx.read(fx.store, t));
    }

    @Test
    void undoRestoresTheReplacedRowsAndDeleteRemovesDates() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2"));
        List<DateChange> undone = fx.store.undo(PgFixture.RUNTIME, t, "L2", false);
        assertEquals(1, undone.size());
        assertEquals(1, undone.get(0).removed());
        assertEquals(1, undone.get(0).restored());
        assertEquals(List.of("a@L1"), fx.read(fx.store, t));
        load(fx.store, spec("trade", false, "L3"), D2, row("c", "L3"));
        assertEquals(1, fx.store.deleteDates(PgFixture.RUNTIME, t, Set.of(D2), false).size());
        assertEquals(List.of("a@L1"), fx.read(fx.store, t));
        assertEquals(Map.of(D1, 1L), fx.store.dates(PgFixture.RUNTIME, t));
    }

    @Test
    void anUndoOfALoadThatSharesASegmentWritesTheRemainderAgain() throws Exception {
        var s = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(s)) {
            w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            w.commit(D1, PgFixture.write(w, D1, row("a", "L1"), row("b", "L2"), row("c", "L1")));
        }
        fx.store.undo(PgFixture.RUNTIME, t, "L1", false);
        assertEquals(List.of("b@L2"), fx.read(fx.store, t));
    }

    @Test
    void compactAndSortWriteTheRowsAgainAndTheAnswersAreTheSame() throws Exception {
        var a = spec("trade", true, "L1");
        load(fx.store, a, D1, row("c", "L1"), row("a", "L1"));
        load(fx.store, spec("trade", true, "L2"), D1, row("b", "L2"), row("a", "L2"));
        List<String> before = fx.read(fx.store, t);
        Rewrite.Result r = fx.store.rewrite(t, D1, new Rewrite.Plan(Long.MAX_VALUE, true));
        assertEquals(2, r.segmentsIn());
        assertEquals(1, r.segmentsOut());
        assertEquals(before, fx.read(fx.store, t));
        assertEquals(List.of("a", "a", "b", "c"), fx.sql("SELECT id FROM " + PgNames.q(fx.schema, "risk__trade") + " WHERE _segment = '"
                + fx.store.liveSegments(t).get(0).id() + "' ORDER BY _row"), "sorted by id");
        assertEquals(List.of("L1", "L2"), fx.sql("SELECT \"_load_id\" FROM " + PgNames.q(fx.schema, "risk__trade") + " WHERE _segment = '"
                + fx.store.liveSegments(t).get(0).id() + "' AND id = 'a' ORDER BY _row"), "a repeated id keeps its from-order");
    }

    @Test
    void aLargeSegmentIsStreamedThroughCopyInOneCommit() throws Exception {
        var s = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(s)) {
            w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            TableWriter.FileOut out = w.newFile(D1, new String[0], "big");
            for (int i = 0; i < 300_000; i++) {
                out.write(new PgFixture.Row("r" + i, "L1"));
            }
            assertTrue(out.length() > 10_000_000);
            w.commit(D1, List.of(out.finish()));
        }
        assertEquals(300_000, fx.count("risk__trade"));
        assertEquals(1, fx.store.versions(PgFixture.RUNTIME, t).size());
    }

    @Test
    void anIOFailureAfterTheEntryCommittedLeavesTheRowsAndTheTableReadsThem() throws Exception {
        PostgresStore flaky = fx.another().wrapBackends(b -> new com.ash.drishtiplatform.lake.rowstore.LogBackend() {
            @Override
            public boolean append(long expectedHead, com.ash.drishtiplatform.lake.rowstore.LogEntry entry) throws java.io.IOException {
                b.append(expectedHead, entry);                  // the entry is committed ...
                throw new java.io.IOException("the answer was lost");   // ... and the writer never hears
            }

            @Override
            public List<com.ash.drishtiplatform.lake.rowstore.LogEntry> entries(long from) throws java.io.IOException {
                return b.entries(from);
            }
        });
        assertThrows(java.io.IOException.class, () -> load(flaky, spec("trade", false, "L1"), D1, row("a", "L1")));
        assertEquals(List.of("a@L1"), fx.read(fx.store, t), "the committed entry's rows were not deleted");
    }

    @Test
    void aWriterOpenedBeforeAnotherAddedAColumnDoesNotTakeItAway() throws Exception {
        load(fx.store, spec("trade", false, null, Map.of(), List.of(), List.of("x"), List.of(), "L0"), D1, row("a", "L0").promoted(1.0));
        var early = spec("trade", true, null, Map.of(), List.of(), List.of("x"), List.of(), "L1");
        try (TableWriter w = fx.store.writer(early)) {
            w.open(new TableWriter.LoadColumns(List.of("x"), new boolean[] {true}, new boolean[] {true}, new boolean[] {false}));
            load(fx.another(), spec("trade", true, null, Map.of(), List.of(), List.of("x", "y"), List.of(), "L2"), D2, row("b", "L2").promoted(2.0, "Y"));
            w.begin(D1);
            w.commit(D1, PgFixture.write(w, D1, row("c", "L1").promoted(3.0)));
        }
        assertTrue(fx.store.columns(PgFixture.RUNTIME, t).names().contains("y"), "column y survives the later commit");
    }

    @Test
    void aTextWithANulByteIsRefusedBeforeAnyOfItIsWrittenAndTheSegmentStaysWhole() throws Exception {
        var s = spec("trade", false, "L1");
        try (TableWriter w = fx.store.writer(s)) {
            w.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            TableWriter.FileOut out = w.newFile(D1, new String[0], "f");
            out.write(row("good", "L1"));
            var e = assertThrows(IllegalArgumentException.class, () -> out.write(row("bad\0id", "L1")));
            assertTrue(e.getMessage().contains("0x00"), e.getMessage());
            out.write(row("good2", "L1"));
            w.commit(D1, List.of(out.finish()));
        }
        assertEquals(List.of("good@L1", "good2@L1"), fx.read(fx.store, t));
        assertEquals(2, fx.count("risk__trade"));
    }

    @Test
    void theStoresOwnColumnNamesAndTooLongNamesAreRefused() throws Exception {
        for (String reserved : List.of("_row", "_segment", "_pos")) {
            var e = assertThrows(IllegalArgumentException.class, () -> load(fx.store, spec("trade", false, null, Map.of(), List.of(), List.of(reserved), List.of(), "L1"),
                    D1, row("a", "L1").promoted("v")));
            assertTrue(e.getMessage().contains("store's own name"), e.getMessage());
        }
        String longName = "é".repeat(32);                       // 32 characters, 64 bytes
        var e = assertThrows(IllegalArgumentException.class, () -> load(fx.store, spec("trade", false, null, Map.of(), List.of(), List.of(longName), List.of(), "L1"),
                D1, row("a", "L1").promoted("v")));
        assertTrue(e.getMessage().contains("63 bytes"), e.getMessage());
    }

    @Test
    void aTableNameOfTheLongestLengthWorksEndToEnd() throws Exception {
        String name = "t".repeat(53 - "risk__".length());
        TableRef longest = fx.table(name);
        assertEquals(0, load(fx.store, spec(name, false, "L1"), D1, row("a", "L1")));
        assertEquals(List.of("a@L1"), fx.read(fx.store, longest));
        assertThrows(IllegalArgumentException.class, () -> load(fx.store, spec(name + "x", false, "L1"), D1, row("a", "L1")));
    }

    @Test
    void aPartitionIsCreatedWithoutWaitingForACopyThatIsRunning() throws Exception {
        load(fx.store, spec("trade", false, "L0"), D1, row("z", "L0"));
        TableWriter busy = fx.store.writer(spec("trade", false, "L1"));
        busy.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
        busy.begin(D1);
        TableWriter.FileOut open = busy.newFile(D1, new String[0], "f");
        open.write(row("a", "L1"));                              // a COPY is open on the table
        long t0 = System.nanoTime();
        try (TableWriter other = fx.another().writer(spec("trade", true, "L2"))) {
            other.open(new TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            other.begin(D2);
            other.begin(D2);                                     // the partition is there: nothing to do
        }
        assertTrue((System.nanoTime() - t0) / 1e9 < 5, "creating another day's partition did not queue behind the open copy");
        busy.close();
        assertEquals("1", fx.sql("SELECT count(*) FROM pg_inherits WHERE inhparent = '" + fx.schema + ".risk__trade'::regclass AND inhrelid::regclass::text LIKE '%p20261202'")
                .get(0));
    }

    @Test
    void aPooledConnectionTheDatabaseDroppedIsReplacedAndTheNextLoadWorks() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        fx.sql("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = 'drishti-lake' AND pid <> pg_backend_pid()");
        assertEquals(1, load(fx.store, spec("trade", false, "L2"), D2, row("b", "L2")));
        assertEquals(List.of("a@L1", "b@L2"), fx.read(fx.store, t));
    }

    @Test
    void aSchemaThatExistsAlreadyIsUsedAsItIs() throws Exception {
        // the fixture's schema is not made yet: make it by hand, as a site's database administrator would
        try (java.sql.Connection c = java.sql.DriverManager.getConnection(com.ash.drishtiplatform.lake.tck.DbContainers.postgresJdbcUrl(),
                com.ash.drishtiplatform.lake.tck.DbContainers.PG_USER, com.ash.drishtiplatform.lake.tck.DbContainers.PG_PASSWORD);
                java.sql.Statement s = c.createStatement()) {
            s.execute("CREATE SCHEMA " + PgNames.q(fx.schema));
        }
        assertEquals(0, load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1")));
        assertEquals(1, load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2")));
    }
}
