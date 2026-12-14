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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.read.ColumnAsk;
import com.ash.drishtiplatform.lake.read.IdMap;
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.read.LakeReader;
import com.ash.drishtiplatform.lake.read.TableSnapshot;
import com.ash.drishtiplatform.lake.read.VectorRequest;
import com.ash.drishtiplatform.lake.rowstore.Rewrite;
import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.Expr;
import com.ash.drishtiplatform.lake.spi.RowScan;
import com.ash.drishtiplatform.lake.spi.ScanRequest;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The read API over an Aerospike lake (container tests): versions, newest copy, live segments only, columns, vectors, filters, the scan. */
@Tag("containers")
class AerospikeReadContainerTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);
    static final LocalDate D2 = LocalDate.of(2026, 12, 2);

    AsFixture fx;
    LakeReader lake;

    @BeforeEach
    void up() {
        fx = new AsFixture("read");
        lake = fx.store.open(AsFixture.RUNTIME, LakeAddress.of(AsFixture.ROOT, fx.domain));
    }

    @AfterEach
    void down() {
        lake.close();
        fx.close();
    }

    WriteSpec spec(String table, boolean appends, String... loadIds) {
        return fx.spec(table, appends, loadIds);
    }

    WriteSpec spec(String table, boolean appends, String batch, Map<String, String> slice, List<String> partition, List<String> promoted, List<String> vectors,
            String... loadIds) {
        return AsFixture.spec(table, appends, batch, slice, partition, promoted, vectors, fx.domain, loadIds);
    }

    TableSnapshot latest(String table) throws Exception {
        return lake.table(table).snapshot(AsOf.LATEST).orElseThrow();
    }

    @Test
    void aTableIsListedAndItsDatesDayFilesAndIdsAreRead() throws Exception {
        assertEquals(List.of(), lake.tables());
        assertTrue(lake.table("trade").snapshot(AsOf.LATEST).isEmpty());
        load(fx.store, spec("trade", false, "L1"), D1, row("b", "L1"), row("a", "L1"), row("c", "L1"));
        load(fx.store, spec("trade", false, "L2"), D2, row("z", "L2"));
        assertEquals(List.of("trade"), lake.tables());
        assertEquals(List.of("trade"), lake.newTables(Set.of()));
        assertEquals(List.of(), lake.newTables(Set.of("trade")));
        TableSnapshot s = latest("trade");
        assertEquals(List.of(D1, D2), List.copyOf(s.dates()));
        assertEquals(1, s.version());
        assertFalse(s.deletes());
        assertEquals(1, s.day(D1).orElseThrow().files().size());
        assertEquals(3, s.day(D1).orElseThrow().files().get(0).rows());
        assertTrue(s.day(LocalDate.of(2020, 1, 1)).isEmpty());
        IdMap m = s.ids(D1);
        assertEquals(3, m.size());
        assertEquals(List.of("a", "b", "c"), List.of(m.id(0), m.id(1), m.id(2)));
        assertEquals(0, m.file("b"));
        assertEquals(-1, m.file("ABSENT"));
        assertEquals("{\"id\":\"b\"}", s.document(D1, 0, "b").orElseThrow());
        assertTrue(s.document(D1, 0, "ABSENT").isEmpty());
        assertTrue(s.document(D1, 5, "b").isEmpty());
        Map<String, String> docs = new LinkedHashMap<>();
        s.documents(D1, docs::put);
        assertEquals(Map.of("a", "{\"id\":\"a\"}", "b", "{\"id\":\"b\"}", "c", "{\"id\":\"c\"}"), docs);
        assertEquals(0, s.ids(LocalDate.of(2020, 1, 1)).size());
    }

    @Test
    void idsAreInByteOrderAndTheNewestCopyOfAnIdWins() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("b", "L1"), row("B", "L1"), row("a", "L1"), row("Z", "L1"));
        load(fx.store, spec("trade", true, "L2"), D1, row("a", "L2"), row("c", "L2"));
        TableSnapshot s = latest("trade");
        IdMap m = s.ids(D1);
        assertEquals(List.of("B", "Z", "a", "b", "c"), List.of(m.id(0), m.id(1), m.id(2), m.id(3), m.id(4)));
        assertEquals(1, m.file("a"));                    // the newest load's segment
        assertEquals(0, m.file("b"));
        Map<String, String> docs = new LinkedHashMap<>();
        s.documents(D1, docs::put);
        assertEquals(5, docs.size());
        // a copy in the older segment is still found by (file, id), as the Delta reader does
        assertTrue(s.document(D1, 0, "a").isPresent());
        assertEquals(5, s.columns(D1, List.of()).ids().length);
    }

    @Test
    void aLoadThatNeverCommittedAndAReplacedSegmentAreNeverRead() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        // rows written and not committed (a crashed load) sit in the table beside the live ones
        try (var w = fx.store.writer(spec("trade", true, "L9"))) {
            w.open(new com.ash.drishtiplatform.lake.spi.TableWriter.LoadColumns(List.of(), new boolean[0], new boolean[0], new boolean[0]));
            w.begin(D1);
            AsFixture.write(w, D1, row("ghost", "L9"), row("a", "L9"));
        }
        TableSnapshot s = latest("trade");
        IdMap m = s.ids(D1);
        assertEquals(List.of("a", "b"), List.of(m.id(0), m.id(1)));
        assertEquals("{\"id\":\"a\"}", s.document(D1, 0, "a").orElseThrow());
        // a replacing load leaves the old rows in the table until the sweep; the old segment is not read
        load(fx.store, spec("trade", false, "L2"), D1, row("c", "L2"));
        TableSnapshot after = latest("trade");
        assertEquals(1, after.ids(D1).size());
        assertEquals("c", after.ids(D1).id(0));
        assertTrue(after.document(D1, 0, "a").isEmpty());
    }

    @Test
    void anOlderVersionIsReadByVersionAndByTimeAndASweptOneIsRefused() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        Thread.sleep(20);
        Instant between = Instant.now();
        Thread.sleep(20);
        load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2"));
        var table = lake.table("trade");
        assertEquals("a", table.snapshot(AsOf.version(0)).orElseThrow().ids(D1).id(0));
        assertEquals("b", table.snapshot(AsOf.LATEST).orElseThrow().ids(D1).id(0));
        assertEquals("a", table.snapshot(AsOf.time(between)).orElseThrow().ids(D1).id(0));
        assertTrue(table.snapshot(AsOf.time(Instant.parse("2000-01-01T00:00:00Z"))).isEmpty());
        assertThrows(java.io.IOException.class, () -> table.snapshot(AsOf.version(7)));
        var ref = fx.table("trade");
        fx.store.sweep(ref, java.time.Duration.ZERO, false);
        lake.refresh();
        var e = assertThrows(Exception.class, () -> lake.table("trade").snapshot(AsOf.version(0)));
        assertTrue(e.getMessage().contains("no longer held"), e.getMessage());
        assertEquals("b", lake.table("trade").snapshot(AsOf.LATEST).orElseThrow().ids(D1).id(0));
    }

    @Test
    void aSnapshotTakenBeforeALaterLoadKeepsReadingItsOwnVersion() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        TableSnapshot held = latest("trade");
        load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2"));
        assertEquals("a", held.ids(D1).id(0));           // the rows of the replaced segment are still in the table until the sweep
        assertEquals(1, held.ids(D1).size());
    }

    @Test
    void columnsComeFromTheLogAndNumbersTextsAndNullsAreAsTheParquetStoresGiveThem() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("notional", "desk", "tags"), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted(10.5, "FX", List.of("x", "y")), row("b", "L1").promoted(null, "FX", null), row("c", "L1").promoted(3.0, null, List.of()));
        TableSnapshot snap = latest("trade");
        assertEquals(Map.of("notional", "notional", "desk", "desk", "tags", "tags"), snap.promoted());
        var b = snap.columns(D1, List.of(new ColumnAsk("notional", "notional", true), new ColumnAsk("desk", "desk", false), new ColumnAsk("tags", "tags", false),
                new ColumnAsk("gone", "gone", true), new ColumnAsk("goneText", "gone", false)));
        assertArrayEquals(new String[] {"a", "b", "c"}, b.ids());
        assertEquals(10.5, b.numbers().get("notional")[0]);
        assertTrue(Double.isNaN(b.numbers().get("notional")[1]));
        assertEquals(3.0, b.numbers().get("notional")[2]);
        assertArrayEquals(new String[] {"FX", "FX", null}, b.texts().get("desk"));
        assertArrayEquals(new String[] {"[\"x\",\"y\"]", null, "[]"}, b.texts().get("tags"));
        assertTrue(Double.isNaN(b.numbers().get("notional").length > 0 ? b.numbers().get("gone")[0] : 0));
        assertArrayEquals(new String[] {null, null, null}, b.texts().get("goneText"));
        assertSame(b.texts().get("desk")[0], b.texts().get("desk")[1]);
    }

    private static void assertSame(Object a, Object b) {
        org.junit.jupiter.api.Assertions.assertSame(a, b);
    }

    @Test
    void aPartitionColumnIsFilledAndAPartitionedDateIsOneFilePerSegment() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of("desk"), List.of(), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").part("A"), row("b", "L1").part("A"), row("c", "L1").part("B"));
        TableSnapshot snap = latest("trade");
        assertEquals(2, snap.day(D1).orElseThrow().files().size());
        var b = snap.columns(D1, List.of(new ColumnAsk("desk", "desk", false)));
        assertArrayEquals(new String[] {"A", "A", "B"}, b.texts().get("desk"));
        assertEquals(1, snap.ids(D1).file("c"));
    }

    @Test
    void vectorsAreReadWithANullElementNaNAndANullVectorAsLengthMinusOne() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of("pnl"), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted("FX").vector(1.5, Double.NaN, 3.0), row("b", "L1").promoted("RATES").vector(), row("c", "L1").promoted("FX"));
        TableSnapshot snap = latest("trade");
        assertEquals(Set.of("pnl"), snap.vectorColumns());
        Map<String, double[]> got = new LinkedHashMap<>();
        Map<String, Integer> lengths = new LinkedHashMap<>();
        Map<String, String> desks = new LinkedHashMap<>();
        snap.vectors(VectorRequest.of(D1, "pnl", List.of("desk")), (id, v, n, texts) -> {
            got.put(id, java.util.Arrays.copyOf(v, Math.max(n, 0)));
            lengths.put(id, n);
            desks.put(id, texts[0]);
        });
        assertEquals(Map.of("a", 3, "b", 0, "c", -1), lengths);
        assertEquals(1.5, got.get("a")[0]);
        assertTrue(Double.isNaN(got.get("a")[1]));
        assertEquals(3.0, got.get("a")[2]);
        assertEquals(Map.of("a", "FX", "b", "RATES", "c", "FX"), desks);
        var of = snap.vectorsOf(D1, 0, Set.of("a", "c", "ABSENT"), List.of("pnl"));
        assertEquals(Set.of("a", "c"), of.keySet());
        assertEquals(3, of.get("a").get("pnl").length);
        assertTrue(of.get("c").isEmpty());
        assertTrue(snap.vectorsOf(D1, 9, Set.of("a"), List.of("pnl")).isEmpty());
        // a file filter skips a segment
        List<String> seen = new ArrayList<>();
        snap.vectors(VectorRequest.of(D1, "pnl", List.of()).keep(f -> false), (id, v, n, t) -> seen.add(id));
        assertEquals(List.of(), seen);
    }

    @Test
    void aFloat32VectorIsWidenedExactly() throws Exception {
        var s = new com.ash.drishtiplatform.lake.spi.WriteSpec(AsFixture.RUNTIME, "aerospike", AsFixture.ROOT + "/" + fx.domain + "/trade", AsFixture.ROOT, fx.domain, "trade",
                Map.of(), Map.of(), Map.of(), false, null, Map.of(), List.of(), List.of(), List.of("v"), List.of("id"), true, true, List.of("L1"),
                new com.ash.drishtiplatform.lake.spi.WriteSpec.FileLayout("auto", 0, "auto", false, true));
        load(fx.store, s, D1, row("a", "L1").vector(0.1, 2.0));
        double[][] out = new double[1][];
        latest("trade").vectors(VectorRequest.of(D1, "v", List.of()), (id, v, n, t) -> out[0] = java.util.Arrays.copyOf(v, n));
        assertEquals((double) 0.1f, out[0][0]);
        assertEquals(2.0, out[0][1]);
    }

    @Test
    void scanFileAnswersAFilterOfEveryKindAsTheClientWould() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("notional", "desk"), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted(10.0, "FX"), row("b", "L1").promoted(20.0, "RATES"), row("c", "L1").promoted(30.0, null), row("d", "L1").promoted(null, "FX"));
        TableSnapshot snap = latest("trade");
        Map<Expr, List<String>> cases = new LinkedHashMap<>();
        cases.put(Expr.TRUE, List.of("a", "b", "c", "d"));
        cases.put(Expr.eq("desk", "FX"), List.of("a", "d"));
        cases.put(Expr.in("desk", Set.of("FX", "RATES")), List.of("a", "b", "d"));
        cases.put(Expr.isNull("desk"), List.of("c"));
        cases.put(Expr.isNull("notional"), List.of("d"));
        cases.put(Expr.between("notional", 15.0, null), List.of("b", "c"));
        cases.put(Expr.eq("notional", 10.0), List.of("a"));
        cases.put(Expr.not(Expr.eq("desk", "FX")), List.of("b", "c"));      // NOT stays the client's: a null desk is not FX, so NOT is true (as in Expr)
        cases.put(Expr.and(Expr.eq("desk", "FX"), Expr.between("notional", 5.0, 15.0)), List.of("a"));
        cases.put(Expr.or(Expr.eq("desk", "RATES"), Expr.between("notional", 25.0, null)), List.of("b", "c"));
        cases.put(Expr.or(Expr.eq("desk", "RATES"), Expr.eq("desk", "FX")), List.of("a", "b", "d"));
        cases.put(Expr.eq("nosuch", "x"), List.of());
        for (var e : cases.entrySet()) {
            List<String> ids = new ArrayList<>();
            snap.scanFile(D1, 0, List.of("id"), e.getKey(), r -> ids.add((String) r[0]));
            assertEquals(e.getValue(), ids, e.getKey().toString());
        }
        List<String> texts = new ArrayList<>();
        snap.scanFile(D1, 0, List.of("desk", "notional"), Expr.eq("desk", "RATES"), r -> texts.add(r[0] + ":" + r[1]));
        assertEquals(List.of("RATES:20.0"), texts);
        assertThrows(com.ash.drishtiplatform.lake.LakeException.class, () -> snap.scanFile(D1, 0, List.of("nosuch"), Expr.TRUE, r -> { }));
    }

    @Test
    void theStoresScanIsTheSameRowsAsTheReaderAndSkipsDatesNotAsked() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted("FX"), row("b", "L1").promoted("RATES"));
        load(fx.store, spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of(), "L2"), D2, row("z", "L2").promoted("FX"));
        var ref = fx.table("trade");
        try (RowScan scan = fx.store.scan(AsFixture.RUNTIME, ref, ScanRequest.all().columns("id", "desk").where(Expr.eq("desk", "FX")))) {
            List<String> rows = new ArrayList<>();
            while (scan.hasNext()) {
                var r = scan.next();
                rows.add(r.get("id") + ":" + r.get("desk"));
            }
            assertEquals(List.of("a:FX", "z:FX"), rows);
        }
        try (RowScan scan = fx.store.scan(AsFixture.RUNTIME, ref, ScanRequest.all().columns("id").dates(D2))) {
            assertEquals("z", scan.next().get("id"));
            assertFalse(scan.hasNext());
            assertEquals(1, scan.stats().filesSkipped());
        }
        try (RowScan scan = fx.store.scan(AsFixture.RUNTIME, ref, ScanRequest.all().columns("id").asOf(AsOf.version(0)))) {
            assertEquals("a", scan.next().get("id"));
            assertEquals("b", scan.next().get("id"));
            assertFalse(scan.hasNext());
        }
    }

    @Test
    void healthIdentityAndTheDumpHaveNoPassword() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        var h = lake.health(Instant.now());
        assertTrue(h.reachable());
        assertFalse(h.toString().toLowerCase().contains("password"), h.toString());
        var id = lake.table("trade").identity();
        assertEquals("aerospike", id.kind());
        assertTrue(id.id().startsWith(fx.domain + "/trade@"), id.id());
        assertEquals(id, lake.table("trade").identity());
        assertTrue(lake.problems().isEmpty());
    }

    @Test
    void aSnapshotHeldAcrossASweepFailsLoudlyInsteadOfReadingNothing() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        TableSnapshot held = latest("trade");
        load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2"));
        fx.store.sweep(fx.table("trade"), java.time.Duration.ZERO, false);
        var e = assertThrows(Exception.class, () -> held.ids(D1));
        assertTrue(e.getMessage().contains("no longer held"), e.getMessage());
        assertThrows(Exception.class, () -> held.documents(D1, (id, doc) -> { }));
        assertThrows(Exception.class, () -> held.document(D1, 0, "a"));
        assertThrows(Exception.class, () -> held.columns(D1, List.of()));
        assertThrows(Exception.class, () -> held.vectorsOf(D1, 0, Set.of("a"), List.of("pnl")));
        assertEquals("b", latest("trade").ids(D1).id(0));
    }

    @Test
    void aLargeInSetAndAValueWithANulByteAreAnsweredByTheClientsTest() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of(), List.of("desk"), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").promoted("FX"), row("b", "L1").promoted("RATES"));
        TableSnapshot snap = latest("trade");
        Set<String> many = new java.util.HashSet<>();
        for (int i = 0; i < 70_000; i++) {
            many.add("D" + i);
        }
        many.add("RATES");
        List<String> ids = new ArrayList<>();
        snap.scanFile(D1, 0, List.of("id"), Expr.in("desk", many), r -> ids.add((String) r[0]));
        assertEquals(List.of("b"), ids);
        ids.clear();
        snap.scanFile(D1, 0, List.of("id"), Expr.eq("desk", "F\u0000X"), r -> ids.add((String) r[0]));
        assertEquals(List.of(), ids);
        snap.scanFile(D1, 0, List.of("id"), Expr.in("desk", Set.of("F\u0000X", "FX")), r -> ids.add((String) r[0]));
        assertEquals(List.of("a"), ids);
    }

    @Test
    void oneLoadCutIntoSegmentsAndTwoLoadsAreBothReadRight() throws Exception {
        var s = spec("trade", false, null, Map.of(), List.of("desk"), List.of(), List.of(), "L1");
        load(fx.store, s, D1, row("a", "L1").part("A"), row("b", "L1").part("B"), row("c", "L1").part("C"));
        assertEquals(3, latest("trade").ids(D1).size());
        assertEquals(2, latest("trade").ids(D1).file("c"));
        var more = spec("trade", true, null, Map.of(), List.of("desk"), List.of(), List.of(), "L2");
        load(fx.store, more, D1, row("b", "L2").part("B"));
        var snap = latest("trade");
        assertEquals(3, snap.ids(D1).size());
        assertEquals(3, snap.ids(D1).file("b"));
        Map<String, String> docs = new LinkedHashMap<>();
        snap.documents(D1, docs::put);
        assertEquals(3, docs.size());
    }

    @Test
    void readersShareOneClientPerStoreAndClosingOneLeavesTheOthersAndTheScan() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        LakeReader other = fx.store.open(AsFixture.RUNTIME, LakeAddress.of(AsFixture.ROOT, fx.domain));
        assertTrue(fx.store.readerConnect() == fx.store.readerConnect() && fx.store.readerConnect() != fx.connect);
        other.close();
        assertEquals("a", latest("trade").ids(D1).id(0));
        try (RowScan scan = fx.store.scan(AsFixture.RUNTIME, fx.table("trade"), ScanRequest.all().columns("id"))) {
            assertEquals("a", scan.next().get("id"));
        }
    }

    @Test
    void aCheckpointKeepsTheIdentityAndTimeTravelAndAnotherProcessReadsFromIt() throws Exception {
        for (int i = 0; i < 4; i++) {
            load(fx.store, spec("trade", true, "L" + i), i % 2 == 0 ? D1 : D2, row("id" + i, "L" + i));
        }
        var before = lake.table("trade").identity();
        var ref = fx.table("trade");
        assertEquals(4, fx.store.checkpoint(ref));
        assertEquals(-1, fx.store.checkpoint(ref), "nothing since: nothing written");
        load(fx.store, spec("trade", true, "L9"), D1, row("last", "L9"));
        assertEquals(List.of("id0", "id2", "last"), List.copyOf(rowsOf(fx.another(), "trade", D1)));
        AerospikeStore other = fx.another();                                  // another process: its log is read from the checkpoint
        try (var otherLake = other.open(AsFixture.RUNTIME, LakeAddress.of(AsFixture.ROOT, fx.domain))) {
            assertEquals(before, otherLake.table("trade").identity(), "the identity time is the first entry's, whatever the checkpoint");
            TableSnapshot head = otherLake.table("trade").snapshot(AsOf.LATEST).orElseThrow();
            assertEquals(5, head.version());
            TableSnapshot old = otherLake.table("trade").snapshot(AsOf.version(1)).orElseThrow();
            assertEquals(1, old.version());
            assertEquals(List.of("id0"), List.of(old.ids(D1).id(0)));
            assertEquals(6, other.versions(AsFixture.RUNTIME, ref).size());
        }
        assertEquals(before, lake.table("trade").identity());
    }

    List<String> rowsOf(AerospikeStore s, String table, LocalDate date) throws Exception {
        try (var l = s.open(AsFixture.RUNTIME, LakeAddress.of(AsFixture.ROOT, fx.domain))) {
            IdMap m = l.table(table).snapshot(AsOf.LATEST).orElseThrow().ids(date);
            List<String> out = new ArrayList<>();
            for (int i = 0; i < m.size(); i++) {
                out.add(m.id(i));
            }
            return out;
        }
    }

    @Test
    void aTableOfAnotherEngineIsNotReadAsAShapedTable() {
        assertThrows(UnsupportedOperationException.class, () -> lake.foreign("x", null));
    }

    @Test
    void aRewriteKeepsTheReadersOwnOrder() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        load(fx.store, spec("trade", true, "L2"), D1, row("b", "L2"), row("a", "L2"));
        var ref = fx.table("trade");
        var before = latest("trade");
        List<String> ids = new ArrayList<>();
        before.documents(D1, (id, doc) -> ids.add(id));
        fx.store.rewrite(ref, D1, new Rewrite.Plan(Long.MAX_VALUE, true));
        lake.refresh();
        var after = latest("trade");
        assertEquals(before.ids(D1).size(), after.ids(D1).size());
        assertEquals(1, after.day(D1).orElseThrow().files().size());
        assertEquals("{\"id\":\"a\"}", after.document(D1, 0, "a").orElseThrow());
    }

    @Test
    void anIdRepeatedInsideOneLoadIsReadAsOftenAsItWasWrittenAndHasOneEntryInTheIdMap() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"), row("a", "L1"));
        TableSnapshot s = latest("trade");
        assertEquals(2, s.ids(D1).size());
        List<String> docs = new ArrayList<>();
        s.documents(D1, (id, doc) -> docs.add(id));
        assertEquals(List.of("a", "b", "a"), docs);
        List<String> scanned = new ArrayList<>();
        s.scanFile(D1, 0, List.of("id"), Expr.TRUE, r -> scanned.add((String) r[0]));
        assertEquals(List.of("a", "b", "a"), scanned);
        assertEquals("{\"id\":\"a\"}", s.document(D1, 0, "a").orElseThrow());
    }

    @Test
    void aRecordRemovedBehindTheLogIsReportedNeverReadAsAShorterDate() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
        String seg = fx.store.liveSegments(fx.table("trade")).get(0).id();
        fx.connect.client().delete(null, new com.aerospike.client.Key(fx.connect.namespace(), AsNames.set(fx.table("trade")), AsNames.row(seg, 1)));
        TableSnapshot s = latest("trade");
        var e = assertThrows(Exception.class, () -> s.documents(D1, (id, doc) -> { }));
        assertTrue(e.getMessage().contains("removed outside the lake"), e.getMessage());
        e = assertThrows(Exception.class, () -> s.columns(D1, List.of(new ColumnAsk("doc", "doc", false))));
        assertTrue(e.getMessage().contains("removed outside the lake"), e.getMessage());
    }
}
