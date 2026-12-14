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
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.rowstore.LogEntry;
import com.ash.drishtiplatform.lake.spi.TableRef;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The log's PostgreSQL backend (container tests): the compare-and-set on the head, writers racing for it, and the segment log's behaviour
 * the memory suite proves (concurrent appends all land, a lost replace, time travel, a sweep's cut) run on PostgreSQL.
 */
@Tag("containers")
class PgLogBackendContainerTest {

    static final LocalDate D1 = LocalDate.of(2026, 12, 1);

    PgFixture fx;
    TableRef t;

    @BeforeEach
    void up() throws Exception {
        fx = new PgFixture("logbackend");
        t = fx.table("trade");
        PgLogBackend.ensureInfrastructure(fx.connect);
    }

    @AfterEach
    void down() {
        fx.close();
    }

    private static LogEntry entry(long version) {
        return new LogEntry(version, 1000 + version, "append", List.of(D1), List.of("L" + version), null, List.of(), List.of(), null, null);
    }

    @Test
    void anEntryIsAppendedOnlyWhenTheHeadIsWhatTheWriterSaw() throws Exception {
        PgLogBackend b = new PgLogBackend(fx.connect, "risk/trade");
        assertEquals(List.of(), b.entries(0));
        assertTrue(b.append(-1, entry(0)));
        assertFalse(b.append(-1, entry(0)), "the head moved: the second writer of version 0 loses");
        assertFalse(b.append(5, entry(6)), "a head the log never had");
        assertTrue(b.append(0, entry(1)));
        assertEquals(List.of(0L, 1L), b.entries(0).stream().map(LogEntry::version).toList());
        assertEquals(List.of(1L), b.entries(1).stream().map(LogEntry::version).toList());
        assertEquals("L1", b.entries(1).get(0).loads().get(0));
    }

    @Test
    void tablesKeepTheirOwnLogsInOneLogTable() throws Exception {
        PgLogBackend a = new PgLogBackend(fx.connect, "risk/a");
        PgLogBackend c = new PgLogBackend(fx.connect, "risk/c");
        assertTrue(a.append(-1, entry(0)));
        assertTrue(c.append(-1, entry(0)));
        assertEquals(1, a.entries(0).size());
        assertEquals(1, c.entries(0).size());
    }

    @Test
    void manyWritersRacingForOneVersionHaveExactlyOneWinner() throws Exception {
        int writers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger wins = new AtomicInteger();
        List<Future<?>> done = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            PgLogBackend b = new PgLogBackend(PgFixture.connect(fx.schema), "risk/race");
            done.add(pool.submit(() -> {
                go.await();
                if (b.append(-1, entry(0))) {
                    wins.incrementAndGet();
                }
                return null;
            }));
        }
        go.countDown();
        for (Future<?> f : done) {
            f.get();
        }
        pool.shutdown();
        assertEquals(1, wins.get());
        assertEquals(1, new PgLogBackend(fx.connect, "risk/race").entries(0).size());
    }

    @Test
    void fourAppendsOfOneDateByWritersAtOnceAllLand() throws Exception {
        load(fx.store, spec("trade", false, "L0"), D1, row("base", "L0"));
        int writers = 4;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<Long>> done = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            int n = i;
            PostgresStore mine = fx.another();
            done.add(pool.submit(() -> {
                go.await();
                return load(mine, spec("trade", true, "A" + n), D1, row("r" + n, "A" + n));
            }));
        }
        go.countDown();
        List<Long> versions = new ArrayList<>();
        for (Future<Long> f : done) {
            versions.add(f.get());
        }
        pool.shutdown();
        assertEquals(List.of(1L, 2L, 3L, 4L), versions.stream().sorted().toList(), "every append got a version of its own");
        assertEquals(List.of("A0", "A1", "A2", "A3", "L0").size(), fx.read(fx.store, t).stream().map(x -> x.substring(x.indexOf('@') + 1)).distinct().count());
        assertEquals(5, fx.store.liveSegments(t).size());
    }

    @Test
    void theSweepsCutIsAnEntryOfTheLogAndTimeTravelBeforeItIsRefused() throws Exception {
        load(fx.store, spec("trade", false, "L1"), D1, row("a", "L1"));
        Thread.sleep(20);
        load(fx.store, spec("trade", false, "L2"), D1, row("b", "L2"));
        Thread.sleep(20);
        var r = fx.store.sweep(t, java.time.Duration.ZERO, false);
        assertEquals(1, r.cut(), "versions before the newest are no longer held");
        assertEquals(1, r.dropped().size(), "the replaced segment's rows went");
        assertEquals(List.of("b@L2"), fx.read(fx.store, t));
        assertEquals("sweep", fx.store.history(PgFixture.RUNTIME, t, 1).get(0).operation());
        assertTrue(assertThrowsIo(() -> fx.store.log(t).snapshot(0)).contains("no longer held"));
        assertEquals(1, fx.count("risk__trade"));
        assertEquals(Map.of(D1, 1L), fx.store.dates(PgFixture.RUNTIME, t));
    }

    private static String assertThrowsIo(org.junit.jupiter.api.function.Executable e) {
        return org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class, e).getMessage();
    }
}
