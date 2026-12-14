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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.rowstore.LogEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The log's compare-and-set (containers): two writers racing for one version, and many appends that all land in order. */
@Tag("containers")
class AsLogBackendContainerTest {

    @Test
    void oneOfTwoWritersRacingForAVersionWinsAndTheOtherIsToldSo() throws Exception {
        try (AsFixture fx = new AsFixture("race"); AsConnect second = AsFixture.connect(Map.of())) {
            AsLogBackend a = new AsLogBackend(fx.connect, fx.domain + "/t");
            AsLogBackend b = new AsLogBackend(second, fx.domain + "/t");
            assertEquals(List.of(), a.entries(0));
            LogEntry e0 = entry(0);
            assertTrue(a.append(-1, e0));
            assertFalse(b.append(-1, entry(0)));                          // version 0 is taken
            assertFalse(b.append(3, entry(4)));                           // a head that is not the newest: refused
            assertEquals(1, b.entries(0).size());
            assertEquals(-1, a.checkpoint());
            a.checkpointed(0);
            assertEquals(0, b.checkpoint());
        }
    }

    @Test
    void manyWritersAppendingGetOneVersionEachAndTheLogIsInOrder() throws Exception {
        try (AsFixture fx = new AsFixture("many")) {
            AsLogBackend log = new AsLogBackend(fx.connect, fx.domain + "/t");
            ExecutorService pool = Executors.newFixedThreadPool(4);
            List<Future<Integer>> wins = new ArrayList<>();
            for (int w = 0; w < 4; w++) {
                wins.add(pool.submit(() -> {
                    int won = 0;
                    for (int i = 0; i < 25; i++) {
                        while (true) {
                            long head = log.entries(0).size() - 1;
                            if (log.append(head, entry(head + 1))) {
                                won++;
                                break;
                            }
                        }
                    }
                    return won;
                }));
            }
            int total = 0;
            for (Future<Integer> f : wins) {
                total += f.get();
            }
            pool.shutdown();
            assertEquals(100, total);
            List<LogEntry> all = log.entries(0);
            assertEquals(100, all.size());
            for (int i = 0; i < all.size(); i++) {
                assertEquals(i, all.get(i).version());
            }
            assertEquals(20, log.entries(80).size());
        }
    }

    private static LogEntry entry(long version) {
        return new LogEntry(version, 0L, "append", List.of(), List.of(), null, List.of(), List.of(), Map.of(), Map.of());
    }
}
