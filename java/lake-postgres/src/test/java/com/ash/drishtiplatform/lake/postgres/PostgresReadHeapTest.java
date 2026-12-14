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

import static com.ash.drishtiplatform.lake.postgres.PgFixture.spec;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** No read holds a date in the heap: 200,000 rows with a 20-element vector read by every streaming read in a JVM of 256 MB. */
@Tag("containers")
class PostgresReadHeapTest {

    static final int ROWS = 200_000;
    static final int SECOND = 1_000;       // a second load (so the repeated-ids path runs) of ids the first one has
    static final LocalDate D1 = LocalDate.of(2026, 12, 1);

    @Test
    void aBigDateIsReadWithASmallHeap() throws Exception {
        try (PgFixture fx = new PgFixture("heap")) {
            var s = spec("trade", false, null, Map.of(), List.of(), List.of("notional", "desk"), List.of("pnl"), "L1");
            try (TableWriter w = fx.store.writer(s)) {
                w.open(new TableWriter.LoadColumns(s.promoted(), new boolean[] {true, false}, new boolean[] {true, true}, new boolean[2]));
                w.begin(D1);
                var out = w.newFile(D1, new String[0], "big");
                double[] v = new double[20];
                for (int i = 0; i < ROWS; i++) {
                    java.util.Arrays.fill(v, i);
                    out.write(PgFixture.row("T" + String.format("%07d", i), "L1").promoted((double) i, i % 2 == 0 ? "FX" : "RATES").vector(v).pad(i < 5_000 ? 20_000 : 0));
                }
                w.commit(D1, List.of(out.finish()));
            }
            var again = spec("trade", true, null, Map.of(), List.of(), List.of("notional", "desk"), List.of("pnl"), "L2");
            try (TableWriter w = fx.store.writer(again)) {
                w.open(new TableWriter.LoadColumns(again.promoted(), new boolean[] {true, false}, new boolean[] {true, true}, new boolean[2]));
                w.begin(D1);
                var out = w.newFile(D1, new String[0], "again");
                for (int i = 0; i < SECOND; i++) {
                    out.write(PgFixture.row("T" + String.format("%07d", i), "L2").promoted((double) i, i % 2 == 0 ? "FX" : "RATES").vector(new double[20]).pad(20_000));
                }
                w.commit(D1, List.of(out.finish()));
            }
            ProcessBuilder pb = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-Xmx256m", "-cp", System.getProperty("java.class.path"),
                    PgHeapProbe.class.getName(), DbContainers.postgresJdbcUrl(), DbContainers.PG_USER, fx.schema, D1.toString());
            pb.environment().put("PG_PROBE_PASSWORD", DbContainers.PG_PASSWORD);
            pb.redirectErrorStream(true);
            Process p = pb.start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, p.waitFor(), out);
            assertTrue(out.contains("OK " + ROWS + " " + (20L * ROWS) + " " + (ROWS / 2 - SECOND / 2) + " " + ROWS), out);
        }
    }
}
