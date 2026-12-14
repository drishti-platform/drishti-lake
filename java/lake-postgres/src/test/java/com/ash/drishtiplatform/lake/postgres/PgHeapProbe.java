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

import com.ash.drishtiplatform.lake.read.ColumnAsk;
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.read.VectorRequest;
import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.Expr;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The child JVM of {@link PostgresReadHeapTest}: reads one date of a big table through every streaming read with a heap of 256 MB and prints
 * {@code OK <documents> <vector rows> <scanned>}. A read that held the date in memory ends in an OutOfMemoryError (a non-zero exit).
 */
public final class PgHeapProbe {

    private PgHeapProbe() {
    }

    public static void main(String[] args) throws Exception {
        PgConnect connect = PgConnect.of(PgConnect.settings(Map.of("url", args[0], "user", args[1], "schema", args[2], "password-env", "PG_PROBE_PASSWORD"),
                System::getenv), System::getenv);
        PostgresStore store = PostgresStore.create(connect);
        var lake = store.open(PgFixture.RUNTIME, LakeAddress.of(PgFixture.ROOT, "risk"));
        LocalDate date = LocalDate.parse(args[3]);
        var snap = lake.table("trade").snapshot(AsOf.LATEST).orElseThrow();
        AtomicLong docs = new AtomicLong();
        snap.documents(date, (id, doc) -> docs.incrementAndGet());
        AtomicLong vecs = new AtomicLong();
        snap.vectors(VectorRequest.of(date, "pnl", List.of("desk")), (id, v, n, t) -> vecs.addAndGet(n));
        AtomicLong scanned = new AtomicLong();
        snap.scanFile(date, 0, List.of("id"), Expr.eq("desk", "FX"), r -> scanned.incrementAndGet());
        var block = snap.columns(date, List.of(new ColumnAsk("notional", "notional", true)));
        if (block.ids().length != docs.get()) {
            throw new IllegalStateException("ids " + block.ids().length + " documents " + docs.get());
        }
        System.out.println("OK " + docs + " " + vecs + " " + scanned + " " + snap.ids(date).size());
        lake.close();
    }
}
