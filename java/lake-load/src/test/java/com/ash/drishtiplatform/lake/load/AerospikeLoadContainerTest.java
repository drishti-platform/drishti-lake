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
package com.ash.drishtiplatform.lake.load;

import static org.assertj.core.api.Assertions.assertThat;

import com.ash.drishtiplatform.lake.LakeOptions;
import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The loader into Aerospike (container test): a load names the cluster by the root of its path (settings from the runtime), a second load
 * of the same dates adds to them, and the store is one per cluster however many loads run.
 */
@Tag("containers")
class AerospikeLoadContainerTest {

    @TempDir
    Path tmp;

    private int load(LakeRuntime rt, Path cfg) throws Exception {
        Path summary = Files.createTempFile(tmp, "summary", ".json");
        ByteArrayOutputStream said = new ByteArrayOutputStream();
        int code = LakeLoad.run(rt, new String[] {"--config", cfg.toString(), "--summary", summary.toString(), "-q"}, new PrintStream(said, true, StandardCharsets.UTF_8));
        assertThat(code).as(said.toString(StandardCharsets.UTF_8) + Files.readString(summary)).isEqualTo(0);
        return code;
    }

    @Test
    void loadsAddAndTheTableIsOneStore() throws Exception {
        DbContainers.Endpoint e = DbContainers.aerospike();
        String root = "aerospike://" + e.host() + ":" + e.port() + "/" + DbContainers.AEROSPIKE_NAMESPACE;
        String domain = "ld" + Long.toString(System.nanoTime(), 36);
        LakeRuntime rt = LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).set(LakeOptions.BUSINESS_ZONE, "UTC").build()).build();
        Path in = Files.createDirectories(tmp.resolve("in"));
        Files.write(in.resolve("pv.2026-12-01.jsonl"), List.of("{\"POSITION_ID\":\"P1\",\"DESK\":\"FX\"}", "{\"POSITION_ID\":\"P2\",\"DESK\":\"R\"}"));
        Path cfg = Files.writeString(tmp.resolve("load.yaml"), "source: {files: '" + in + "/*.jsonl', id: POSITION_ID, promote: [DESK]}\n"
                + "target: {format: aerospike, path: '" + root + "/" + domain + "/scenario-pv', domain: " + domain + ", kind: scenario-pv, mode: append}\n");
        assertThat(load(rt, cfg)).isEqualTo(0);
        assertThat(load(rt, cfg)).isEqualTo(0);                              // an append without a batch adds the day's rows again
        var store = Stores.builtIn("aerospike");
        TableRef ref = new TableRef(root, domain, "scenario-pv");
        assertThat(store.exists(rt, ref)).isTrue();
        assertThat(store.dates(rt, ref)).isEqualTo(new java.util.TreeMap<>(Map.of(LocalDate.of(2026, 12, 1), 4L)));
        assertThat(store.versions(rt, ref)).hasSize(2);
        assertThat(Stores.of(rt, "aerospike")).isSameAs(Stores.builtIn("aerospike"));
        assertThat(com.ash.drishtiplatform.lake.aerospike.AerospikeLakes.create().tables(rt, root)).contains(domain + "/scenario-pv");
    }
}
