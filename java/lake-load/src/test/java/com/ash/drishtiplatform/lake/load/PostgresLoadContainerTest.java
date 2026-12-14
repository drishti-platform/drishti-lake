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

/** The loader into PostgreSQL (container test): a NUL byte in a text is a counted row reject, never a failed load; the other rows are loaded. */
@Tag("containers")
class PostgresLoadContainerTest {

    @TempDir
    Path tmp;

    @Test
    void aTextWithANulByteIsACountedRejectAndTheOtherRowsLoad() throws Exception {
        String schema = DbContainers.uniqueName("loadnul");
        String root = "postgresql://" + DbContainers.postgresJdbcUrl().substring("jdbc:postgresql://".length()) + "/" + schema;
        LakeRuntime rt = LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).set(LakeOptions.BUSINESS_ZONE, "UTC").build())
                .settings(Map.of("postgres.user", DbContainers.PG_USER, "postgres.password-env", "LOADNUL_PG_PASSWORD", "LOADNUL_PG_PASSWORD", DbContainers.PG_PASSWORD)).build();
        Path in = Files.createDirectories(tmp.resolve("in"));
        Files.write(in.resolve("pv.2026-12-01.jsonl"), List.of("{\"POSITION_ID\":\"P1\",\"DESK\":\"FX\"}", "{\"POSITION_ID\":\"P2\",\"DESK\":\"R\\u0000X\"}",
                "{\"POSITION_ID\":\"P3\\u0000\",\"DESK\":\"FX\"}", "{\"POSITION_ID\":\"P4\",\"DESK\":\"FX\"}"));
        Path cfg = Files.writeString(tmp.resolve("load.yaml"), "source: {files: '" + in + "/*.jsonl', id: POSITION_ID, promote: [DESK]}\n"
                + "target: {format: postgres, path: '" + root + "/risk/scenario-pv', domain: risk, kind: scenario-pv}\n");
        ByteArrayOutputStream said = new ByteArrayOutputStream();
        Path summary = tmp.resolve("summary.json");
        int code = LakeLoad.run(rt, new String[] {"--config", cfg.toString(), "--summary", summary.toString(), "-q"}, new PrintStream(said, true, StandardCharsets.UTF_8));
        String text = Files.readString(summary);
        assertThat(code).as(said.toString(StandardCharsets.UTF_8) + text).isIn(0, 2);       // 2: partial (some rows rejected)
        assertThat(text).contains("\"accepted\"").contains("0x00");
        var store = Stores.builtIn("postgres");
        TableRef ref = new TableRef(root, "risk", "scenario-pv");
        assertThat(store.dates(rt, ref)).isEqualTo(java.util.TreeMap.class.cast(new java.util.TreeMap<>(Map.of(LocalDate.of(2026, 12, 1), 2L))));
    }
}
