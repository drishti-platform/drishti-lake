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
import com.ash.drishtiplatform.lake.read.ColumnAsk;
import com.ash.drishtiplatform.lake.read.ColumnBlock;
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.spi.AsOf;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A Delta date of several files read as columns (one file a thread): the rows, their order and every value are those of the documents. */
class DeltaColumnsTest {

    @TempDir
    Path tmp;

    private static final ObjectMapper JSON = new ObjectMapper();

    /** One load of {@code n} positions whose ids start at {@code first} (a later load of an id already written hides the older copy). */
    private void load(LakeRuntime rt, Path lake, int load, int first, int n) throws IOException {
        Path in = Files.createDirectories(tmp.resolve("in-" + load));
        List<String> lines = PvData.lines(n, 2, 1, load).stream().map(l -> l.replace("\"P-1", "\"P-" + first)).toList();
        PvData.byDate(in, lines);
        Path file = Files.writeString(tmp.resolve("load-" + load + ".yaml"), PvData.config(in + "/*", lake.toString(), "delta") + "\n  mode: append\n");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertThat(LakeLoad.run(rt, new String[] {"--config", file.toString(), "-q"}, new PrintStream(out))).as(out.toString()).isEqualTo(LakeLoad.OK);
    }

    @Test
    void severalFilesReadAtOnceKeepTheOrderAndValuesOfTheDocuments() throws Exception {
        LakeRuntime rt = LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).build()).build();
        Path lake = tmp.resolve("lake");
        for (int l = 1; l <= 5; l++) {
            load(rt, lake, l, 10 + l, 40 + l);                 // five files, ids of their own
        }
        load(rt, lake, 6, 13, 20);                             // a newer copy of twenty ids of the third load: those rows are read from it
        try (var reader = Stores.of(rt, "delta").open(rt, LakeAddress.of(lake.toString(), "risk"))) {
            var s = reader.table("scenario-pv").snapshot(AsOf.LATEST).orElseThrow();
            LocalDate d = s.dates().iterator().next();
            assertThat(s.day(d).orElseThrow().files()).as("a date of several files").hasSize(6);
            List<String> ids = new ArrayList<>();
            List<JsonNode> docs = new ArrayList<>();
            s.documents(d, (id, json) -> {
                ids.add(id);
                try {
                    docs.add(JSON.readTree(json));
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
            ColumnBlock c = s.columns(d, List.of(new ColumnAsk("DESK", "DESK", false), new ColumnAsk("TRADE_ID", "TRADE_ID", false),
                    new ColumnAsk("BASE_PV", "BASE_PV", true)));
            assertThat(c.ids()).as("the rows in file order, an id once").containsExactlyElementsOf(ids);
            assertThat(ids).hasSize(41 + 42 + 43 + 44 + 45);
            for (int i = 0; i < ids.size(); i++) {
                JsonNode doc = docs.get(i);
                assertThat(c.texts().get("DESK")[i]).isEqualTo(doc.path("DESK").asText());
                assertThat(c.texts().get("TRADE_ID")[i]).isEqualTo(doc.path("TRADE_ID").asText());
                assertThat(c.numbers().get("BASE_PV")[i]).isEqualTo(doc.path("BASE_PV").asDouble());
            }
            assertThat(c.texts().get("DESK")[0]).as("a repeated text is one string").isSameAs(c.texts().get("DESK")[java.util.stream.IntStream
                    .range(1, ids.size()).filter(i -> c.texts().get("DESK")[i].equals(c.texts().get("DESK")[0])).findFirst().orElse(0)]);
        }
    }
}
