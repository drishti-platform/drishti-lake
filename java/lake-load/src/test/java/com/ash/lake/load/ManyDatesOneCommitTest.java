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
package com.ash.lake.load;

import static org.assertj.core.api.Assertions.assertThat;

import com.ash.lake.LakeOptions;
import com.ash.lake.LakeRuntime;
import com.ash.lake.spi.RowScan;
import com.ash.lake.spi.ScanRequest;
import com.ash.lake.spi.TableRef;
import com.ash.lake.spi.TableStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A load of many business dates is ONE commit, on every store (Lake 0.9.4): the table moves once, never once a date (i9a's history seed
 * of 259 dates wrote 259 commits, and every reader saw the table move 259 times). The rows are the same as loading the dates one by one;
 * a load that fails while it writes its third date leaves the table as it was (no date of it committed); an append of a named batch
 * records every date in the one commit, so its second run skips them all; a replace of two of the dates is one more commit that leaves
 * the others alone; the undo of one file's load id takes out that date's rows only. A new Delta table names its statistics columns: its scalar
 * columns but the document and the partition columns.
 */
class ManyDatesOneCommitTest {

    static final ObjectMapper JSON = new ObjectMapper();
    static final List<String> DAYS = List.of("2026-10-20", "2026-10-21", "2026-10-22", "2026-10-23", "2026-10-24");

    @TempDir
    Path tmp;

    @AfterEach
    void reset() {
        DateWriter.failAfterFiles = 0;
        DateWriter.resetCount();
    }

    private LakeRuntime runtime() {
        return LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).build()).build();
    }

    /** One file a date in {@code folder} ({@code scenario-pv.<date>.jsonl}: the date is the file's name), {@code n} rows each. */
    private static Path days(Path folder, List<String> days, int n, long seed) throws Exception {
        for (int i = 0; i < days.size(); i++) {
            PvData.write(folder.resolve("scenario-pv." + days.get(i) + ".jsonl"), PvData.lines(n, 6, 1, seed + i));
        }
        return folder;
    }

    private static JsonNode load(LakeRuntime rt, Path tmp, String yaml, String... args) throws Exception {
        Path cfg = Files.createTempFile(tmp, "load", ".yaml");
        Files.writeString(cfg, yaml);
        Path summary = Files.createTempFile(tmp, "summary", ".json");
        List<String> a = new ArrayList<>(List.of("--config", cfg.toString(), "--summary", summary.toString(), "-q"));
        a.addAll(List.of(args));
        ByteArrayOutputStream said = new ByteArrayOutputStream();
        int code = LakeLoad.run(rt, a.toArray(new String[0]), new PrintStream(said, true, StandardCharsets.UTF_8));
        JsonNode s = Files.size(summary) == 0 ? JSON.createObjectNode() : JSON.readTree(summary.toFile());
        ((com.fasterxml.jackson.databind.node.ObjectNode) s).put("exit", code).put("said", said.toString(StandardCharsets.UTF_8));
        return s;
    }

    /** Every row as {@code date|id -> doc}, through the store's own scan. */
    private static Map<String, String> rows(LakeRuntime rt, String format, Path lake) throws Exception {
        Map<String, String> out = new TreeMap<>();
        TableStore store = Stores.of(rt, format);
        TableRef ref = new TableRef(lake.toString(), "risk", "scenario-pv");
        if (!store.exists(rt, ref)) {
            return out;
        }
        try (RowScan scan = store.scan(rt, ref, ScanRequest.all().columns("id", "business_date", "doc"))) {
            scan.forEachRemaining(r -> out.put(day(r.get(1)) + "|" + r.get(0), String.valueOf(r.get(2))));
        }
        return out;
    }

    /** A business date as ISO text, whatever form a store's scan gives (a date, or days since 1970). */
    private static String day(Object v) {
        return v instanceof Number n ? java.time.LocalDate.ofEpochDay(n.longValue()).toString() : String.valueOf(v);
    }

    private static int versions(LakeRuntime rt, String format, Path lake) throws Exception {
        TableStore store = Stores.of(rt, format);
        TableRef ref = new TableRef(lake.toString(), "risk", "scenario-pv");
        return store.exists(rt, ref) ? store.versions(rt, ref).size() : 0;
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void fiveDatesAreOneCommitWithTheRowsOfFiveLoads(String format) throws Exception {
        LakeRuntime rt = runtime();
        Path in = days(tmp.resolve("in"), DAYS, 30, 1);
        Path lake = tmp.resolve("lake");
        JsonNode s = load(rt, tmp, PvData.config(in + "/*", lake.toString(), format, "  mode: replace-date"));
        assertThat(s.path("exit").asInt()).as(s.path("said").asText() + s.path("error").asText()).isZero();
        assertThat(s.path("commit").path("commits").asInt()).as("one commit for five dates").isEqualTo(1);
        Set<Long> committed = new HashSet<>();
        s.path("commit").path("dates").forEach(d -> committed.add(d.path("version").asLong()));
        assertThat(s.path("commit").path("dates").size()).isEqualTo(5);
        assertThat(committed).as("every date has the one commit's version").hasSize(1);
        assertThat(versions(rt, format, lake)).as("the table moved once").isEqualTo(1);
        TableRef ref = new TableRef(lake.toString(), "risk", "scenario-pv");
        assertThat(Stores.of(rt, format).history(rt, ref, 10)).hasSize(1);

        // the same rows as five loads of one date each
        Path apart = tmp.resolve("apart");
        for (String d : DAYS) {
            Path one = tmp.resolve("one-" + d);
            PvData.write(one.resolve("scenario-pv." + d + ".jsonl"), PvData.lines(30, 6, 1, 1 + DAYS.indexOf(d)));
            assertThat(load(rt, tmp, PvData.config(one + "/*", apart.toString(), format, "  mode: replace-date")).path("exit").asInt()).isZero();
        }
        assertThat(versions(rt, format, apart)).isEqualTo(5);
        Map<String, String> together = rows(rt, format, lake);
        assertThat(together).hasSize(5 * 30).isEqualTo(rows(rt, format, apart));
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void aLoadThatFailsInItsThirdDateCommitsNoDate(String format) throws Exception {
        LakeRuntime rt = runtime();
        Path lake = tmp.resolve("lake");
        Path first = days(tmp.resolve("first"), List.of("2026-10-20"), 30, 7);
        assertThat(load(rt, tmp, PvData.config(first + "/*", lake.toString(), format)).path("exit").asInt()).isZero();
        Map<String, String> before = rows(rt, format, lake);
        int versionsBefore = versions(rt, format, lake);
        Path in = days(tmp.resolve("in"), DAYS, 60, 11);
        DateWriter.resetCount();
        DateWriter.failAfterFiles = 7;                     // small files: about three a date, so the stop falls in the third date
        JsonNode s = load(rt, tmp, PvData.config(in + "/*", lake.toString(), format, "  mode: replace-date",
                "  layout: {file-size-mb: 0.01}"));
        DateWriter.failAfterFiles = 0;
        assertThat(s.path("exit").asInt()).isEqualTo(1);
        assertThat(s.path("error").asText()).contains("stopped after");
        assertThat(versions(rt, format, lake)).as("nothing committed").isEqualTo(versionsBefore);
        assertThat(rows(rt, format, lake)).as("no date of the failed load is visible, the first date as it was").isEqualTo(before);
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void aBatchsSecondRunSkipsEveryDateOfItsOneCommit(String format) throws Exception {
        LakeRuntime rt = runtime();
        Path in = days(tmp.resolve("in"), DAYS.subList(0, 3), 20, 3);
        Path lake = tmp.resolve("lake");
        String cfg = PvData.config(in + "/*", lake.toString(), format, "  mode: append", "  batch-id: b1");
        JsonNode s = load(rt, tmp, cfg);
        assertThat(s.path("exit").asInt()).as(s.path("said").asText() + s.path("error").asText()).isZero();
        assertThat(versions(rt, format, lake)).isEqualTo(1);
        JsonNode again = load(rt, tmp, cfg);
        assertThat(again.path("exit").asInt()).isZero();
        int skipped = 0;
        for (JsonNode d : again.path("commit").path("dates")) {
            skipped += d.has("skipped") ? 1 : 0;
        }
        assertThat(skipped).as(again.toString()).isEqualTo(3);
        assertThat(again.path("commit").path("commits").asInt()).as("a skipped date is not a commit").isZero();
        assertThat(versions(rt, format, lake)).as("the second run committed nothing").isEqualTo(1);
        assertThat(rows(rt, format, lake)).hasSize(3 * 20);
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void aReplaceOfTwoDatesIsOneMoreCommitAndAnUndoTakesOneFilesDate(String format) throws Exception {
        LakeRuntime rt = runtime();
        Path lake = tmp.resolve("lake");
        Path in = days(tmp.resolve("in"), DAYS, 25, 5);
        assertThat(load(rt, tmp, PvData.config(in + "/*", lake.toString(), format, "  mode: replace-date"), "--run-id", "many")
                .path("exit").asInt()).isZero();
        Map<String, String> first = rows(rt, format, lake);
        Path two = days(tmp.resolve("two"), DAYS.subList(1, 3), 25, 50);
        JsonNode s = load(rt, tmp, PvData.config(two + "/*", lake.toString(), format, "  mode: replace-date"), "--run-id", "two");
        assertThat(s.path("exit").asInt()).as(s.path("error").asText()).isZero();
        assertThat(s.path("commit").path("commits").asInt()).isEqualTo(1);
        assertThat(versions(rt, format, lake)).isEqualTo(2);
        Map<String, String> second = rows(rt, format, lake);
        assertThat(second).hasSize(5 * 25);
        second.forEach((k, doc) -> {
            boolean replaced = k.startsWith(DAYS.get(1)) || k.startsWith(DAYS.get(2));
            if (!replaced) {
                assertThat(doc).as(k + " untouched").isEqualTo(first.get(k));
            }
        });

        // one file's load id of the five-date load (its rows of one date) taken out; the other dates stay
        TableRef ref = new TableRef(lake.toString(), "risk", "scenario-pv");
        Stores.of(rt, format).undo(rt, ref, "many.1", false);
        Map<String, String> after = rows(rt, format, lake);
        Set<String> datesLeft = new HashSet<>();
        after.keySet().forEach(k -> datesLeft.add(k.substring(0, 10)));
        assertThat(after).hasSize(4 * 25);
        assertThat(datesLeft).hasSize(4);
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta"})
    void aNewDeltaTableKeepsStatisticsOfItsScalarColumnsOnly(String format) throws Exception {
        LakeRuntime rt = runtime();
        Path in = days(tmp.resolve("in"), DAYS.subList(0, 1), 10, 9);
        Path lake = tmp.resolve("lake");
        assertThat(load(rt, tmp, PvData.config(in + "/*", lake.toString(), format)).path("exit").asInt()).isZero();
        Map<String, String> props = Stores.of(rt, format).properties(rt, new TableRef(lake.toString(), "risk", "scenario-pv"));
        assertThat(props).containsEntry("delta.dataSkippingStatsColumns",
                "id,LEGAL_ENTITY,DESK,TT_BOOK,TRADE_ID,QUANTITY,BASE_PV,CCY,POSITION_ID,_load_id,_source_file");   // no partition column (Spark refuses one)
    }
}
