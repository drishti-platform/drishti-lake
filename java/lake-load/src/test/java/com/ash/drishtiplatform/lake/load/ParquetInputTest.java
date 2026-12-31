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
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.spi.Row;
import com.ash.drishtiplatform.lake.spi.RowScan;
import com.ash.drishtiplatform.lake.spi.ScanRequest;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A {@code .parquet} input is turned into JSON Lines at the edge and loaded by the one loader: the tables of a Parquet file and of its JSON
 * Lines twin (tck/fixtures/parquet, whose twins are formatted from the values given to the Parquet writer) are the same, whatever the store.
 */
class ParquetInputTest {

    static final Path FIX = Path.of(System.getProperty("user.dir")).resolve("../../tck/fixtures/parquet").normalize();

    @TempDir
    Path tmp;

    private LakeRuntime runtime() {
        return LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).build()).build();
    }

    private static String config(String files, String lake, String format, String id) {
        return config(files, lake, format, id, "  promote: [DESK, QUANTITY]\n  vectors: [SCENARIO_PV]\n");
    }

    private static String config(String files, String lake, String format, String id, String columns) {
        return "source:\n  files: '" + files + "'\n  id: " + id + "\n" + columns
                + "target:\n  format: " + format + "\n  path: '" + lake + "/risk/scenario-pv'\n  domain: risk\n  kind: scenario-pv\n";
    }

    private JsonNode load(String yaml) throws Exception {
        return LakeLoadTest.load(tmp, yaml);
    }

    /** Every row of the table through the store SPI, ordered by date and id: the same question for every store. */
    private List<Map<String, Object>> dump(String format, Path lake) throws Exception {
        LakeRuntime rt = runtime();
        List<Map<String, Object>> out = new ArrayList<>();
        try (RowScan s = Stores.of(rt, format).scan(rt, new TableRef(lake.toString(), "risk", "scenario-pv"), ScanRequest.all())) {
            s.forEachRemaining(r -> {
                Map<String, Object> m = r.asMap();
                m.remove("_load_id");                  // the run's id and the input's file name differ by design
                m.remove("_source_file");
                out.add(m);
            });
        }
        out.sort((a, b) -> (String.valueOf(a.get("business_date")) + a.get("id")).compareTo(String.valueOf(b.get("business_date")) + b.get("id")));
        return out;
    }

    private Path copy(Path from, Path folder, String as) throws Exception {
        Files.createDirectories(folder);
        return Files.copy(from, folder.resolve(as));
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void aParquetFileLoadsAsItsJsonLinesTwinDoesOnEveryStore(String format) throws Exception {
        copy(FIX.resolve("pv-1000.2026-10-27.parquet"), tmp.resolve("a"), "pv-1000.2026-10-27.parquet");
        copy(FIX.resolve("pv-1000.2026-10-27.jsonl"), tmp.resolve("b"), "pv-1000.2026-10-27.jsonl");
        JsonNode a = load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-a").toString(), format, "POSITION_ID"));
        JsonNode b = load(config(tmp.resolve("b") + "/*", tmp.resolve("lake-b").toString(), format, "POSITION_ID"));
        assertThat(a.path("exit").asInt()).as(a.toString()).isZero();
        assertThat(b.path("exit").asInt()).as(b.toString()).isZero();
        assertThat(a.path("accepted").asLong()).isEqualTo(1000).isEqualTo(b.path("accepted").asLong());
        assertThat(a.path("rows").toString()).isEqualTo(b.path("rows").toString());
        assertThat(a.path("files").get(0).path("compression").asText()).isEqualTo("parquet");
        assertThat(a.path("parquet").path("rows").asLong()).isEqualTo(1000);
        assertThat(a.path("parquet").path("files").asLong()).isEqualTo(1);
        assertThat(b.has("parquet")).as("a load of JSON Lines only keeps its report as it was").isFalse();
        List<Map<String, Object>> da = dump(format, tmp.resolve("lake-a"));
        List<Map<String, Object>> db = dump(format, tmp.resolve("lake-b"));
        assertThat(da).hasSize(1000);
        assertThat(da).isEqualTo(db);
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void everyTypeLoadsAsItsTwinDoes(String format) throws Exception {
        copy(FIX.resolve("types.parquet"), tmp.resolve("a"), "types.2026-10-27.parquet");
        copy(FIX.resolve("types.jsonl"), tmp.resolve("b"), "types.2026-10-27.jsonl");
        JsonNode a = load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-a").toString(), format, "id", "  promote: [s]\n"));
        JsonNode b = load(config(tmp.resolve("b") + "/*", tmp.resolve("lake-b").toString(), format, "id", "  promote: [s]\n"));
        assertThat(a.path("exit").asInt()).as(a.toString()).isEqualTo(2);       // done, with the one row whose id is null refused (in both)
        assertThat(b.path("exit").asInt()).isEqualTo(2);
        assertThat(a.path("accepted").asLong()).isEqualTo(49);               // the row whose id is null is refused, in both
        assertThat(a.path("rejected").asLong()).isEqualTo(b.path("rejected").asLong()).isEqualTo(1);
        assertThat(dump(format, tmp.resolve("lake-a"))).isEqualTo(dump(format, tmp.resolve("lake-b")));
        // the report says what the Parquet cost: nanoseconds cut to microseconds, non-finite numbers made null, a wide decimal held as a double
        JsonNode p = a.path("parquet");
        assertThat(p.path("nanosecondsCut").asLong()).isEqualTo(39);
        assertThat(p.path("nonFiniteAsNull").asLong()).isGreaterThan(0);
        assertThat(p.path("wideDecimalColumns").asLong()).isEqualTo(1);
        assertThat(p.path("notes").toString()).contains("nanosecond values cut to microseconds").contains("decimal column wider than 15 digits is stored as doubles");
    }

    @Test
    void theJsonLinesOfTheTrickyCellsAreTheRule() throws Exception {
        try (FileAccess io = FileAccess.local(runtime()); InputStream in = ParquetFiles.lines(io, FIX.resolve("types.parquet").toUri().toString())) {
            String[] lines = new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n");
            assertThat(lines).hasSize(50);
            assertThat(lines[0]).contains("\"d38\":1234567890123456.1234567891")          // a decimal keeps its exact digits on the way out
                    .contains("\"f32\":0.1,").contains("\"ts_ns\":\"2023-11-14T22:13:20.123456Z\"").contains("\"ts_us\":\"2023-11-14T22:13:20\",")
                    .contains("\"m_is\":[{\"key\":0,\"value\":\"v0\"}]").contains("\"s\":\"café \\\"0\\\"\\n–\u00fc\"");
            assertThat(lines[1]).contains("\"ts_ns\":\"1969-12-31T23:59:59.999998Z\"").contains("\"f64\":null").contains("\"ts_ms\":\"2023-11-15T22:13:20.123000Z\"");
            assertThat(lines[2]).contains("\"f64\":null").contains("\"ts_ns\":\"1938-04-24T22:13:19.999999Z\"");
            assertThat(lines[3]).startsWith("{\"id\":null,\"b\":null,");
        }
    }

    @Test
    void aWideDecimalIsADoubleOnceLoadedExactlyAsAJsonLinesNumberIs() throws Exception {
        copy(FIX.resolve("types.parquet"), tmp.resolve("a"), "types.2026-10-27.parquet");
        JsonNode a = load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-a").toString(), "delta", "id", "  promote: [s]\n"));
        assertThat(a.path("exit").asInt()).as(a.toString()).isEqualTo(2);
        Map<String, Object> row = dump("delta", tmp.resolve("lake-a")).stream().filter(r -> "0".equals(String.valueOf(r.get("id")))).findFirst().orElseThrow();
        String doc = (String) row.get("doc");
        double stored = new com.fasterxml.jackson.databind.ObjectMapper().readTree(doc).path("d38").asDouble();
        assertThat(stored).isEqualTo(Double.parseDouble("1234567890123456.1234567891"));
        assertThat(new java.math.BigDecimal(stored).compareTo(new java.math.BigDecimal("1234567890123456.1234567891"))).isNotZero();
    }

    @Test
    void aFileThatHasNoJsonFormIsRefusedByNameAndNothingIsLoaded() throws Exception {
        copy(FIX.resolve("uint64.parquet"), tmp.resolve("a"), "u.2026-10-27.parquet");
        JsonNode s = load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-a").toString(), "delta", "id"));
        assertThat(s.path("exit").asInt()).isNotZero();
        assertThat(s.toString() + s.path("said").asText()).contains("column big is UINT64");
        assertThat(Files.exists(tmp.resolve("lake-a/risk/scenario-pv/_delta_log"))).isFalse();
    }

    @Test
    void aParquetMemberOfAnArchiveIsSkippedWithTheArchivesNote() throws Exception {
        Path zip = tmp.resolve("pv.2026-10-27.zip");
        try (ZipOutputStream z = new ZipOutputStream(Files.newOutputStream(zip))) {
            z.putNextEntry(new ZipEntry("a.jsonl"));
            z.write(String.join("\n", PvData.lines(3, 3, 1, 1)).getBytes(StandardCharsets.UTF_8));
            z.closeEntry();
            z.putNextEntry(new ZipEntry("b.parquet"));
            z.write(Files.readAllBytes(FIX.resolve("with-ids.parquet")));
            z.closeEntry();
        }
        LakeRuntime rt = runtime();
        try (FileAccess io = new FileAccess(rt, com.ash.drishtiplatform.lake.io.S3Settings.from(rt, Map.of()), com.ash.drishtiplatform.lake.iceberg.io.Relocation.none(), null)) {
            Archives.Plan plan = Archives.plan(io, zip.toString(), Files.size(zip), null, com.ash.drishtiplatform.lake.common.ArchiveCaps.from(rt.options().lookup()), LocalDate.parse("2026-12-31"));
            assertThat(plan.notes()).anyMatch(n -> n.contains("b.parquet") && n.contains("skipped (not JSON Lines)"));
            assertThat(plan.members()).hasSize(1);
        }
    }

    @Test
    void tenThousandRowsLoadFromParquetAndFromTheirJsonLinesTwin() throws Exception {
        List<String> lines = PvData.lines(10_000, 4, 1, 3);
        Path source = PvData.write(tmp.resolve("src/pv.2026-10-27.jsonl"), lines);
        Path parquet = tmp.resolve("a/pv.2026-10-27.parquet");
        Files.createDirectories(parquet.getParent());
        Path jsonl = tmp.resolve("b/pv.2026-10-27.jsonl");              // the twin: what the Parquet file means (its rows with every column, absent ones null)
        Files.createDirectories(jsonl.getParent());
        LakeRuntime rt = runtime();
        try (FileAccess io = FileAccess.local(rt)) {
            assertThat(ParquetFiles.write(io, parquet.toUri().toString(), source, ParquetFiles.WriteOptions.defaults())).isEqualTo(10_000);
            assertThat(ParquetFiles.rows(io, parquet.toUri().toString())).isEqualTo(10_000);
            try (InputStream in = ParquetFiles.lines(io, parquet.toUri().toString()); OutputStream out = Files.newOutputStream(jsonl)) {
                in.transferTo(out);
            }
        }
        load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-warm-a").toString(), "delta", "POSITION_ID"));      // one load of each first (JIT, caches), untimed
        load(config(tmp.resolve("b") + "/*", tmp.resolve("lake-warm-b").toString(), "delta", "POSITION_ID"));
        long t0 = System.nanoTime();
        JsonNode a = load(config(tmp.resolve("a") + "/*", tmp.resolve("lake-a").toString(), "delta", "POSITION_ID"));
        long parquetMs = (System.nanoTime() - t0) / 1_000_000;
        t0 = System.nanoTime();
        JsonNode b = load(config(tmp.resolve("b") + "/*", tmp.resolve("lake-b").toString(), "delta", "POSITION_ID"));
        long jsonlMs = (System.nanoTime() - t0) / 1_000_000;
        assertThat(a.path("exit").asInt()).as(a.toString()).isZero();
        assertThat(a.path("accepted").asLong()).isEqualTo(10_000).isEqualTo(b.path("accepted").asLong());
        assertThat(dump("delta", tmp.resolve("lake-a"))).isEqualTo(dump("delta", tmp.resolve("lake-b")));
        System.out.println("PARQUET-BASELINE 10000 rows: Parquet load " + parquetMs + " ms, JSONL twin load " + jsonlMs + " ms, Parquet file "
                + Files.size(parquet) + " bytes, JSONL " + Files.size(jsonl) + " bytes (pv lines " + Files.size(source) + "), largest row group " + a.path("parquet").path("largestRowGroupBytes").asLong() + " bytes");
    }
}
