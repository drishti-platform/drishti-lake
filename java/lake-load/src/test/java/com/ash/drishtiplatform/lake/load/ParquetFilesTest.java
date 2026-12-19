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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** JSON Lines written as Parquet by the lake's writer ({@code parquet to-parquet}) and read back by the lake's reader and by pyarrow. */
class ParquetFilesTest {

    static final Path FIX = ParquetInputTest.FIX;
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path tmp;

    private String uri(Path p) {
        return p.toUri().toString();
    }

    private List<JsonNode> lines(Path parquet) throws Exception {
        try (FileAccess io = FileAccess.local(LakeRuntime.fromProcess()); InputStream in = ParquetFiles.lines(io, uri(parquet))) {
            List<JsonNode> out = new ArrayList<>();
            for (String l : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                out.add(JSON.readTree(l));
            }
            return out;
        }
    }

    private long write(Path jsonl, Path parquet, ParquetFiles.WriteOptions o) throws Exception {
        try (FileAccess io = FileAccess.local(LakeRuntime.fromProcess())) {
            return ParquetFiles.write(io, uri(parquet), jsonl, o);
        }
    }

    /** Numbers compared as numbers (1.0 and 1.00 are the same value), everything else as it is. */
    private static void same(JsonNode a, JsonNode b, String where) {
        if (a.isNumber() && b.isNumber()) {
            assertThat(a.decimalValue().compareTo(b.decimalValue())).as(where).isZero();
        } else if (a.isObject() && b.isObject()) {
            assertThat(names(a)).as(where).isEqualTo(names(b));
            a.fieldNames().forEachRemaining(n -> same(a.get(n), b.get(n), where + "." + n));
        } else if (a.isArray() && b.isArray()) {
            assertThat(a.size()).as(where).isEqualTo(b.size());
            for (int i = 0; i < a.size(); i++) {
                same(a.get(i), b.get(i), where + "[" + i + "]");
            }
        } else {
            assertThat(a).as(where).isEqualTo(b);
        }
    }

    private static List<String> names(JsonNode o) {
        List<String> n = new ArrayList<>();
        o.fieldNames().forEachRemaining(n::add);
        return n;
    }

    @Test
    void positionsRoundTripThroughParquetAsTheSameValues() throws Exception {
        Path jsonl = tmp.resolve("pv.jsonl");
        Files.write(jsonl, PvData.lines(1000, 6, 1, 5), StandardCharsets.UTF_8);
        Path parquet = tmp.resolve("pv.parquet");
        assertThat(write(jsonl, parquet, ParquetFiles.WriteOptions.defaults())).isEqualTo(1000);
        List<JsonNode> back = lines(parquet);
        List<String> original = Files.readAllLines(jsonl);
        assertThat(back).hasSize(1000);
        for (int i = 0; i < original.size(); i++) {
            JsonNode o = JSON.readTree(original.get(i));
            JsonNode b = back.get(i);
            // the one difference: a Parquet struct has one shape, so the leg fields a leg lacked are null (and a whole number is a double in a double column)
            ((com.fasterxml.jackson.databind.node.ObjectNode) o).remove("TINY");
            for (JsonNode leg : o.path("LEGS")) {
                for (String k : List.of("LEG", "RATE", "FLAGS", "NOTIONAL")) {
                    if (!leg.has(k)) {
                        ((com.fasterxml.jackson.databind.node.ObjectNode) leg).putNull(k);
                    }
                }
            }
            for (String k : List.of("LEG", "RATE", "FLAGS", "NOTIONAL")) {
                assertThat(b.path("LEGS").get(0).has(k)).isTrue();
            }
            ((com.fasterxml.jackson.databind.node.ObjectNode) b).remove("TINY");
            same(sortLegs(o), sortLegs(b), "row " + i);
        }
    }

    /** A leg's fields in one order (the Parquet struct's), so the comparison is of values. */
    private static JsonNode sortLegs(JsonNode row) {
        com.fasterxml.jackson.databind.node.ObjectNode copy = row.deepCopy();
        com.fasterxml.jackson.databind.node.ArrayNode legs = copy.putArray("LEGS");
        for (JsonNode leg : row.path("LEGS")) {
            com.fasterxml.jackson.databind.node.ObjectNode l = legs.addObject();
            for (String k : List.of("LEG", "RATE", "FLAGS", "NOTIONAL")) {
                l.set(k, leg.get(k));
            }
        }
        return copy;
    }

    @Test
    void theTypesTheJsonRuleCanExpressRoundTrip() throws Exception {
        Path in = tmp.resolve("t.jsonl");
        Files.writeString(in, String.join("\n",
                "{\"id\":1,\"flag\":true,\"price\":1.5,\"d\":\"2026-09-30\",\"at\":\"2026-09-30T18:30:00.123456Z\",\"name\":\"café \\\"x\\\"\",\"tags\":[\"a\",\"b\"],\"leg\":{\"n\":1,\"c\":\"X\"},\"legs\":[{\"n\":1},{\"n\":2,\"m\":3}]}",
                "{\"id\":2,\"flag\":null,\"price\":2,\"d\":null,\"at\":null,\"name\":null,\"tags\":[],\"leg\":null,\"legs\":null}", "") );
        Path parquet = tmp.resolve("t.parquet");
        assertThat(write(in, parquet, ParquetFiles.WriteOptions.defaults())).isEqualTo(2);
        List<JsonNode> back = lines(parquet);
        assertThat(back.get(0).toString()).isEqualTo("{\"id\":1,\"flag\":true,\"price\":1.5,\"d\":\"2026-09-30\",\"at\":\"2026-09-30T18:30:00.123456Z\",\"name\":\"café \\\"x\\\"\","
                + "\"tags\":[\"a\",\"b\"],\"leg\":{\"n\":1,\"c\":\"X\"},\"legs\":[{\"n\":1,\"m\":null},{\"n\":2,\"m\":3}]}");
        assertThat(back.get(1).toString()).isEqualTo("{\"id\":2,\"flag\":null,\"price\":2.0,\"d\":null,\"at\":null,\"name\":null,\"tags\":[],\"leg\":null,\"legs\":null}");
        try (FileAccess io = FileAccess.local(LakeRuntime.fromProcess())) {
            assertThat(ParquetFiles.rows(io, uri(parquet))).isEqualTo(2);
            assertThat(ParquetFiles.columns(io, uri(parquet)).names()).containsExactly("id", "flag", "price", "d", "at", "name", "tags", "leg", "legs");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"zstd", "snappy", "gzip", "uncompressed"})
    void everyCodecIsWrittenAndReadBack(String codec) throws Exception {
        Path jsonl = tmp.resolve("c.jsonl");
        Files.write(jsonl, PvData.lines(200, 4, 1, 9), StandardCharsets.UTF_8);
        Path parquet = tmp.resolve("c-" + codec + ".parquet");
        assertThat(write(jsonl, parquet, new ParquetFiles.WriteOptions(codec, 1, 0))).isEqualTo(200);
        assertThat(lines(parquet)).hasSize(200);
    }

    @Test
    void aGzippedInputIsReadByItsFirstBytes() throws Exception {
        Path gz = PvData.gzip(tmp.resolve("g.jsonl.gz"), PvData.lines(50, 3, 1, 2), 1);
        Path parquet = tmp.resolve("g.parquet");
        assertThat(write(gz, parquet, ParquetFiles.WriteOptions.defaults())).isEqualTo(50);
        assertThat(lines(parquet)).hasSize(50);
    }

    @Test
    void aLineThatDoesNotFitRefusesTheFileByLineAndFieldAndLeavesNoFile() throws Exception {
        Path in = tmp.resolve("bad.jsonl");
        Files.writeString(in, "{\"a\":1,\"b\":\"x\"}\n{\"a\":2,\"b\":\"y\"}\n{\"a\":\"three\",\"b\":\"z\"}\n");
        Path parquet = tmp.resolve("bad.parquet");
        assertThatThrownBy(() -> write(in, parquet, ParquetFiles.WriteOptions.defaults())).hasMessage("bad.jsonl:3: field a: a string value where earlier lines had a long");
        // a sample: the schema from the first two lines; a third line of another kind is refused when it is written
        Path in2 = tmp.resolve("late.jsonl");
        Files.writeString(in2, "{\"a\":1}\n{\"a\":2}\n{\"a\":3,\"extra\":true}\n{\"a\":\"x\"}\n");
        assertThatThrownBy(() -> write(in2, parquet, new ParquetFiles.WriteOptions("zstd", 16, 2))).hasMessage("late.jsonl:3: field extra: a field the first 2 lines did not have");
        Path in3 = tmp.resolve("kind.jsonl");
        Files.writeString(in3, "{\"a\":1}\n{\"a\":2}\n{\"a\":\"x\"}\n");
        assertThatThrownBy(() -> write(in3, parquet, new ParquetFiles.WriteOptions("zstd", 16, 2))).hasMessageContaining("kind.jsonl:3: field a: the value \"x\" does not fit the long");
        // by default every line is read for the schema, so a field first seen late is a column, not a refusal
        Path in4 = tmp.resolve("sparse.jsonl");
        Files.writeString(in4, "{\"a\":1}\n{\"a\":2}\n{\"a\":3,\"late\":\"here\"}\n");
        assertThat(write(in4, tmp.resolve("sparse.parquet"), ParquetFiles.WriteOptions.defaults())).isEqualTo(3);
        assertThat(lines(tmp.resolve("sparse.parquet")).get(0).toString()).isEqualTo("{\"a\":1,\"late\":null}");
        try (Stream<Path> s = Files.list(tmp)) {
            assertThat(s.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("bad.parquet") || n.startsWith("late.parquet") || n.contains(".part-")))
                    .as("no partial output").isEmpty();
        }
    }

    @Test
    void theToolConvertsBothWaysAndWritesStandardOutput() throws Exception {
        Path in = tmp.resolve("tool.jsonl");
        Files.write(in, PvData.lines(30, 3, 1, 4), StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        LakeRuntime rt = LakeRuntime.fromProcess();
        Path pq = tmp.resolve("tool.parquet");
        assertThat(ParquetTool.run(rt, new String[] {"to-parquet", in.toString(), pq.toString(), "--codec", "snappy", "--row-group-mb", "1"}, new PrintStream(out),
                new PrintStream(err))).as(err.toString()).isZero();
        assertThat(err.toString()).contains("parquet: wrote 30 rows to");
        err.reset();
        assertThat(ParquetTool.run(rt, new String[] {"to-jsonl", pq.toString(), "-"}, new PrintStream(out), new PrintStream(err))).isZero();
        assertThat(out.toString(StandardCharsets.UTF_8).split("\n")).hasSize(30);
        Path gz = tmp.resolve("tool.jsonl.gz");
        assertThat(ParquetTool.run(rt, new String[] {"to-jsonl", pq.toString(), gz.toString()}, new PrintStream(out), new PrintStream(err))).isZero();
        assertThat(Files.size(gz)).isGreaterThan(10);
        out.reset();
        assertThat(ParquetTool.run(rt, new String[] {"columns", pq.toString()}, new PrintStream(out), new PrintStream(err))).isZero();
        assertThat(out.toString()).startsWith("rows 30\n").contains("POSITION_ID\tstring\tSTRING");
        err.reset();
        assertThat(ParquetTool.run(rt, new String[] {"to-jsonl", FIX.resolve("uint64.parquet").toString(), "-"}, new PrintStream(out), new PrintStream(err))).isEqualTo(1);
        assertThat(err.toString()).isEqualTo("parquet: Parquet column big is UINT64 (not read: it does not fit a signed 64-bit number)\n");
        assertThat(ParquetTool.run(rt, new String[] {"nope", "x"}, new PrintStream(out), new PrintStream(err))).isEqualTo(2);
    }

    /** pyarrow, the standard reader, reads what the lake wrote: the same rows as the lake's own reader says (uv, the pins of tools/ci/interop-pins.txt). */
    @Test
    void pyarrowReadsTheFileTheLakeWrote() throws Exception {
        Path jsonl = tmp.resolve("i.jsonl");
        Files.write(jsonl, PvData.lines(300, 5, 1, 6), StandardCharsets.UTF_8);
        for (String codec : List.of("zstd", "snappy", "gzip", "uncompressed")) {
            Path parquet = tmp.resolve("i-" + codec + ".parquet");
            write(jsonl, parquet, new ParquetFiles.WriteOptions(codec, 1, 0));
            Path script = tmp.resolve("read.py");
            Files.writeString(script, "import json, sys\nimport pyarrow.parquet as pq\nt = pq.read_table(sys.argv[1])\n"
                    + "print(json.dumps({'rows': t.num_rows, 'names': t.schema.names, 'first': t.slice(0, 1).to_pylist()[0]['POSITION_ID'], "
                    + "'sum': sum(x for x in t.column('QUANTITY').to_pylist()), 'last': t.slice(t.num_rows - 1, 1).to_pylist()[0]['LEGS'][0]['LEG']}))\n");
            JsonNode seen = pyarrow(script, parquet);
            assertThat(seen.path("rows").asInt()).isEqualTo(300);
            assertThat(seen.path("first").asText()).isEqualTo("P-1000000");
            assertThat(seen.path("names").toString()).startsWith("[\"POSITION_ID\",\"BUSINESS_DATE\"");
            long expected = 0;
            for (String l : Files.readAllLines(jsonl)) {
                expected += JSON.readTree(l).path("QUANTITY").asLong();
            }
            assertThat(seen.path("sum").asLong()).isEqualTo(expected);
            assertThat(seen.path("last").asInt()).isEqualTo(1);
        }
    }

    private JsonNode pyarrow(Path script, Path parquet) throws Exception {
        String uv = Files.isExecutable(Path.of(System.getProperty("user.home"), ".local/bin/uv")) ? Path.of(System.getProperty("user.home"), ".local/bin/uv").toString() : "uv";
        String pin = null;
        for (String l : Files.readAllLines(ParquetInputTest.FIX.resolve("../../../tools/ci/interop-pins.txt").normalize())) {
            if (l.startsWith("pyarrow==")) {
                pin = l.strip();
            }
        }
        assertThat(pin).as("pyarrow pin in tools/ci/interop-pins.txt").isNotNull();
        Path out = tmp.resolve("py.out");
        Path err = tmp.resolve("py.err");
        Process p = null;
        for (boolean offline : new boolean[] {true, false}) {
            List<String> cmd = new ArrayList<>(List.of(uv, "run", "--quiet", "--no-project"));
            if (offline) {
                cmd.add("--offline");
            }
            cmd.addAll(List.of("--with", pin, "python", "-I", script.toString(), parquet.toString()));
            p = new ProcessBuilder(cmd).redirectOutput(out.toFile()).redirectError(err.toFile()).start();
            if (!p.waitFor(180, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                throw new AssertionError("pyarrow did not answer in 180 s");
            }
            if (p.exitValue() == 0) {
                break;
            }
        }
        assertThat(p.exitValue()).as(Files.readString(err)).isZero();
        return JSON.readTree(Files.readString(out));
    }
}
