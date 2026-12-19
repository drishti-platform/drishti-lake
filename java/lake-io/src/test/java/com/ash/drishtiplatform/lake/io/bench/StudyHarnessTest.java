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
package com.ash.drishtiplatform.lake.io.bench;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.io.bench.ReadPhases.Phases;
import com.ash.drishtiplatform.lake.io.bench.Variants.Point;
import com.ash.drishtiplatform.lake.io.bench.Variants.Variant;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The study's harness (C6) on small files: the phases add up, the values decode and convert as written, the candidates run, the lines are JSON. */
class StudyHarnessTest {

    static final MessageType SCHEMA = MessageTypeParser.parseMessageType(
            "message t { required int64 id; required binary name (STRING); optional double amount; optional boolean flag; required int32 qty; }");

    /** A snappy file of {@code rows} rows in row groups of a few hundred rows (the row-group size is small on purpose). */
    static Path write(Path file, int rows, int from) throws IOException {
        Files.createDirectories(file.getParent());
        SimpleGroupFactory f = new SimpleGroupFactory(SCHEMA);
        try (ParquetWriter<Group> w = ExampleParquetWriter.builder(new LocalOutputFile(file)).withType(SCHEMA)
                .withCompressionCodec(CompressionCodecName.SNAPPY).withRowGroupSize(8 * 1024L).withDictionaryEncoding(true).build()) {
            for (int i = from; i < from + rows; i++) {
                Group g = f.newGroup().append("id", (long) i).append("name", "name-" + (i % 50) + (i >= 900 ? "-late" : "")).append("qty", i % 7);
                if (i % 10 != 0) {
                    g.append("amount", i * 1.5);
                }
                if (i % 3 != 0) {
                    g.append("flag", i % 2 == 0);
                }
                w.write(g);
            }
        }
        return file;
    }

    @Test
    void theFourPhasesAreTimedAndTheRowsCounted(@TempDir Path dir) throws IOException {
        Path file = write(dir.resolve("a.parquet"), 1000, 0);
        Phases p = ReadPhases.file(file);
        assertThat(p.rows()).isEqualTo(1000);
        assertThat(p.files()).isEqualTo(1);
        assertThat(p.bytes()).isEqualTo(Files.size(file));
        assertThat(p.footerNs()).isPositive();
        assertThat(p.readNs()).isPositive();
        assertThat(p.decodeNs()).isPositive();
        assertThat(p.convertNs()).isPositive();
        assertThat(p.totalNs()).isEqualTo(p.footerNs() + p.readNs() + p.decodeNs() + p.convertNs());
        assertThat(p.share(p.decodeNs()) + p.share(p.readNs()) + p.share(p.footerNs()) + p.share(p.convertNs())).isCloseTo(1.0, org.assertj.core.data.Offset.offset(1e-9));
    }

    @Test
    void phasesAddAndReplayIsTheCallers() {
        Phases a = new Phases(0, 1, 2, 3, 4, 10, 100, 1);
        Phases b = a.plus(a).withReplay(5);
        assertThat(b.totalNs()).isEqualTo(5 + 2 + 4 + 6 + 8);
        assertThat(b.rows()).isEqualTo(20);
        assertThat(b.files()).isEqualTo(2);
        assertThat(Phases.ZERO.share(0)).isZero();
    }

    @Test
    void valuesDecodeAndConvertAsWritten(@TempDir Path dir) throws IOException {
        Path file = write(dir.resolve("a.parquet"), 1000, 0);
        try (var reader = org.apache.parquet.hadoop.ParquetFileReader.open(StudyInputs.plain(file), StudyInputs.options().build())) {
            var pages = reader.readNextRowGroup();
            ReadPhases.Columns cols = ReadPhases.decode(pages, SCHEMA, reader.getFooter().getFileMetaData().getCreatedBy());
            Object[][] rows = ReadPhases.convert(cols, (int) pages.getRowCount());
            assertThat(rows[0]).containsExactly(0L, "name-0", null, null, 0);          // amount null at i % 10 == 0, flag null at i % 3 == 0
            assertThat(rows[7]).containsExactly(7L, "name-7", 10.5, false, 0);
            assertThat(rows[8]).containsExactly(8L, "name-8", 12.0, true, 1);
        }
    }

    @Test
    void aFileOfSeveralRowGroupsIsReadWhole(@TempDir Path dir) throws IOException {
        Path file = write(dir.resolve("a.parquet"), 3000, 0);
        try (var reader = org.apache.parquet.hadoop.ParquetFileReader.open(StudyInputs.plain(file), StudyInputs.options().build())) {
            assertThat(reader.getFooter().getBlocks().size()).isGreaterThan(1);
        }
        assertThat(ReadPhases.file(file).rows()).isEqualTo(3000);
    }

    @Test
    void everyCandidateReadsTheSameFiles(@TempDir Path dir) throws Exception {
        List<Path> files = List.of(write(dir.resolve("a.parquet"), 3000, 0), write(dir.resolve("b.parquet"), 3000, 3000));
        Point point = Variants.pickPoint(files);
        assertThat(point).isNotNull();
        assertThat(point.column()).isEqualTo("name");
        long before = Variants.sink();
        long perPass = -1;
        for (Variant v : List.of(Variant.BASELINE, Variant.MMAP, Variant.PARALLEL_GROUPS, Variant.VECTORED)) {
            long b = Variants.sink();
            assertThat(Variants.timeNs(files, v, point, 2)).as(v.label).isPositive();
            long decoded = Variants.sink() - b;
            if (perPass < 0) {
                perPass = decoded;
            }
            assertThat(decoded).as(v.label + " decodes the same values as the baseline").isEqualTo(perPass);
        }
        assertThat(Variants.sink()).isGreaterThan(before);
        assertThat(Variants.timeNs(files, Variant.POINT_BASELINE, point, 1)).isPositive();
        assertThat(Variants.timeNs(files, Variant.DICTIONARY_FILTER, point, 1)).isPositive();
        assertThat(Variants.timeNs(files, Variant.DICTIONARY_FILTER, null, 1)).isEqualTo(-1);
        assertThat(Variant.DICTIONARY_FILTER.baseline()).isEqualTo(Variant.POINT_BASELINE);
        assertThat(Variant.MMAP.baseline()).isEqualTo(Variant.BASELINE);
        assertThat(Variant.POINT_BASELINE.baseline()).isEqualTo(Variant.POINT_BASELINE);
    }

    @Test
    void theDictionaryFilterPrunesRowGroupsTheBaselineKeeps(@TempDir Path dir) throws Exception {
        List<Path> files = List.of(write(dir.resolve("a.parquet"), 3000, 0));
        Point point = Variants.pickPoint(files);
        long b = Variants.sink();
        Variants.timeNs(files, Variant.POINT_BASELINE, point, 1);
        long statsOnly = Variants.sink() - b;
        b = Variants.sink();
        Variants.timeNs(files, Variant.DICTIONARY_FILTER, point, 1);
        long dictionary = Variants.sink() - b;
        assertThat(dictionary).isLessThanOrEqualTo(statsOnly);
    }

    @Test
    void aDeltaLogIsReplayedAddsMinusRemoves(@TempDir Path dir) throws IOException {
        Path log = Files.createDirectories(dir.resolve("_delta_log"));
        write(dir.resolve("p a.parquet"), 10, 0);
        write(dir.resolve("b.parquet"), 10, 10);
        write(dir.resolve("c.parquet"), 10, 20);
        Files.writeString(log.resolve("00000000000000000000.json"),
                "{\"protocol\":{\"minReaderVersion\":1}}\n{\"add\":{\"path\":\"p%20a.parquet\"}}\n{\"add\":{\"path\":\"b.parquet\"}}\n");
        Files.writeString(log.resolve("00000000000000000001.json"), "{\"remove\":{\"path\":\"b.parquet\"}}\n{\"add\":{\"path\":\"c.parquet\"}}\n");
        TableFiles.Found found = TableFiles.find(dir);
        assertThat(found.kind()).isEqualTo(TableFiles.Kind.DELTA);
        assertThat(ReadPhases.names(found.files())).containsExactly("c.parquet", "p a.parquet");
        assertThat(found.replayNs()).isPositive();
        assertThat(found.approximate()).isFalse();
        assertThat(found.note()).contains("2 commits");
    }

    @Test
    void aDeltaLogCleanedPastItsCheckpointIsRefusedInWords(@TempDir Path dir) throws IOException {
        Path log = Files.createDirectories(dir.resolve("_delta_log"));
        Files.writeString(log.resolve("00000000000000000010.json"), "{\"add\":{\"path\":\"x.parquet\"}}\n");
        Files.writeString(log.resolve("_last_checkpoint"), "{\"version\":10}");
        assertThatThrownBy(() -> TableFiles.find(dir)).isInstanceOf(IOException.class).hasMessageContaining("whole JSON log");
    }

    @Test
    void anIcebergTableReadsItsNewestMetadataAndListsItsData(@TempDir Path dir) throws IOException {
        Path meta = Files.createDirectories(dir.resolve("metadata"));
        Files.writeString(meta.resolve("v2.metadata.json"), "{\"snapshots\":[]}");
        Files.writeString(meta.resolve("v10.metadata.json"), "{\"snapshots\":[{},{},{}]}");
        write(dir.resolve("data/x/a.parquet"), 10, 0);
        TableFiles.Found found = TableFiles.find(dir);
        assertThat(found.kind()).isEqualTo(TableFiles.Kind.ICEBERG);
        assertThat(found.approximate()).isTrue();
        assertThat(found.note()).contains("v10.metadata.json").contains("3 snapshots").contains("floor");
        assertThat(ReadPhases.names(found.files())).containsExactly("a.parquet");
    }

    @Test
    void aFolderOfFilesIsPlain(@TempDir Path dir) throws IOException {
        write(dir.resolve("a.parquet"), 10, 0);
        Files.writeString(dir.resolve("notes.txt"), "x");
        TableFiles.Found found = TableFiles.find(dir);
        assertThat(found.kind()).isEqualTo(TableFiles.Kind.PLAIN);
        assertThat(ReadPhases.names(found.files())).containsExactly("a.parquet");
    }

    @Test
    void datasetsParseAndBadOnesAreRefused() {
        List<StudyRun.Dataset> d = StudyRun.parse("delta-10k=/x/y, frames-1m=/z");
        assertThat(d).extracting(StudyRun.Dataset::name).containsExactly("delta-10k", "frames-1m");
        assertThat(d.get(0).root()).isEqualTo(Path.of("/x/y"));
        assertThatThrownBy(() -> StudyRun.parse("nopath")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("name=path");
        assertThatThrownBy(() -> StudyRun.parse(" ")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("no dataset");
    }

    /** The smoke run: a 1K-row file through the whole study, its lines parsed back. */
    @Test
    void aSmokeRunWritesOneProfileAndSixCandidateLinesPerRun(@TempDir Path dir) throws Exception {
        write(dir.resolve("t/a.parquet"), 1000, 0);
        Path out = dir.resolve("lines.jsonl");
        StudyRun.run(StudyRun.parse("smoke=" + dir.resolve("t")), 2, 2, out);
        List<String> lines = Files.readAllLines(out);
        assertThat(lines).hasSize(2 * (1 + Variant.values().length));
        ObjectMapper json = new ObjectMapper();
        JsonNode first = json.readTree(lines.get(0));
        assertThat(first.get("kind").asText()).isEqualTo("phases");
        assertThat(first.get("dataset").asText()).isEqualTo("smoke");
        assertThat(first.get("store").asText()).isEqualTo("plain");
        assertThat(first.get("rows").asLong()).isEqualTo(1000);
        for (String k : List.of("replay_ms", "footer_ms", "read_ms", "decode_ms", "convert_ms", "heap_used_mb", "rss_mb")) {
            assertThat(first.has(k)).as(k).isTrue();
        }
        assertThat(first.get("rss_mb").asLong()).isPositive();
        JsonNode v = json.readTree(lines.get(1));
        assertThat(v.get("kind").asText()).isEqualTo("variant");
        assertThat(v.get("variant").asText()).isEqualTo("baseline");
        assertThat(v.get("ms").asDouble()).isPositive();
        assertThat(lines.stream().filter(l -> l.contains("\"variant\":\"dictionary-filter\"")).count()).isEqualTo(2);
    }
}
