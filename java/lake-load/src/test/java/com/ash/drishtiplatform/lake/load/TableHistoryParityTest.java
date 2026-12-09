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

import com.ash.drishtiplatform.lake.LakeOptions;
import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableProperties;
import com.ash.drishtiplatform.lake.spi.TableProtocol;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableStore;
import com.ash.drishtiplatform.lake.spi.TableVersion;
import com.ash.drishtiplatform.lake.tck.DeltaRs;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * L-T4 (i9b, decision L2): the Lake API's history, protocol and properties ({@link TableStore#history}, {@link TableStore#protocol},
 * {@link TableStore#properties}) answer alike on Delta, Iceberg and the files store after three commits, and Delta's answer is delta-rs'
 * own. The delta-rs comparison never skips: without uv or the pinned deltalake it fails, naming what is missing (tools/ci/check.py also
 * holds this class to "ran, none skipped").
 */
class TableHistoryParityTest {

    private static final String FIRST = PvData.DATES[0];
    private static final String SECOND = PvData.DATES[1];

    @TempDir
    Path tmp;

    private LakeRuntime runtime() {
        return LakeRuntime.builder().options(LakeOptions.builder().home(tmp).tempDir(tmp.resolve("tmp")).build()).build();
    }

    /** One load of {@code date}'s lines (seed {@code seed}) into risk/scenario-pv of {@code format}, with {@code extra} target lines. */
    private void load(LakeRuntime rt, String format, int step, String date, long seed, String... extra) throws IOException {
        Path in = Files.createDirectories(tmp.resolve("in-" + format + "-" + step));
        List<String> lines = new ArrayList<>();
        for (String l : PvData.lines(12, 3, 2, seed)) {
            if (l.contains("\"BUSINESS_DATE\":\"" + date + "\"")) {
                lines.add(l);
            }
        }
        PvData.write(in.resolve("scenario-pv." + date + ".jsonl"), lines);
        Path cfg = Files.writeString(tmp.resolve("load-" + format + "-" + step + ".yaml"),
                PvData.config(in + "/*", tmp.resolve("lake-" + format).toString(), format, extra));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertThat(LakeLoad.run(rt, new String[] {"--config", cfg.toString(), "-q"}, new PrintStream(out))).as(out.toString()).isEqualTo(LakeLoad.OK);
    }

    /** Three commits: the first date (the table created, a retention of 48 hours), the second date appended, the first date replaced. */
    private TableRef threeCommits(LakeRuntime rt, String format) throws IOException {
        load(rt, format, 1, FIRST, 7, "  properties: {lake.retention-hours: '48'}");
        load(rt, format, 2, SECOND, 7, "  mode: append");
        load(rt, format, 3, FIRST, 99, "  mode: replace-date");
        return new TableRef(tmp.resolve("lake-" + format).toString(), "risk", "scenario-pv");
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "iceberg", "files"})
    void historyProtocolAndPropertiesAfterThreeCommits(String format) throws IOException {
        LakeRuntime rt = runtime();
        TableRef t = threeCommits(rt, format);
        TableStore store = Stores.of(rt, format);
        TableRef absent = new TableRef(t.root(), "risk", "absent");

        List<TableCommit> all = store.history(rt, t, 10);
        List<TableVersion> versions = store.versions(rt, t);
        assertThat(all).hasSize(3).hasSize(versions.size());
        for (int i = 0; i < all.size(); i++) {                          // newest first: the versions' own numbers and commit times
            TableVersion v = versions.get(versions.size() - 1 - i);
            assertThat(all.get(i).version()).isEqualTo(v.version());
            assertThat(all.get(i).committed()).isEqualTo(v.committed());
        }
        assertThat(all).allSatisfy(c -> {
            assertThat(c.operation()).isNotBlank();
            assertThat(c.engine()).isNotBlank();
            assertThat(c.parameters()).isNotNull();
            assertThat(c.metrics()).isNotNull();
        });
        assertThat(store.history(rt, t, 2)).isEqualTo(all.subList(0, 2));
        assertThat(store.history(rt, t, 1)).containsExactly(all.get(0));
        assertThat(store.history(rt, absent, 5)).isEmpty();
        assertThatThrownBy(() -> store.history(rt, t, 0)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 1");

        TableProtocol p = store.protocol(rt, t).orElseThrow();
        assertThat(p.words()).isNotBlank();
        assertThat(store.protocol(rt, absent)).isEmpty();

        assertThat(TableProperties.effective(store.properties(rt, t)).retentionHours()).isEqualTo(48L);
        assertThat(store.properties(rt, absent)).isEmpty();

        switch (format) {
            case "delta" -> {
                assertThat(all).extracting(TableCommit::operation).containsExactly("WRITE", "WRITE", "CREATE TABLE");
                assertThat(all).allSatisfy(c -> assertThat(c.engine()).startsWith("Kernel-").endsWith("/" + DeltaTarget.ENGINE_INFO));
                assertThat(p.applicable()).isTrue();
                assertThat(p.readerVersion()).isPositive();
                assertThat(p.writerVersion()).isGreaterThanOrEqualTo(2);
                assertThat(p.words()).startsWith("Delta reader version " + p.readerVersion() + ", writer version " + p.writerVersion());
                assertThat(store.properties(rt, t)).containsKey("delta.deletedFileRetentionDuration");
            }
            case "iceberg" -> {
                assertThat(all).extracting(TableCommit::operation).allSatisfy(op -> assertThat(op).isIn("append", "overwrite"));
                assertThat(all).allSatisfy(c -> assertThat(c.engine()).startsWith("Apache Iceberg"));
                assertThat(all.get(all.size() - 1).metrics()).containsKey("added-records").doesNotContainKey("iceberg-version");
                assertThat(p.applicable()).isTrue();
                assertThat(p.readerVersion()).isEqualTo(2).isEqualTo(p.writerVersion());
                assertThat(p.readerFeatures()).isEmpty();
                assertThat(p.words()).isEqualTo("Iceberg format version 2");
                assertThat(store.properties(rt, t)).containsKey("history.expire.max-snapshot-age-ms");
            }
            default -> {
                assertThat(all).extracting(TableCommit::operation).allSatisfy(op -> assertThat(op).isIn("append", "replace"));
                assertThat(all.get(0).operation()).isEqualTo("replace");
                assertThat(all.get(0).parameters()).containsEntry("date", FIRST);
                assertThat(all.get(0).metrics()).containsKey("rows");
                assertThat(all).allSatisfy(c -> assertThat(c.engine()).isEqualTo(com.ash.drishtiplatform.lake.files.FilesStore.ENGINE));
                assertThat(p.applicable()).isFalse();
                assertThat(p.readerVersion()).isZero();
                assertThat(p.writerVersion()).isZero();
                assertThat(p.words()).startsWith("not applicable");
                assertThat(store.properties(rt, t)).containsKey(TableProperties.RETENTION_HOURS);
            }
        }
    }

    /** Delta's history, protocol and properties are what delta-rs, the other implementation, reads from the same log. */
    @Test
    void deltaAnswersAsDeltaRs() throws IOException {
        LakeRuntime rt = runtime();
        TableRef t = threeCommits(rt, "delta");
        TableStore store = Stores.of(rt, "delta");
        JsonNode rs = DeltaRs.history(Path.of(t.location()));

        List<TableCommit> ours = store.history(rt, t, 10);
        JsonNode theirs = rs.path("commits");
        assertThat(theirs.size()).isEqualTo(ours.size());
        for (int i = 0; i < ours.size(); i++) {
            TableCommit c = ours.get(i);
            JsonNode r = theirs.get(i);
            assertThat(r.path("version").asLong()).isEqualTo(c.version());
            assertThat(r.path("operation").asText()).isEqualTo(c.operation());
            assertThat(r.path("engineInfo").asText()).isEqualTo(c.engine());
            Map<String, String> params = new TreeMap<>();
            r.path("operationParameters").properties().forEach(e -> params.put(e.getKey(), e.getValue().asText()));
            assertThat(new TreeMap<>(c.parameters())).isEqualTo(params);
        }

        TableProtocol p = store.protocol(rt, t).orElseThrow();
        JsonNode rp = rs.path("protocol");
        assertThat(p.readerVersion()).isEqualTo(rp.path("reader").asInt());
        assertThat(p.writerVersion()).isEqualTo(rp.path("writer").asInt());
        List<String> rf = new ArrayList<>();
        rp.path("readerFeatures").forEach(n -> rf.add(n.asText()));
        List<String> wf = new ArrayList<>();
        rp.path("writerFeatures").forEach(n -> wf.add(n.asText()));
        assertThat(p.readerFeatures()).isEqualTo(rf);
        assertThat(p.writerFeatures()).isEqualTo(wf);

        Map<String, String> conf = new TreeMap<>();
        rs.path("configuration").properties().forEach(e -> conf.put(e.getKey(), e.getValue().asText()));
        assertThat(new TreeMap<>(store.properties(rt, t))).isEqualTo(conf);
    }
}
