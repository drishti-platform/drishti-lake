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

import com.ash.drishtiplatform.lake.LakeRuntime;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The one door (i12 W1): the same request gives the same summary on Delta and Iceberg, each commit carries the day stamp of the date it wrote,
 * and a load that rewrites one date changes that date's stamp and no other.
 */
class LakeLoadsTest {

    @TempDir
    Path tmp;

    private LoadSummary load(String format, Path lake, Path in, String mode) throws Exception {
        Path cfg = Files.createTempFile(tmp, "load", ".yaml");
        Files.writeString(cfg, PvData.config(in.toString(), lake.toString(), format));
        LoadRequest r = new LoadRequest(null, null, List.of(), null, mode, null, null, "test", false, cfg.toString(), null, Map.of());
        return LakeLoads.create(LakeRuntime.fromProcess()).load(r);
    }

    @Test
    void theDoorLoadsEveryStoreAndStampsEachWrittenDateAndOnlyThatDate() throws Exception {
        for (String format : List.of("delta", "iceberg")) {
            Path lake = tmp.resolve("lake-" + format);
            Path in = PvData.byDate(tmp.resolve("in-" + format), PvData.lines(400, 40, 2, 1));
            LoadSummary first = load(format, lake, in, null);
            assertThat(first.status()).as(format + " " + first.refused()).isEqualTo(LoadSummary.Status.OK);
            assertThat(first.commits()).hasSize(2).allSatisfy(c -> {
                assertThat(c.format()).isEqualTo(format);
                assertThat(c.table()).isEqualTo("risk/scenario-pv");
                assertThat(c.rows()).isEqualTo(200);
                assertThat(c.dayStamp()).as("stamp of " + c.date()).isNotBlank();
            });
            Map<LocalDate, String> before = first.commits().stream().collect(Collectors.toMap(LoadSummary.Commit::date, LoadSummary.Commit::dayStamp));
            assertThat(before.values()).as("two dates, two stamps").doesNotHaveDuplicates();

            // the second date again with other values: its stamp changes, the first date's does not
            List<String> again = PvData.lines(400, 40, 2, 99).stream().filter(l -> l.contains("2026-10-28")).toList();
            LoadSummary second = load(format, lake, PvData.byDate(tmp.resolve("in2-" + format), again), "replace-date");
            assertThat(second.status()).as(second.refused().toString()).isEqualTo(LoadSummary.Status.OK);
            assertThat(second.commits()).singleElement().satisfies(c -> {
                assertThat(c.date()).isEqualTo(LocalDate.parse("2026-10-28"));
                assertThat(c.dayStamp()).isNotEqualTo(before.get(c.date()));
            });
            assertThat(stamp(format, lake, LocalDate.parse("2026-10-27"))).as("the other date's stamp did not move").isEqualTo(before.get(LocalDate.parse("2026-10-27")));
            LoadSummary third = load(format, lake, PvData.byDate(tmp.resolve("in3-" + format), PvData.lines(400, 40, 2, 1).stream()
                    .filter(l -> l.contains("2026-10-27")).toList()), "replace-date");
            assertThat(third.commits()).singleElement().satisfies(c -> {
                assertThat(c.date()).isEqualTo(LocalDate.parse("2026-10-27"));
                assertThat(c.rows()).isEqualTo(200);
            });
        }
    }

    @Test
    void theLoaderSummaryItselfCarriesTheDayStampOfEachWrittenDate() throws Exception {
        Path lake = tmp.resolve("lake-stamp");
        Path in = PvData.byDate(tmp.resolve("in-stamp"), PvData.lines(400, 40, 2, 1));
        LoadSummary s = load("delta", lake, in, null);
        assertThat(s.commits()).hasSize(2).allSatisfy(c ->
                assertThat(c.dayStamp()).as("the stamp of " + c.date()).isEqualTo(stamp("delta", lake, c.date())));
    }

    private static String stamp(String format, Path lake, LocalDate date) throws Exception {
        LakeRuntime rt = LakeRuntime.fromProcess();
        try (var l = Stores.of(rt, format).open(rt, com.ash.drishtiplatform.lake.read.LakeAddress.of(lake.toString(), "risk"))) {
            return l.table("scenario-pv").snapshot(com.ash.drishtiplatform.lake.spi.AsOf.LATEST).orElseThrow().dayStamp(date);
        }
    }

    @Test
    void aRefusedLoadAnswersFailedWithTheReasonAndCommitsNothing() throws Exception {
        LoadRequest r = new LoadRequest(null, null, List.of(), null, null, null, null, "test", false, null, null, Map.of("target.format", "nonesuch"));
        LoadSummary s = LakeLoads.create(LakeRuntime.fromProcess()).load(r);
        assertThat(s.status()).isEqualTo(LoadSummary.Status.FAILED);
        assertThat(s.commits()).isEmpty();
        assertThat(s.refused()).isNotEmpty();
    }

    @Test
    void aDryRunPlansWithoutCommitting() throws Exception {
        Path lake = tmp.resolve("dry");
        Path in = PvData.byDate(tmp.resolve("indry"), PvData.lines(100, 10, 2, 1));
        Path cfg = Files.createTempFile(tmp, "load", ".yaml");
        Files.writeString(cfg, PvData.config(in.toString(), lake.toString(), "delta"));
        LoadSummary s = LakeLoads.create(LakeRuntime.fromProcess()).load(new LoadRequest(null, null, List.of(), null, null, null, null, "t", true, cfg.toString(), null, Map.of()));
        assertThat(s.status()).isEqualTo(LoadSummary.Status.OK);
        assertThat(lake.resolve("risk/scenario-pv/_delta_log")).doesNotExist();
    }
}
