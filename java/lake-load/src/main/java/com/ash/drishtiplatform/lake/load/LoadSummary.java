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

import java.time.LocalDate;
import java.util.List;

/**
 * What a load did, the same for every store: the status, one commit per (table, date) with the date's DAY STAMP after the commit (what hot memory
 * and the caches refresh from: a commit changes the stamp of the dates it wrote and no other), and what was refused.
 */
public record LoadSummary(String loadId, Status status, List<Commit> commits, List<String> refused, int exitCode) {

    /** The loader's exit codes as words: 0 OK, 2 PARTIAL, 3 LOCKED, 1 FAILED. */
    public enum Status {
        OK, PARTIAL, FAILED, LOCKED;

        public static Status of(int exit) {
            return switch (exit) {
                case LakeLoad.OK -> OK;
                case LakeLoad.PARTIAL -> PARTIAL;
                case LakeLoad.LOCKED -> LOCKED;
                default -> FAILED;
            };
        }
    }

    /** One (table, date) commit; {@code skipped} says why nothing was written (a batch appended already), else null. */
    public record Commit(String table, String format, LocalDate date, long rows, long rejected, long version, long nativeVersion, String dayStamp,
            String skipped) {
    }

    public LoadSummary {
        commits = List.copyOf(commits);
        refused = List.copyOf(refused);
    }
}
