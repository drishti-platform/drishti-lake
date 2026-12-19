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

import java.nio.file.Path;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The Parquet IO study's entry point (C6). It compiles in the normal build and is left out of it by its tag: it runs only when the
 * tag is asked for, on a quiet machine, started by tools/bench/lake_reads.py (the command is in the run note). Properties:
 * {@code lake.bench.datasets} (name=path,...), {@code lake.bench.out} (the JSON lines file), {@code lake.bench.runs} (3),
 * {@code lake.bench.threads} (the parallel candidate's pool, 4).
 */
@Tag("load")
class LakeReadBench {

    @Test
    void study() throws Exception {
        String datasets = System.getProperty("lake.bench.datasets");
        String out = System.getProperty("lake.bench.out");
        if (datasets == null || out == null) {
            throw new IllegalStateException("set -Dlake.bench.datasets=name=path,... and -Dlake.bench.out=FILE (tools/bench/lake_reads.py does)");
        }
        int runs = Integer.parseInt(System.getProperty("lake.bench.runs", "3"));
        int threads = Integer.parseInt(System.getProperty("lake.bench.threads", "4"));
        StudyRun.run(StudyRun.parse(datasets), runs, threads, Path.of(out));
    }
}
