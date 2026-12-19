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
import java.util.Map;

/**
 * One load, as every routine states it (the one door, {@link LakeLoads}). The store is the table's CONFIGURATION (its {@code format} in the
 * lake file or the loader file); {@code format}, when given, overrides it and never selects code.
 *
 * @param lake         the lake (name or root) of the table; null when {@code config} or {@code settings} say where
 * @param table        the table's symbolic name; null when the config names it or the input is an archive of several
 * @param inputs       what to read; may be empty when {@code config} names the source
 * @param businessDate the date of data that carries none; null: the load rules
 * @param mode         {@code append}, {@code replace-date} ... as the loader names them; null: the table's
 * @param loadId       the id of this load (its rows' load ids derive from it); null: generated
 * @param batchId      append is batch-once by this id; null: none
 * @param by           who asks (audit)
 * @param dryRun       validate and plan only
 * @param config       the loader's YAML file when the caller keeps one; null: none
 * @param format       an override of the table's store, or null
 * @param settings     loader settings by dotted key ({@code target.path}, {@code source.id}, ...), the same as {@code --set}
 */
public record LoadRequest(String lake, String table, List<LoadInput> inputs, LocalDate businessDate, String mode, String loadId, String batchId,
        String by, boolean dryRun, String config, String format, Map<String, String> settings) {

    public LoadRequest {
        inputs = inputs == null ? List.of() : List.copyOf(inputs);
        settings = settings == null ? Map.of() : Map.copyOf(settings);
    }

    /** A request for files with nothing else decided. */
    public static LoadRequest ofFiles(String table, List<String> paths) {
        return new LoadRequest(null, table, List.of(new LoadInput.Files(paths)), null, null, null, null, null, false, null, null, Map.of());
    }

    public LoadRequest withConfig(String file) {
        return new LoadRequest(lake, table, inputs, businessDate, mode, loadId, batchId, by, dryRun, file, format, settings);
    }

    public LoadRequest withSettings(Map<String, String> s) {
        return new LoadRequest(lake, table, inputs, businessDate, mode, loadId, batchId, by, dryRun, config, format, s);
    }

    public LoadRequest withMode(String m) {
        return new LoadRequest(lake, table, inputs, businessDate, m, loadId, batchId, by, dryRun, config, format, settings);
    }
}
