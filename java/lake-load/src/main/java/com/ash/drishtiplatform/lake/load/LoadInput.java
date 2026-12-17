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

import java.util.List;

/** What a load reads. Today files (paths, globs, folders, archives: the loader's own rules); rows and Arrow IPC join with the Python write path. */
public sealed interface LoadInput permits LoadInput.Files {

    /** Files, folders or archives by path; the loader's name and date rules (DATA_LOAD_RULES.md) apply, whatever the store. */
    record Files(List<String> paths) implements LoadInput {
        public Files {
            paths = List.copyOf(paths);
            if (paths.isEmpty()) {
                throw new IllegalArgumentException("a files input names at least one path");
            }
        }
    }
}
