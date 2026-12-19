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

import com.ash.drishtiplatform.lake.LakeRuntime;
import java.io.IOException;

/**
 * THE one door of every load into any store (i12 write side W1): the loader CLI, the data inbox, the Python wheel and the server's tools build a
 * {@link LoadRequest} and call {@link #load}. Validation of every table and date comes first, then one commit per (table, date); the answer is a
 * {@link LoadSummary} with the day stamp of each written date. There is no other writer.
 */
public interface LakeLoads {

    LoadSummary load(LoadRequest request) throws IOException;

    /** The door of a runtime. */
    static LakeLoads create(LakeRuntime runtime) {
        return new DefaultLakeLoads(runtime);
    }
}
