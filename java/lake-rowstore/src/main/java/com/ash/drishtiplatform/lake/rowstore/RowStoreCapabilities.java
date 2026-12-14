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
package com.ash.drishtiplatform.lake.rowstore;

import com.ash.drishtiplatform.lake.spi.Capabilities;

/**
 * What a database store built on the segment log declares: every capability, none missing. Atomic commits, undo by load id, delete of
 * dates, time travel, batch-once appends and schema evolution all come from the log, so a store that keeps its rows in segments has them
 * without declaring a gap. (A database store has no storage rows ({@code ~mem}, {@code ~s3}) in the parity kit: its tables are in the
 * database.)
 */
public final class RowStoreCapabilities {

    private RowStoreCapabilities() {
    }

    public static Capabilities all() {
        return Capabilities.all();
    }
}
