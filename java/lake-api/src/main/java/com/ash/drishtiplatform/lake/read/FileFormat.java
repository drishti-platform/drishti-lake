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
package com.ash.drishtiplatform.lake.read;

/**
 * A data file's format. {@code ROWS} is a database store's "file": a stored segment, a batch of rows with an id in the table's database
 * (its {@code path} names the table and the segment), read through the store, never as a file.
 */
public enum FileFormat {
    PARQUET,
    JSONL,
    ROWS
}
