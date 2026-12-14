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

import java.io.IOException;
import java.util.List;

/**
 * Where a table's log is kept: the only part of the log a database store writes. PostgreSQL keeps it in a log table whose head row a
 * transaction locks; Aerospike keeps it in records with a generation-checked write on the head.
 */
public interface LogBackend {

    /** The number of the newest entry; -1 when the log has none. */
    long head() throws IOException;

    /**
     * Appends {@code entry} when the newest entry is still {@code expectedHead} (the compare-and-set): true when it was appended (its
     * version is {@code expectedHead + 1}), false when another writer appended first (nothing is written).
     */
    boolean append(long expectedHead, LogEntry entry) throws IOException;

    /** The entries numbered {@code from} and up, oldest first. */
    List<LogEntry> entries(long from) throws IOException;

    /**
     * The newest version a sweep cut at: versions before it are no longer held (their segments may be gone); -1 when no sweep ran. It
     * only grows.
     */
    long sweptThrough() throws IOException;

    /** Records a sweep's cut (the backend keeps the larger of the two). */
    void sweptThrough(long version) throws IOException;
}
