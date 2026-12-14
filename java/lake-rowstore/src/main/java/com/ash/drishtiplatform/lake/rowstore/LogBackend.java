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

    /**
     * Appends {@code entry} when the newest entry is still {@code expectedHead} (the compare-and-set): true when it was appended (its
     * version is {@code expectedHead + 1}), false when another writer appended first (nothing is written).
     */
    boolean append(long expectedHead, LogEntry entry) throws IOException;

    /** The entries numbered {@code from} and up, oldest first. */
    List<LogEntry> entries(long from) throws IOException;

    /**
     * The version of the newest {@code checkpoint} entry the backend knows, -1 for none (the default: a backend that keeps no pointer is read
     * from the first entry). A pointer may lag behind the log (it is written after the entry) or name nothing: the reader checks the entry
     * it reads first is a checkpoint and otherwise reads from 0.
     */
    default long checkpoint() throws IOException {
        return -1;
    }

    /** Records that entry {@code version} is a checkpoint (after it was appended); the default keeps nothing. */
    default void checkpointed(long version) throws IOException {
    }
}
