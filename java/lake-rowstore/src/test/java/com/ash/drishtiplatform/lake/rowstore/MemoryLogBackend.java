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

import java.util.ArrayList;
import java.util.List;

/** The log's memory backend: for the log's own tests only (a database store keeps its log in its database). */
final class MemoryLogBackend implements LogBackend {

    private final List<String> entries = new ArrayList<>();

    @Override
    public synchronized boolean append(long expectedHead, LogEntry entry) {
        if (entries.size() - 1 != expectedHead || entry.version() != expectedHead + 1) {
            return false;
        }
        entries.add(entry.toJson());                         // stored as text, as a database stores it
        return true;
    }

    @Override
    public synchronized List<LogEntry> entries(long from) {
        List<LogEntry> out = new ArrayList<>();
        for (int i = (int) from; i < entries.size(); i++) {
            out.add(LogEntry.fromJson(entries.get(i)));
        }
        return out;
    }
}
