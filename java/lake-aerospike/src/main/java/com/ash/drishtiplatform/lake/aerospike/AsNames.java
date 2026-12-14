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
package com.ash.drishtiplatform.lake.aerospike;

import com.ash.drishtiplatform.lake.spi.TableRef;
import java.util.regex.Pattern;

/**
 * The names the store gives things in its namespace: a table's set ({@code <domain>__<table>}), the sets that hold every table's log and
 * segment registry, and the keys of a segment's records. A name the lake would have to mangle is refused in words.
 */
final class AsNames {
    /** The set that holds every table's log entries: record {@code <domain>/<table>|v<n>}. */
    static final String LOG = "_lake_log";
    /** The set that holds the pointer to each table's newest checkpoint entry (advisory: the log is the truth). */
    static final String CHECKPOINTS = "_lake_checkpoints";
    /** The set that holds every table's segment registry: record {@code <domain>/<table>|<segment>}. */
    static final String SEGMENTS = "_lake_segments";
    /** Ids per directory record, at most; a record also closes when its ids hold this many bytes. */
    static final int DIRECTORY_IDS = 8000;
    static final int DIRECTORY_BYTES = 600_000;

    private static final Pattern SET = Pattern.compile("[a-z_][a-z0-9_-]{0,62}");

    private AsNames() {
    }

    /** The set of a table: its domain and name joined by two underscores (lower case, at most 63 characters). */
    static String set(TableRef table) {
        String r = (table.domain() + "__" + table.table()).toLowerCase(java.util.Locale.ROOT);
        if (!SET.matcher(r).matches()) {
            throw new IllegalArgumentException("table " + table.domain() + "/" + table.table() + " has no Aerospike set name: " + r + " is not lower-case letters, digits, "
                    + "underscores and hyphens, from a letter or underscore, up to 63 characters (a table name is never changed silently: rename the table in the lake file)");
        }
        return r;
    }

    /** The log's key of a table (its domain and name). */
    static String key(TableRef table) {
        return table.domain() + "/" + table.table();
    }

    /** The key of a row: its segment and ordinal in it. */
    static String row(String segment, long ordinal) {
        return segment + "|" + ordinal;
    }

    /** The key of a segment's directory record {@code n}: the ids of its rows, in row order. */
    static String directory(String segment, int n) {
        return segment + "|#" + n;
    }

    /** The bin of column {@code i} of the table's schema (positions are stable: a column is only ever added at the end). */
    static String bin(int i) {
        return "c" + i;
    }
}
