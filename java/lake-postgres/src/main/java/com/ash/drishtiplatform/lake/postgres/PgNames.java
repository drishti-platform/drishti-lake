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
package com.ash.drishtiplatform.lake.postgres;

import com.ash.drishtiplatform.lake.spi.TableRef;
import java.time.LocalDate;

/**
 * The names the store gives things in its schema: the table's relation ({@code <domain>__<table>}), a day's partition, the log and the
 * registry, and the quoting of an identifier. Every name is validated: a name the lake would have to mangle is refused in words.
 */
final class PgNames {

    /** The table that holds every table's log entries ({@code <schema>._lake_log}). */
    static final String LOG = "_lake_log";

    /** The pointer to each table's newest checkpoint entry ({@code <schema>._lake_checkpoints}: {@code tbl}, {@code version}); advisory, the log is the truth. */
    static final String CHECKPOINTS = "_lake_checkpoints";
    /** The table that holds every table's segment registry ({@code <schema>._lake_segments}). */
    static final String SEGMENTS = "_lake_segments";
    /** The column that tags each row with its segment. */
    static final String SEGMENT = "_segment";

    private PgNames() {
    }

    /** The names the store reserves for its own columns: a data column may not be called any of them (nor {@code _pos}, which the rewrite uses). */
    static final java.util.Set<String> RESERVED = java.util.Set.of("_segment", "_row", "_pos");

    /** The column that numbers a segment's rows in the order they were written (a reader meets them in it: never the physical order). */
    static final String ROW = "_row";

    /** The identifier, quoted. */
    static String q(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    /** {@code schema.name}, quoted. */
    static String q(String schema, String name) {
        return q(schema) + "." + q(name);
    }

    /** The relation of a table: its domain and name joined by two underscores (the whole name at most 53 characters, lower case: its index and day partitions add a suffix). */
    /** A relation: the schema rule, and hyphens (a table kind such as {@code scenario-pv}; every name is quoted). */
    static final java.util.regex.Pattern RELATION = java.util.regex.Pattern.compile("[a-z_][a-z0-9_-]{0,62}");

    static String relation(TableRef table) {
        return relation(table.domain(), table.table());
    }

    static String relation(String domain, String table) {
        String r = (domain + "__" + table).toLowerCase(java.util.Locale.ROOT);
        if (!RELATION.matcher(r).matches() || r.length() > 53) {
            throw new IllegalArgumentException("table " + domain + "/" + table + " has no PostgreSQL name: " + r + " is not lower-case letters, digits, "
                    + "underscores and hyphens, from a letter or underscore, up to 53 characters (a table name is never changed silently: rename the table in the lake file)");
        }
        return r;
    }

    /** The log's key of a table (its domain and name). */
    static String key(TableRef table) {
        return table.domain() + "/" + table.table();
    }

    /** The partition of {@code date} of {@code relation}. */
    static String partition(String relation, LocalDate date) {
        String p = relation + "_p" + date.toString().replace("-", "");
        if (p.length() > 63) {
            throw new IllegalArgumentException("the table name " + relation + " is too long for its day partitions (at most 53 characters)");
        }
        return p;
    }
}
