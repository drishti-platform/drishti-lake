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

import java.sql.Connection;

/**
 * A table version as one SQL relation, for a lake kept in a SQL database: a table expression of exactly the rows a reader of the version sees,
 * so an analytic engine can run a compiled SELECT in the database over it (the aggregate pushdown). A store that cannot offer it does not
 * implement it ({@link TableSnapshot#sqlRelation()} is empty). The text columns leave the relation in byte order, so every comparison, grouping
 * and ordering above it is the reader's. The caller binds its own values; names are already quoted.
 */
public interface SqlRelation {

    /** Work on one connection of the lake's read pool. */
    @FunctionalInterface
    interface Work<T> {
        T run(Connection connection) throws Exception;
    }

    /** The SQL dialect of the database ({@code "postgresql"}), so a caller writes the text the database understands. */
    String dialect();

    /** The table expression, quoted, to put after {@code FROM}. */
    String from();

    /** The id column of the relation, quoted. */
    String idColumn();

    /** The business-date column of the relation, quoted. */
    String dateColumn();

    /** The quoted column of a document path, or null when the path is not a promoted column of the table. */
    String columnOf(String path);

    /** Runs {@code work} on a connection of the lake's read pool and gives it back. */
    <T> T with(Work<T> work) throws Exception;
}
