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
import com.ash.drishtiplatform.lake.common.RowRetention;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableStore;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * What a store does to a table after it is written, behind ONE seam (i12 write side W4): row retention, dropped dates, the maintenance steps (relayout,
 * compact, checkpoint, vacuum) and the discovery and undo of its tables under a lake root. {@link LakeRetention}, {@link LakeMaintain} and
 * {@link LakeUndo} ask {@link Stores#upkeep} and never name a format; each store's own class ({@code <Format>StoreUpkeep}) is the only place its
 * name and its specifics live. A step a store does not need answers a typed note, never an exception.
 */
interface StoreUpkeep {

    /** The store's format name, as {@link Stores} registers it. */
    String format();

    /** Whether the lake root belongs to this store alone (a database lake): its tables are not looked for in the other stores. */
    default boolean exclusiveRoot(LakeRuntime runtime, String root) {
        return false;
    }

    /** Whether this is a database store (its root is a database, never a folder of the file-based stores). */
    default boolean database() {
        return false;
    }

    /** The tables ({@code domain/table}) of this store under the lake root. */
    List<String> tables(LakeRuntime runtime, String root) throws IOException;

    /** Undoes the load {@code id} on one table of this store; a line per table and date. */
    List<LakeUndo.Done> undo(LakeRuntime runtime, String root, String name, String id, boolean dryRun) throws IOException;

    /** A row retention: a line per business date changed ({@code date}, {@code rows}, {@code dropped}). */
    List<Map<String, Object>> retain(LakeRuntime runtime, String root, String table, RowRetention r, Instant now, boolean dryRun) throws Exception;

    /** Whole business dates removed ({@code held}, {@code dates}, and {@code version} where the store has one). */
    Map<String, Object> dropDates(LakeRuntime runtime, String root, String table, Predicate<String> wanted, boolean dryRun) throws Exception;

    /** Opens one maintenance run of a table; the steps are asked in the order relayout, compact, checkpoint, vacuum. */
    Session open(Ctx ctx) throws Exception;

    /** What a maintenance run knows. */
    record Ctx(LakeRuntime runtime, TableStore store, String root, String domain, String kind, String path, TableRef ref, LakeMaintain.Steps steps,
            Long vacuumHours, boolean dryRun) {
    }

    interface Session {
        Object relayout() throws Exception;

        Object compact() throws Exception;

        Object checkpoint() throws Exception;

        Object vacuum(long vacuumHours, long atMillis) throws Exception;
    }
}
