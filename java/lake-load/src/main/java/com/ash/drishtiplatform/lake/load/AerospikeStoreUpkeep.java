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
import com.ash.drishtiplatform.lake.aerospike.AerospikeLakes;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Aerospike's upkeep: a database lake, its tables and steps through AerospikeLakes; its dates are segments taken out of the log in one commit. */
final class AerospikeStoreUpkeep implements StoreUpkeep {
    @Override
    public String format() {
        return com.ash.drishtiplatform.lake.aerospike.AerospikeStore.FORMAT;
    }

    @Override
    public boolean database() {
        return true;
    }

    @Override
    public boolean exclusiveRoot(LakeRuntime runtime, String root) {
        return AerospikeLakes.isRoot(root);
    }

    @Override
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        return AerospikeLakes.create().tables(runtime, root);
    }

    @Override
    public List<LakeUndo.Done> undo(LakeRuntime runtime, String root, String name, String id, boolean dryRun) throws IOException {
        return LakeUndo.undoThroughStore(runtime, root, name, format(), id, dryRun);
    }

    @Override
    public List<Map<String, Object>> retain(LakeRuntime runtime, String root, String table, RowRetention r, Instant now, boolean dryRun) throws IOException {
        return AerospikeLakes.create().retention(runtime, LakeRetention.ref(runtime, root, table), r, now, dryRun);
    }

    @Override
    public Map<String, Object> dropDates(LakeRuntime runtime, String root, String table, Predicate<String> wanted, boolean dryRun) throws IOException {
        return LakeRetention.databaseDates(runtime, root, table, format(), "Aerospike", wanted, dryRun);
    }

    @Override
    public Session open(Ctx c) {
        return new Session() {
            @Override
            public Object relayout() throws Exception {
                return Map.of("dates", AerospikeLakes.create().relayout(c.runtime(), c.ref(), c.steps().relayoutWanted(), c.steps().relayoutForce(), c.dryRun()));
            }

            @Override
            public Object compact() throws Exception {
                return Map.of("dates", AerospikeLakes.create().compact(c.runtime(), c.ref(), c.steps().targetFileMb() << 20, c.dryRun()));
            }

            @Override
            public Object checkpoint() throws Exception {
                return Map.of("version", c.dryRun() ? "would be written" : (Object) AerospikeLakes.create().checkpoint(c.runtime(), c.ref()));
            }

            @Override
            public Object vacuum(long hours, long at) throws Exception {
                return AerospikeLakes.create().vacuum(c.runtime(), c.ref(), hours, c.dryRun());
            }
        };
    }
}
