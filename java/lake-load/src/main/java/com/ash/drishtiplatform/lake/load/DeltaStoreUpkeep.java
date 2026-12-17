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
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Delta's upkeep: {@link DeltaUpkeep} and the Delta paths of retention and undo. */
final class DeltaStoreUpkeep implements StoreUpkeep {
    @Override
    public String format() {
        return DeltaStore.FORMAT;
    }

    @Override
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        return LakeUndo.deltaTables(runtime, root);
    }

    @Override
    public List<LakeUndo.Done> undo(LakeRuntime runtime, String root, String name, String id, boolean dryRun) throws IOException {
        return LakeUndo.undoTable(runtime, LakeRetention.tablePath(root, name), name, id, dryRun);
    }

    @Override
    public List<Map<String, Object>> retain(LakeRuntime runtime, String root, String table, RowRetention r, Instant now, boolean dryRun) throws IOException {
        return LakeRetention.delta(runtime, root, table, r, now, dryRun);
    }

    @Override
    public Map<String, Object> dropDates(LakeRuntime runtime, String root, String table, Predicate<String> wanted, boolean dryRun) throws IOException {
        return LakeRetention.deltaDates(runtime, root, table, wanted, dryRun);
    }

    @Override
    public Session open(Ctx c) {
        return new Session() {
            @Override
            public Object relayout() throws Exception {
                return Map.of("dates", DeltaUpkeep.relayout(c.runtime(), c.store(), c.root(), c.domain(), c.kind(), c.path(), c.steps().fileRows(),
                        c.steps().relayoutWanted(), c.steps().relayoutForce(), c.dryRun()));
            }

            @Override
            public Object compact() throws Exception {
                return Map.of("dates", DeltaUpkeep.compact(c.runtime(), c.store(), c.root(), c.domain(), c.kind(), c.path(), c.steps().targetFileMb() << 20, c.dryRun()));
            }

            @Override
            public Object checkpoint() throws Exception {
                return c.dryRun() ? Map.of("version", "would be written") : Map.of("version", DeltaUpkeep.checkpoint(c.runtime(), c.path()));
            }

            @Override
            public Object vacuum(long hours, long at) throws Exception {
                return DeltaUpkeep.vacuum(c.runtime(), c.path(), hours, at, c.dryRun());
            }
        };
    }
}
