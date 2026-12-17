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
import com.ash.drishtiplatform.lake.iceberg.table.IcebergMaintenance;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** Iceberg's upkeep: {@link IcebergMaintenance} does compact, checkpoint and vacuum in one pass, run when the first of them is asked. */
final class IcebergStoreUpkeep implements StoreUpkeep {
    @Override
    public String format() {
        return IcebergStore.FORMAT;
    }

    @Override
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        try {
            return IcebergMaintenance.tables(runtime, root);
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(root + ": " + e.getMessage(), e);
        }
    }

    @Override
    public List<LakeUndo.Done> undo(LakeRuntime runtime, String root, String name, String id, boolean dryRun) throws IOException {
        return LakeUndo.undoThroughStore(runtime, root, name, format(), id, dryRun);
    }

    @Override
    public List<Map<String, Object>> retain(LakeRuntime runtime, String root, String table, RowRetention r, Instant now, boolean dryRun) throws Exception {
        return LakeRetention.iceberg(runtime, root, table, r, dryRun);
    }

    @Override
    public Map<String, Object> dropDates(LakeRuntime runtime, String root, String table, Predicate<String> wanted, boolean dryRun) throws Exception {
        return LakeRetention.icebergDates(runtime, root, table, wanted, dryRun);
    }

    @Override
    public Session open(Ctx c) {
        java.nio.file.Path spill = com.ash.drishtiplatform.lake.common.TempFiles.of(c.runtime()).subDir("iceberg-maintain");
        return new Session() {
            private Map<String, Object> one;

            private Map<String, Object> pass() throws Exception {
                if (one == null) {
                    one = c.steps().compact() || c.steps().checkpoint() || c.vacuumHours() != null
                            ? IcebergMaintenance.maintainTable(c.runtime(), c.root(), c.domain(), c.kind(), c.steps().compact(), c.steps().checkpoint(), c.vacuumHours(),
                                    c.dryRun(), spill)
                            : Map.of();
                }
                return one;
            }

            @Override
            public Object relayout() throws Exception {
                return Map.of("dates", IcebergMaintenance.relayoutTable(c.runtime(), c.root(), c.domain(), c.kind(), c.steps().fileRows(), c.steps().relayoutWanted(),
                        c.steps().relayoutForce(), c.dryRun(), spill));
            }

            @Override
            public Object compact() throws Exception {
                return pass().get("compact");
            }

            @Override
            public Object checkpoint() throws Exception {
                return pass().get("checkpoint");
            }

            @Override
            public Object vacuum(long hours, long at) throws Exception {
                return pass().get("vacuum");
            }
        };
    }
}
