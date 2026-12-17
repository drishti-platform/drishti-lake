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
import com.ash.drishtiplatform.lake.files.FilesStore;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/** The files store's upkeep: a date is one day file, so there is nothing to compact or replay. */
final class FilesStoreUpkeep implements StoreUpkeep {
    @Override
    public String format() {
        return FilesStore.FORMAT;
    }

    @Override
    public List<String> tables(LakeRuntime runtime, String root) throws IOException {
        return LakeUndo.filesTables(runtime, root);
    }

    @Override
    public List<LakeUndo.Done> undo(LakeRuntime runtime, String root, String name, String id, boolean dryRun) throws IOException {
        return LakeUndo.undoThroughStore(runtime, root, name, format(), id, dryRun);
    }

    @Override
    public List<Map<String, Object>> retain(LakeRuntime runtime, String root, String table, RowRetention r, Instant now, boolean dryRun) throws IOException {
        return LakeRetention.files(runtime, root, table, r, now, dryRun);
    }

    @Override
    public Map<String, Object> dropDates(LakeRuntime runtime, String root, String table, Predicate<String> wanted, boolean dryRun) throws IOException {
        return LakeRetention.filesDates(runtime, root, table, wanted, dryRun);
    }

    @Override
    public Session open(Ctx c) {
        return new Session() {
            @Override
            public Object relayout() throws Exception {
                return Map.of("dates", FilesStore.relayout(c.runtime(), c.root(), c.domain(), c.kind(), c.steps().relayoutWanted(), c.steps().relayoutForce(), c.dryRun()));
            }

            @Override
            public Object compact() {
                return Map.of("dates", List.of(), "note", "a files table holds each date in one file");
            }

            @Override
            public Object checkpoint() {
                return Map.of("note", "a files table's day files are its current state: nothing to replay");
            }

            @Override
            public Object vacuum(long hours, long at) throws Exception {
                return FilesStore.vacuum(c.runtime(), c.root(), c.domain(), c.kind(), hours, at, c.dryRun());
            }
        };
    }
}
