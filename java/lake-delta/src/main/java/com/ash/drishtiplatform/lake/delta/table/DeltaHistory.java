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
package com.ash.drishtiplatform.lake.delta.table;

import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableProtocol;
import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.CommitInfo;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.utils.CloseableIterator;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A Delta table's commits and protocol through Delta Kernel alone (its commit range and its {@link CommitInfo}, the snapshot's
 * {@link Protocol}): no log is parsed here. The one reader of a Delta history: the store's versions, its history and the read API's.
 */
public final class DeltaHistory {

    private DeltaHistory() {
    }

    /**
     * The commits from version {@code from} (0: all) to {@code latest}'s, oldest first: each version, its time (the Kernel's commit
     * time, the one time travel uses) and its commitInfo (operation, parameters, metrics, engineInfo; empty when the commit has none).
     * When the log no longer holds {@code from} (log retention), from the newest checkpoint on; when it holds neither, the newest alone.
     */
    public static List<TableCommit> commits(Engine engine, String path, Snapshot latest, long from) throws IOException {
        long end = latest.getVersion();
        long checkpoint = ((SnapshotImpl) latest).getLogSegment().getCheckpointVersionOpt().orElse(0L);
        List<TableCommit> out = new ArrayList<>();
        long start = Math.max(0, Math.min(from, end));
        for (long s : new long[] {start, Math.max(start, checkpoint)}) {
            try {
                CommitRange range = TableManager.loadCommitRange(path, CommitRangeBuilder.CommitBoundary.atVersion(s))
                        .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(end)).build(engine);
                try (CloseableIterator<CommitActions> commits = range.getCommitActions(engine, Set.of(DeltaLogActionUtils.DeltaAction.COMMITINFO))) {
                    while (commits.hasNext()) {
                        try (CommitActions c = commits.next()) {
                            out.add(commit(c));
                        } catch (IOException | RuntimeException x) {
                            throw x;
                        } catch (Exception x) {
                            throw new IOException(x.getMessage(), x);
                        }
                    }
                }
                return out;
            } catch (KernelException | IllegalArgumentException older) {
                out.clear();                                    // the oldest commits are gone (log retention): from the checkpoint on
            }
        }
        out.add(new TableCommit(end, Instant.ofEpochMilli(latest.getTimestamp(engine)), "", Map.of(), Map.of(), ""));
        return out;
    }

    private static TableCommit commit(CommitActions c) throws IOException {
        CommitInfo info = null;
        try (CloseableIterator<ColumnarBatch> batches = c.getActions()) {
            while (info == null && batches.hasNext()) {
                ColumnarBatch b = batches.next();
                int at = b.getSchema().indexOf(DeltaLogActionUtils.DeltaAction.COMMITINFO.colName);   // the Kernel's own name of the action
                for (int row = 0; at >= 0 && info == null && row < b.getSize(); row++) {
                    try {
                        info = CommitInfo.fromColumnVector(b.getColumnVector(at), row);
                    } catch (IllegalArgumentException incomplete) {
                        break;                                  // another writer's commitInfo without its time: a commit that does not say
                    }
                }
            }
        }
        Instant when = Instant.ofEpochMilli(c.getTimestamp());
        if (info == null) {
            return new TableCommit(c.getVersion(), when, "", Map.of(), Map.of(), "");
        }
        return new TableCommit(c.getVersion(), when, info.getOperation().orElse(""), info.getOperationParameters(), info.getOperationMetrics(),
                info.getEngineInfo().orElse(""));
    }

    /** The snapshot's protocol: its reader and writer versions and the features of each. */
    public static TableProtocol protocol(Snapshot s) {
        Protocol p = ((SnapshotImpl) s).getProtocol();
        return TableProtocol.delta(p.getMinReaderVersion(), p.getMinWriterVersion(), p.getReaderFeatures(), p.getWriterFeatures());
    }
}
