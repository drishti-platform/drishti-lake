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
package com.ash.drishtiplatform.lake.iceberg.table;

import com.ash.drishtiplatform.lake.iceberg.meta.Snapshot;
import com.ash.drishtiplatform.lake.iceberg.meta.TableMetadata;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableProtocol;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * An Iceberg table's commits and protocol from iceberg-core's own metadata ({@link TableMetadata}, Apache Iceberg's
 * {@link org.apache.iceberg.TableMetadata}): the snapshot log of the main branch, each entry with its snapshot's operation and summary, and
 * the format version. No metadata is parsed here. The one reader of an Iceberg history: the store's versions and its history.
 */
public final class IcebergHistory {

    /** The summary keys iceberg-core counts with ({@code SnapshotSummary}): a commit's metrics; every other key is a parameter. */
    private static final Pattern METRIC = Pattern.compile("(added|deleted|removed|total|changed|replaced|kept|created|manifests)-.*|.*-count");
    private static final String ENGINE_NAME = "engine-name";
    private static final String ENGINE_VERSION = "engine-version";
    private static final String ICEBERG_VERSION = "iceberg-version";

    private IcebergHistory() {
    }

    /**
     * The snapshot log of the main branch, oldest first: each snapshot's id and the time it became current, with its operation, its
     * summary split into parameters and metrics, and its engine (the summary's {@code engine-name} and {@code engine-version}, else
     * iceberg-core's {@code iceberg-version}). An entry whose snapshot was expired keeps its id and time, with nothing else.
     */
    public static List<TableCommit> commits(TableMetadata md) {
        List<TableCommit> out = new ArrayList<>();
        for (TableMetadata.LogEntry e : md.snapshotLog()) {
            Instant when = Instant.ofEpochMilli(e.timestampMs());
            Optional<Snapshot> s = md.snapshot(e.snapshotId());
            if (s.isEmpty()) {
                out.add(new TableCommit(e.snapshotId(), when, "", Map.of(), Map.of(), ""));
                continue;
            }
            Map<String, String> parameters = new TreeMap<>();
            Map<String, String> metrics = new TreeMap<>();
            Map<String, String> summary = s.get().summary();
            summary.forEach((k, v) -> {
                if (k.equals(ENGINE_NAME) || k.equals(ENGINE_VERSION) || k.equals(ICEBERG_VERSION) || k.equals("operation")) {
                    return;
                }
                (METRIC.matcher(k).matches() ? metrics : parameters).put(k, v);
            });
            out.add(new TableCommit(e.snapshotId(), when, s.get().operation(), parameters, metrics, engine(summary)));
        }
        return out;
    }

    private static String engine(Map<String, String> summary) {
        String name = summary.get(ENGINE_NAME);
        if (name != null && !name.isBlank()) {
            String version = summary.get(ENGINE_VERSION);
            return version == null || version.isBlank() ? name : name + " " + version;
        }
        return summary.getOrDefault(ICEBERG_VERSION, "");
    }

    /** The table's format version, for readers and writers alike. */
    public static TableProtocol protocol(TableMetadata md) {
        return TableProtocol.iceberg(md.formatVersion());
    }
}
