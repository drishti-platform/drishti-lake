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
package com.ash.drishtiplatform.lake.spi;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * One commit of a table's history ({@link TableStore#history}), as its store recorded it: the version (Delta's version, an Iceberg
 * snapshot's id, a files commit's number, as {@link TableVersion}), when it was committed (the time travel's time), the operation in the
 * store's own words (Delta's {@code WRITE}, Iceberg's {@code append}, the files store's {@code replace}), its parameters and metrics as the
 * store keeps them, and the engine that wrote it (Delta's {@code engineInfo}, Iceberg's engine or library version, the files store's
 * writer). A commit that does not say gives an empty operation, maps or engine, never null.
 */
public record TableCommit(long version, Instant committed, String operation, Map<String, String> parameters, Map<String, String> metrics,
        String engine) {

    public TableCommit {
        Objects.requireNonNull(committed, "committed");
        operation = operation == null ? "" : operation;
        parameters = parameters == null ? Map.of() : Map.copyOf(parameters);
        metrics = metrics == null ? Map.of() : Map.copyOf(metrics);
        engine = engine == null ? "" : engine;
    }

    /** The version and time alone ({@link TableStore#versions}). */
    public TableVersion asVersion() {
        return new TableVersion(version, committed);
    }

    /**
     * The newest {@code newest} of {@code oldestFirst}, newest first: every store's history cut the same way.
     *
     * @throws IllegalArgumentException when {@code newest} is below 1
     */
    public static List<TableCommit> newest(List<TableCommit> oldestFirst, int newest) {
        checkNewest(newest);
        List<TableCommit> out = new ArrayList<>(Math.min(newest, oldestFirst.size()));
        for (int i = oldestFirst.size() - 1; i >= 0 && out.size() < newest; i--) {
            out.add(oldestFirst.get(i));
        }
        return out;
    }

    /**
     * Refuses a history of fewer than one commit, in the words every store gives.
     *
     * @throws IllegalArgumentException when {@code newest} is below 1
     */
    public static void checkNewest(int newest) {
        if (newest < 1) {
            throw new IllegalArgumentException("a table's history is of at least 1 commit, not " + newest);
        }
    }
}
