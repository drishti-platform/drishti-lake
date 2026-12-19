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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A test hook of the parity kit (write group): with {@code -Dlake.fault.before-commit=<marker file>} a load that has written its data files stops
 * right before its commit, says so by creating the marker, and waits until {@code <marker>.go} exists (the kit releases it) or the process is killed (the kit kills that exact process). Never set outside a test; with the
 * property absent this costs one property read per commit.
 */
final class LoadFaults {

    static final String BEFORE_COMMIT = "lake.fault.before-commit";
    /** {@code <folder>|<writers>}: a start barrier for writers that race (property, else the environment variable {@code LAKE_FAULT_BARRIER}, which a child process inherits). */
    static final String BARRIER = "lake.fault.barrier";
    private static final long BARRIER_SECONDS = 90;

    private LoadFaults() {
    }

    /** Called with the data files written and the commit not yet made. */
    static void beforeCommit() throws IOException {
        barrier();
        String marker = System.getProperty(BEFORE_COMMIT);
        if (marker == null || marker.isBlank()) {
            return;
        }
        Files.writeString(Path.of(marker), "waiting");
        Path go = Path.of(marker + ".go");
        try {
            while (!Files.exists(go)) {
                Thread.sleep(50);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The start barrier of writers that race (the parity kit's concurrent cases): each writer, its data files written and the table's state it
     * will commit against read, signals by a file of its own in the folder and waits until {@code <writers>} have signalled (at most
     * {@value #BARRIER_SECONDS} seconds: a writer that never arrives must not hang the others), then all commit together. This makes a case's own
     * assumption true for every engine row: each of the writers began before the first commit.
     */
    private static void barrier() throws IOException {
        String spec = System.getProperty(BARRIER);
        if (spec == null || spec.isBlank()) {
            spec = System.getenv("LAKE_FAULT_BARRIER");
        }
        if (spec == null || spec.isBlank()) {
            return;
        }
        int bar = spec.lastIndexOf('|');
        Path dir = Path.of(spec.substring(0, bar));
        int writers = Integer.parseInt(spec.substring(bar + 1));
        Files.createDirectories(dir);
        Files.writeString(dir.resolve(ProcessHandle.current().pid() + "-" + Thread.currentThread().threadId()), "here");
        long end = System.nanoTime() + BARRIER_SECONDS * 1_000_000_000L;
        try {
            while (System.nanoTime() < end) {
                try (var files = Files.list(dir)) {
                    if (files.count() >= writers) {
                        return;
                    }
                }
                Thread.sleep(20);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
