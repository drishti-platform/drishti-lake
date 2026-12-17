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

    private LoadFaults() {
    }

    /** Called with the data files written and the commit not yet made. */
    static void beforeCommit() throws IOException {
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
}
