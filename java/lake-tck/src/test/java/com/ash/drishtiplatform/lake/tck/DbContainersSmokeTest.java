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
package com.ash.drishtiplatform.lake.tck;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The containers part's smoke test: both servers start on free ports and answer. Run by {@code -Pcontainers} only; it fails without Docker. */
@Tag("containers")
class DbContainersSmokeTest {

    @Test
    void postgresStartsAndAnswers() {
        assertTrue(DbContainers.postgresAnswers(), "PostgreSQL answers its readiness probe");
        assertTrue(DbContainers.postgres().port() > 0);
    }

    @Test
    void aerospikeStartsAndAnswers() {
        assertTrue(DbContainers.aerospikeAnswers(), "Aerospike reports status ok");
        assertTrue(DbContainers.aerospike().port() > 0);
    }
}
