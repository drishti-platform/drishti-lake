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
package com.ash.drishtiplatform.lake.aerospike;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The consistency check of the cluster ({@link AsCluster}): a single node and a strongly consistent namespace pass; several AP nodes are refused in words unless accepted. */
class AsClusterTest {

    private static final String AP = "name=test;replication-factor=2;strong-consistency=false;default-ttl=0";
    private static final String SC = "name=test;replication-factor=2;strong-consistency=true;default-ttl=0";

    @Test
    void aSingleNodePasses() {
        assertDoesNotThrow(() -> AsCluster.check("h:3000", "test", new AsCluster.View(1, AP), false));
        assertDoesNotThrow(() -> AsCluster.check("h:3000", "test", new AsCluster.View(1, null), false));
    }

    @Test
    void aStronglyConsistentNamespacePassesOnManyNodes() {
        assertDoesNotThrow(() -> AsCluster.check("h:3000", "test", new AsCluster.View(3, SC), false));
        assertTrue(AsCluster.strong(SC));
        assertFalse(AsCluster.strong(AP));
        assertFalse(AsCluster.strong(null));
    }

    @Test
    void severalNodesInTheDefaultModeAreRefusedNamingTheRiskAndTheWayOut() {
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> AsCluster.check("h:3000 namespace test", "test", new AsCluster.View(2, AP), false));
        assertTrue(e.getMessage().contains("2 nodes") && e.getMessage().contains("not strongly consistent"), e.getMessage());
        assertTrue(e.getMessage().contains("network split") && e.getMessage().contains("only one of two commits"), e.getMessage());
        assertTrue(e.getMessage().contains("database.accept-ap-risk: true") && e.getMessage().contains("strong-consistency true"), e.getMessage());
    }

    @Test
    void aNamespaceThatCannotBeReadIsNotTakenAsConsistent() {
        assertThrows(IllegalStateException.class, () -> AsCluster.check("h:3000", "test", new AsCluster.View(2, null), false));
    }

    @Test
    void theRiskAcceptedInTheLakeFilePassesTheCheck() {
        assertDoesNotThrow(() -> AsCluster.check("h:3000", "test", new AsCluster.View(2, AP), true));
    }

    @Test
    void theFlagIsTrueOrFalseOnly() {
        java.util.Map<String, String> given = new java.util.HashMap<>(java.util.Map.of("hosts", "h:3000", "namespace", "test"));
        assertFalse(AsConnect.settings(given, k -> null).acceptApRisk());
        given.put("accept-ap-risk", "true");
        assertTrue(AsConnect.settings(given, k -> null).acceptApRisk());
        given.put("accept-ap-risk", "maybe");
        assertThrows(IllegalArgumentException.class, () -> AsConnect.settings(given, k -> null));
    }
}
