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

import static com.ash.drishtiplatform.lake.aerospike.AsFixture.load;
import static com.ash.drishtiplatform.lake.aerospike.AsFixture.row;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The cluster check against a real single node, and with the cluster's view stubbed (a two-node cluster is too heavy to start): the refusal and
 * the override; then what S4c does with the namespace: the registry listed by table on the server, and a table or a lake removed by truncate.
 */
@Tag("containers")
class AsClusterContainerTest {

    private static final LocalDate D1 = LocalDate.of(2026, 11, 3);

    private static AsConnect connector(Map<String, String> more) {
        DbContainers.Endpoint e = DbContainers.aerospike();
        Map<String, String> given = new java.util.HashMap<>(Map.of("hosts", e.host() + ":" + e.port(), "namespace", DbContainers.AEROSPIKE_NAMESPACE));
        given.putAll(more);
        return AsConnect.of(AsConnect.settings(given, k -> null), k -> null);
    }

    @Test
    void aSingleNodeServerPassesAndItsViewIsOneNodeNotStrong() throws Exception {
        AsFixture fx = new AsFixture("cluster");                   // connects (and so is checked) in its constructor
        try {
            AsCluster.View v = AsCluster.view(fx.connect.client(), DbContainers.AEROSPIKE_NAMESPACE);
            assertEquals(1, v.nodes());
            assertFalse(AsCluster.strong(v.namespaceInfo()), v.namespaceInfo());
        } finally {
            fx.close();
        }
    }

    @Test
    void aTwoNodeAPClusterIsRefusedAndItsClientIsNotKept() {
        AsConnect c = connector(Map.of()).withViewer((client, ns) -> new AsCluster.View(2, "name=test;strong-consistency=false"));
        try {
            IllegalStateException e = assertThrows(IllegalStateException.class, c::client);
            assertTrue(e.getMessage().contains("only one of two commits"), e.getMessage());
            assertThrows(IllegalStateException.class, c::client);       // refused again: nothing was kept from the first try
        } finally {
            c.close();
        }
    }

    @Test
    void theSameClusterPassesWithTheRiskAcceptedOrAStrongNamespace() {
        AsConnect accepted = connector(Map.of("accept-ap-risk", "true")).withViewer((client, ns) -> new AsCluster.View(2, "strong-consistency=false"));
        AsConnect strong = connector(Map.of()).withViewer((client, ns) -> new AsCluster.View(3, "strong-consistency=true"));
        try {
            assertDoesNotThrow(accepted::client);
            assertDoesNotThrow(strong::client);
        } finally {
            accepted.close();
            strong.close();
        }
    }

    @Test
    void theRegistryIsListedForTheTableOnly() throws Exception {
        AsFixture fx = new AsFixture("registry");
        try {
            TableRef a = fx.table("a");
            TableRef b = fx.table("b");
            load(fx.store, fx.spec("a", false, "L1"), D1, row("a1", "L1"));
            load(fx.store, fx.spec("b", false, "L2"), D1, row("b1", "L2"), row("b2", "L2"));
            assertEquals(1, fx.store.segmentStore(a).listSegments().size());
            assertEquals(1, fx.store.segmentStore(b).listSegments().size());
            assertEquals(List.of(), fx.store.segmentStore(fx.table("none")).listSegments().keySet().stream().toList());
        } finally {
            fx.close();
        }
    }

    @Test
    void aTableRemovedByTruncateIsEmptyWhenMadeAgain() throws Exception {
        AsFixture fx = new AsFixture("dropt");
        try {
            TableRef t = fx.table("trade");
            load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"), row("b", "L1"));
            assertTrue(fx.store.exists(AsFixture.RUNTIME, t));
            fx.store.dropTable(t);
            Thread.sleep(1500);                                    // a truncate takes effect at its server time; the next write must come after it
            assertFalse(fx.store.exists(AsFixture.RUNTIME, t));
            load(fx.store, fx.spec("trade", false, "L2"), D1, row("c", "L2"));
            assertEquals(List.of("c@L2"), fx.read(t));
            assertEquals(Map.of(D1, 1L), fx.store.dates(AsFixture.RUNTIME, t));
        } finally {
            fx.close();
        }
    }

    @Test
    void aLakeRemovedByTruncateHasNoTables() throws Exception {
        AsFixture fx = new AsFixture("dropl");
        try {
            load(fx.store, fx.spec("trade", false, "L1"), D1, row("a", "L1"));
            assertFalse(fx.store.tables().isEmpty());
            fx.store.dropLake();
            Thread.sleep(1500);
            assertEquals(List.of(), fx.store.tables());
        } finally {
            fx.close();
        }
    }
}
