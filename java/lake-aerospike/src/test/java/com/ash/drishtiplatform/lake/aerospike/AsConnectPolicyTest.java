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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** What every client the store makes is set to, without a server: expiry, timeouts, retries and TLS (no cluster is contacted). */
class AsConnectPolicyTest {

    private static Map<String, String> given() {
        Map<String, String> m = new HashMap<>();
        m.put("hosts", "h1:3000");
        m.put("namespace", "ns");
        return m;
    }

    private static AsConnect of(Map<String, String> m) {
        return AsConnect.of(AsConnect.settings(m, k -> null), k -> null);
    }

    @Test
    void everyWriteNeverExpiresWhateverTheNamespaceDefaultIs() {
        var p = of(given()).policy();
        assertEquals(-1, p.writePolicyDefault.expiration);
        assertEquals(-1, p.batchWritePolicyDefault.expiration);
    }

    @Test
    void timeoutsAreExplicitWithSaneDefaultsAndSettable() {
        var p = of(given()).policy();
        assertEquals(10_000, p.readPolicyDefault.totalTimeout);
        assertEquals(30_000, p.writePolicyDefault.totalTimeout);
        assertEquals(60_000, p.batchPolicyDefault.totalTimeout);
        assertEquals(60_000, p.batchParentPolicyWriteDefault.totalTimeout);
        Map<String, String> m = given();
        m.put("read-timeout-ms", "2000");
        m.put("write-timeout-ms", "3000");
        m.put("batch-timeout-ms", "4000");
        var q = of(m).policy();
        assertEquals(2_000, q.readPolicyDefault.totalTimeout);
        assertEquals(3_000, q.writePolicyDefault.totalTimeout);
        assertEquals(4_000, q.batchPolicyDefault.totalTimeout);
        m.put("batch-timeout-ms", "10");
        assertThrows(IllegalArgumentException.class, () -> of(m));
    }

    @Test
    void tlsWithHostnameVerificationOffStillUsesTls() {
        Map<String, String> m = given();
        m.put("tls.enabled", "true");
        m.put("tls.verify-hostname", "false");
        AsConnect c = of(m);
        assertNotNull(c.tls(), "TLS material is built");
        assertNotNull(c.policy().tlsPolicy, "the client is told to use TLS");
        assertNull(c.hosts()[0].tlsName, "no name to check: the certificate's name is not verified");
        m.put("tls.verify-hostname", "true");
        assertEquals("h1", of(m).hosts()[0].tlsName);
    }
}
