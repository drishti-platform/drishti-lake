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
package com.ash.drishtiplatform.lake.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** An aerospike lake's file: its database keys, the refusal of a literal password, the explicit hosts and namespace, and its root. */
class LakeAerospikeConfigTest {

    static final Function<String, String> ENV = Map.of("AS_HOST", "kv.internal")::get;

    static final String YAML = """
            lake: main-as
            format: aerospike
            database:
              hosts: ${AS_HOST}:3000,kv2.internal:3000
              namespace: risk
              user: lake
              password-env: LAKE_AS_PASSWORD
              max-row-bytes: 500000
              tls:
                enabled: true
            tables:
              trading.trade:
                kind: trade
            """;

    private static String with(String database) {
        return "lake: as\nformat: aerospike\ndatabase:\n" + database.indent(2) + "tables:\n  trading.trade:\n    kind: trade\n";
    }

    private static IllegalArgumentException refused(String yaml) {
        return assertThrows(IllegalArgumentException.class, () -> Lakes.parse(yaml, null, ENV));
    }

    @Test
    void theDatabaseKeysAreReadFlatAndTheRootIsTheFirstHostAndNamespace() {
        Lake l = Lakes.parse(YAML, null, ENV);
        assertEquals("aerospike", l.format());
        assertEquals("aerospike://kv.internal:3000/risk", l.root());
        assertEquals("kv.internal:3000,kv2.internal:3000", l.database().get("hosts"));
        assertEquals("risk", l.database().get("namespace"));
        assertEquals("true", l.database().get("tls.enabled"));
        assertEquals("aerospike://kv.internal:3000/risk/trading/trade", l.location(l.require("trading", "trade")));
    }

    @Test
    void acceptingTheAPRiskIsTrueOrFalseOnly() {
        assertEquals("true", Lakes.parse(with("hosts: h:3000\nnamespace: risk\naccept-ap-risk: true\n"), null, ENV).database().get("accept-ap-risk"));
        assertTrue(refused(with("hosts: h:3000\nnamespace: risk\naccept-ap-risk: maybe\n")).getMessage().contains("database.accept-ap-risk"));
        assertTrue(ConnectorLake.lakeKey("accept-ap-risk"));
    }

    @Test
    void hostsAndNamespaceAreNeverGuessedAndOtherKeysAreRefused() {
        assertTrue(refused(with("namespace: risk\n")).getMessage().contains("database.hosts"));
        assertTrue(refused(with("hosts: h:3000\n")).getMessage().contains("database.namespace"));
        assertTrue(refused(with("hosts: h:3000\nnamespace: risk\nschema: x\n")).getMessage().contains("unknown key database.schema"));
        assertTrue(refused(with("hosts: h:3000\nnamespace: bad.ns\n")).getMessage().contains("database.namespace"));
    }

    @Test
    void aLiteralPasswordIsRefusedButAReferenceIsFine() {
        String msg = refused(with("hosts: h:3000\nnamespace: n\npassword: hunter2\n")).getMessage();
        assertTrue(msg.contains("database.password") && msg.contains("a secret is never written in a lake file"), msg);
        Lake l = Lakes.parse(with("hosts: h:3000\nnamespace: n\npassword: ${AS_HOST}\n"), null, ENV);
        assertFalse(l.databasePublic().containsKey("password"), "a dump never shows it");
    }

    @Test
    void aRootAStorageOrADatabaseOfAnotherFormatIsRefused() {
        assertTrue(refused("lake: as\nformat: aerospike\nroot: /x\ndatabase:\n  hosts: h:3000\n  namespace: n\ntables:\n  a.b:\n    kind: k\n").getMessage().contains("no root"));
        assertTrue(refused("lake: d\nformat: delta\ndatabase:\n  hosts: h:3000\n  namespace: n\ntables:\n  a.b:\n    kind: k\n").getMessage().contains("aerospike"));
    }
}
