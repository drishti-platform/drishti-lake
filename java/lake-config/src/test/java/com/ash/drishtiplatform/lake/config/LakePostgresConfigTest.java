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

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** A postgres lake's file: its database keys, the refusal of a literal password, the explicit schema, and what a connector that names it is given. */
class LakePostgresConfigTest {

    static final Function<String, String> ENV = Map.of("PG_HOST", "db.internal")::get;

    static final String YAML = """
            lake: main-pg
            format: postgres
            database:
              url: jdbc:postgresql://${PG_HOST}:5432/risk?connectTimeout=5
              user: lake
              password-env: LAKE_PG_PASSWORD
              schema: lake_main
              pool:
                size: 8
              tls:
                enabled: true
            tables:
              trading.trade:
                kind: trade
            """;

    private static String with(String database) {
        return "lake: pg\nformat: postgres\ndatabase:\n" + database.indent(2) + "tables:\n  trading.trade:\n    kind: trade\n";
    }

    private static IllegalArgumentException refused(String yaml) {
        return assertThrows(IllegalArgumentException.class, () -> Lakes.parse(yaml, null, ENV));
    }

    @Test
    void theDatabaseKeysAreReadFlatAndTheRootIsTheDatabaseAndSchema() {
        Lake l = Lakes.parse(YAML, null, ENV);
        assertEquals("postgres", l.format());
        assertEquals("postgresql://db.internal:5432/risk/lake_main", l.root(), "no query, no secret, the schema is part of the place");
        assertEquals("jdbc:postgresql://db.internal:5432/risk?connectTimeout=5", l.database().get("url"));
        assertEquals("LAKE_PG_PASSWORD", l.database().get("password-env"));
        assertEquals("8", l.database().get("pool.size"));
        assertEquals("true", l.database().get("tls.enabled"));
        assertEquals("postgresql://db.internal:5432/risk/lake_main/trading/trade", l.location(l.require("trading", "trade")));
    }

    @Test
    void aLiteralPasswordIsRefusedButAReferenceIsFine() {
        String msg = refused(with("url: jdbc:postgresql://h/db\nschema: s\npassword: hunter2\n")).getMessage();
        assertTrue(msg.contains("database.password") && msg.contains("a secret is never written in a lake file"), msg);
        Lake l = Lakes.parse(with("url: jdbc:postgresql://h/db\nschema: s\npassword: ${PG_HOST}\n"), null, ENV);
        assertEquals("db.internal", l.database().get("password"));
        assertFalse(l.databasePublic().containsKey("password"), "a dump never shows it");
        assertFalse(l.describe().get("database").toString().contains("password"));
    }

    @Test
    void aPasswordInTheUrlIsRefused() {
        assertTrue(refused(with("url: jdbc:postgresql://h/db?password=x\nschema: s\n")).getMessage().contains("holds a password"));
        assertTrue(refused(with("url: jdbc:postgresql://u:p@h/db\nschema: s\n")).getMessage().contains("holds a password"));
    }

    @Test
    void theSchemaIsExplicitAndTheUrlAndKeysAreChecked() {
        assertTrue(refused(with("url: jdbc:postgresql://h/db\n")).getMessage().contains("database.schema"));
        assertTrue(refused(with("url: jdbc:postgresql://h/db\nschema: Bad\n")).getMessage().contains("lower-case"));
        assertTrue(refused(with("schema: s\n")).getMessage().contains("database.url"));
        assertTrue(refused(with("url: mysql://h/db\nschema: s\n")).getMessage().contains("database.url"));
        assertTrue(refused(with("url: jdbc:postgresql://h/db\nschema: s\nhost: x\n")).getMessage().contains("unknown key database.host"));
        assertTrue(refused(with("url: jdbc:postgresql://h/db\nschema: s\npassword: ${PG_HOST}\npassword-env: X\n")).getMessage().contains("not both"));
    }

    @Test
    void aPostgresLakeHasNoRootStorageOrCatalogAndOtherFormatsHaveNoDatabase() {
        assertTrue(refused(with("url: jdbc:postgresql://h/db\nschema: s\n").replace("format: postgres\n", "format: postgres\nroot: /x\n")).getMessage()
                .contains("a postgres lake is its database"));
        assertTrue(refused("lake: d\nformat: delta\ndatabase:\n  url: jdbc:postgresql://h/db\n").getMessage().contains("for a postgres or an aerospike lake"));
        assertTrue(refused("lake: d\nformat: oracle\n").getMessage().contains("delta, iceberg, postgres or aerospike"));
    }

    @Test
    void aConnectorThatNamesTheLakeIsGivenTheDatabaseSettingsAndTheLakeKeysAreTheLakes() {
        Lake l = Lakes.parse(YAML, null, ENV);
        Map<String, String> out = ConnectorLake.expand("pg-risk", "postgres", List.of("trade"), Map.of("lake", "main-pg"), () -> Lakes.of(l), w -> { });
        assertEquals("jdbc:postgresql://db.internal:5432/risk?connectTimeout=5", out.get("url"));
        assertEquals("lake_main", out.get("schema"));
        assertEquals("true", out.get("tls.enabled"));
        assertEquals("postgresql://db.internal:5432/risk/lake_main", out.get("root"));
        assertEquals("trading", out.get("domain"));
        for (String k : List.of("url", "user", "schema", "password", "password-env", "pool.size")) {
            assertTrue(ConnectorLake.lakeKey(k), k);
        }
        assertEquals(List.of("schema", "url"), ConnectorLake.overridden(Map.of("lake", "main-pg", "url", "x", "schema", "y")));
    }
}
