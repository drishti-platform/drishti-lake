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
package com.ash.drishtiplatform.lake.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.ash.drishtiplatform.lake.spi.TableRef;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The database settings and the names the store gives things: no database needed. */
class PgSettingsTest {

    static final Function<String, String> ENV = k -> k.equals("PG_PW") ? "s3cret" : null;

    private static Map<String, String> given(String... kv) {
        Map<String, String> m = new HashMap<>(Map.of("url", "jdbc:postgresql://db:5432/lake", "schema", "lake_main"));
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    @Test
    void thePasswordComesFromAnEnvironmentVariableByNameAndNeverShowsInTheSettingsText() {
        PgConnect.Settings s = PgConnect.settings(given("user", "lake", "password-env", "PG_PW", "pool.size", "4"), ENV);
        assertEquals("s3cret", s.password());
        assertEquals(4, s.poolSize());
        assertEquals(60, s.poolTimeoutSeconds());
        assertFalse(s.toString().contains("s3cret"));
        assertTrue(s.toString().contains("password=set"));
    }

    @Test
    void aQueryConnectorsDatabaseNeedsNoSchemaButAGivenOneIsChecked() {
        Map<String, String> none = given("user", "lake", "password-env", "PG_PW");
        none.remove("schema");
        PgConnect.Settings s = PgConnect.connectorSettings(none, ENV);
        assertEquals("", s.schema());
        assertEquals("s3cret", s.password());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.connectorSettings(given("schema", "Bad-Name"), ENV)).getMessage().contains("lower-case"));
        assertEquals(Map.of("url", "jdbc:postgresql://db:5432/lake", "schema", "lake_main", "user", "u", "tls.enabled", "true"),
                PgLakes.databaseOf(Map.of("url", "jdbc:postgresql://db:5432/lake", "schema", "lake_main", "user", "u", "tls.enabled", "true", "root", "x", "domain", "d")));
        assertEquals(Map.of(), PgLakes.databaseOf(Map.of("root", "x")));
    }

    @Test
    void aLoadFilesDatabaseBlockWithOnlyTheLoginTakesItsUrlAndSchemaFromTheRoot() {
        String root = "postgresql://db.test:5432/lake/lake_bound";
        PgLakes.bind(root, Map.of("user", "u", "password-env", "PG_PW"));
        assertEquals(Map.of("url", "jdbc:postgresql://db.test:5432/lake", "schema", "lake_bound", "user", "u", "password-env", "PG_PW"), PgLakes.settingsOf(null, root));
        assertFalse(PgConnect.hasPassword(""));
    }

    @Test
    void aSchemaIsExplicitAndAnUnsetPasswordVariableOrBothPasswordFormsAreRefusedInWords() {
        Map<String, String> noSchema = given();
        noSchema.remove("schema");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(noSchema, ENV)).getMessage().contains("database.schema"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("schema", "Bad-Name"), ENV)).getMessage().contains("lower-case"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("password-env", "UNSET_ONE"), ENV)).getMessage()
                .contains("UNSET_ONE: the environment variable is not set"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("password-env", "PG_PW", "password", "x"), ENV)).getMessage()
                .contains("not both"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("url", "mysql://x"), ENV)).getMessage().contains("jdbc:postgresql"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("pool.size", "0"), ENV)).getMessage().contains("pool.size"));
    }

    @Test
    void aPasswordInTheUrlIsRefusedInEitherForm() {
        for (String url : List.of("jdbc:postgresql://db/lake?user=a&password=x", "jdbc:postgresql://db/lake?PASSWORD=x", "jdbc:postgresql://a:b@db/lake")) {
            String msg = assertThrows(IllegalArgumentException.class, () -> PgConnect.settings(given("url", url), ENV)).getMessage();
            assertTrue(msg.contains("password-env") && !msg.contains("=x"), msg);
        }
        assertFalse(PgConnect.hasPassword("jdbc:postgresql://db:5432/lake?connectTimeout=5"));
    }

    @Test
    void tlsSettingsAreKeptAndAnUrlThatAlsoCarriesDriverOptionsIsRefused() {
        PgConnect.Settings s = PgConnect.settings(given("tls.enabled", "true", "tls.ca-file", "/etc/ca.pem"), ENV);
        assertEquals(Map.of("tls.enabled", "true", "tls.ca-file", "/etc/ca.pem"), s.tls());
        PgConnect.Settings both = PgConnect.settings(given("url", "jdbc:postgresql://db/lake?sslmode=require", "tls.enabled", "true"), ENV);
        assertTrue(assertThrows(RuntimeException.class, () -> PgConnect.of(both, ENV)).getMessage().contains("one way"));
    }

    @Test
    void aTableIsRelationDomainUnderscoresTableAndANameThatDoesNotFitIsRefusedNotMangled() {
        assertEquals("risk__trade", PgNames.relation(new TableRef("postgres://h/db", "Risk", "Trade")));
        assertEquals("risk__trade_p20261201", PgNames.partition("risk__trade", java.time.LocalDate.of(2026, 12, 1)));
        assertEquals("risk__trade-eod", PgNames.relation("risk", "trade-eod"));        // a hyphen is kept (every name is quoted)
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgNames.relation("risk", "trade eod")).getMessage().contains("never changed silently"));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> PgNames.relation("risk", "x".repeat(60))).getMessage().contains("53"));
        assertEquals("\"a\"\"b\"", PgNames.q("a\"b"));
    }
}
