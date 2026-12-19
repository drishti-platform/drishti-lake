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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The lake files: reading with defaults and environment references, every refusal naming its key, several tables of one kind, a
 * connector's settings from its lake, the one migration warning, the migration of old connector files, the check against a table on disk,
 * a pack's entry copied once, and the command the Python tools run. Every file is written under a temporary folder.
 */
class LakesTest {

    /** A runtime with no host and no settings. */
    private static final com.ash.drishtiplatform.lake.LakeRuntime RT = com.ash.drishtiplatform.lake.LakeRuntime.builder().build();

    @TempDir
    Path tmp;

    static final Function<String, String> ENV = Map.of("BUCKET", "acme-lake")::get;

    static final String MAIN = """
            lake: main
            format: delta
            root: s3://${BUCKET}/delta
            storage:
              region: ${AWS_REGION:us-east-1}
            defaults:
              sort-by: id
              file-rows: 250000
            tables:
              trading.trade_endur:
                kind: trade
                partition-by: [PRODUCT_TYPE]
                promote: [TRADE_ID, PRODUCT_TYPE, COUNTERPARTY]
              trading.trade_murex:
                kind: trade
                partition-by: [PRODUCT_TYPE]
              risk.pnl-vector:
                promote: [VALUE_TYPE, TRADE_ID]
                vectors: [PNL]
                load-mode: append
            """;

    private Lake main() {
        return Lakes.parse(MAIN, "main", ENV);
    }

    @Test
    void aLakeIsReadWithItsDefaultsAndReferences() {
        Lake l = main();
        assertEquals("s3://acme-lake/delta", l.root());
        assertEquals("us-east-1", l.storage().get("region"));
        LakeTable t = l.require("trading", "trade", "trade_endur");
        assertEquals(List.of("business_date", "PRODUCT_TYPE"), t.partitionColumns());
        assertEquals(List.of("id"), t.sortBy());
        assertEquals(250000, t.layoutNumber("file-rows", 0));
        assertEquals("s3://acme-lake/delta/trading/trade_endur", l.location(t));
        LakeTable v = l.require(null, "pnl-vector");
        assertTrue(v.appends());
        assertEquals("risk/pnl-vector", v.path());
        assertFalse(l.require(null, "trade", "trade_murex").appends());
    }

    /** {@code retention: 7y} keeps business dates; a block {@code {ttl, on, max-rows}} is the table's row retention (DATA_LAKE_GUIDE.md section 2.7). */
    @Test
    void aTablesRetentionIsBusinessDatesOrARowBlock() {
        Lake l = Lakes.parse("""
                lake: main
                format: delta
                tables:
                  trading.trade:
                    retention: 7y
                  news.item:
                    retention: {ttl: 8h, on: UPDATED_AT, max-rows: 100000, dates: 2y}
                """, "main", ENV);
        assertEquals("7y", l.tables().get("trading.trade").retention());
        assertTrue(l.tables().get("trading.trade").rowRetention().isEmpty());
        LakeTable n = l.tables().get("news.item");
        assertEquals(Map.of("ttl", "8h", "on", "UPDATED_AT", "max-rows", "100000"), n.rowRetention());
        assertEquals("2y", n.retention());
        assertEquals(n.rowRetention(), n.describe().get("row-retention"));
        assertRefused("lake: main\nformat: delta\ntables:\n  news.item:\n    retention: {ttl: 8h, soon: 1}\n", "retention.soon");
    }

    @Test
    void severalTablesOfOneKindAreNamedNeverGuessed() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> main().require(null, "trade"));
        assertTrue(e.getMessage().contains("trading.trade_endur") && e.getMessage().contains("trading.trade_murex"), e.getMessage());
        IllegalArgumentException none = assertThrows(IllegalArgumentException.class, () -> main().require(null, "desk-pnl"));
        assertTrue(none.getMessage().contains("never creates a table"), none.getMessage());
    }

    @Test
    void aLakesFormatStatedOnceAsAVariableIsInheritedByEveryTableAndAnExplicitPinIsKept() {   // ruling A5: config/lakes/demo.yaml states the format once
        String file = "lake: x\nformat: ${lake.format:delta}\nroot: /r\ntables:\n  a.b: {}\n  a.c: {format: delta}\n";
        Lake d = Lakes.parse(file, "x", k -> null);
        assertEquals("delta", d.format());
        assertEquals("delta", d.tables().get("a.b").format());
        Lake i = Lakes.parse(file, "x", k -> "lake.format".equals(k) ? "iceberg" : null);
        assertEquals("iceberg", i.format());
        assertEquals("iceberg", i.tables().get("a.b").format());     // inherited: follows the variable
        assertEquals("delta", i.tables().get("a.c").format());       // its own pin stays: a load that says otherwise is refused by LoadConfig.agree
    }

    @Test
    void everyRefusalNamesItsKey() {
        assertRefused("lake: main\nroot: /x\ntables:\n  t.k:\n    partition-by: [business_date]\n", "business_date is always the first");
        assertRefused("lake: main\nroot: /x\ntables:\n  t.k:\n    partition-by: [A, B, C, D, E]\n", "at most 4");
        assertRefused("lake: main\nroot: /x\ntables:\n  t.k:\n    load-mode: upsert\n", "load-mode upsert");
        assertRefused("lake: main\nroot: /x\ntables:\n  t.k:\n    colour: red\n", "unknown key tables.t.k.colour");
        assertRefused("lake: main\nformat: parquet\nroot: /x\n", "delta, iceberg, postgres or aerospike");
        assertRefused("lake: main\nroot: s3://b\nstorage:\n  secret-key: abc\n", "a secret is never written");
        assertRefused("lake: other\nroot: /x\n", "differs from the file's name");
        assertRefused("lake: main\nroot: mem://feeds\n", "memory.max-mb");
        assertRefused("lake: main\nroot: s3://${NOT_SET}/x\n", "NOT_SET is not set");
        assertRefused("lake: main\nroot: /x\ntables:\n  nodot: {}\n", "<domain>.<kind>");
        assertRefused("lake: main\nroot: ${drishti.data.dir:./data}/delta\n", "Drishti Lake's ${lake.data.dir}");   // a host's name: refused
    }

    @Test
    void managedIsAKnownKeyDefaultingToTrue() throws Exception {
        assertEquals(true, Lakes.parse("lake: main\nroot: /x\n", "main", ENV).managed());
        assertEquals(true, Lakes.parse("lake: main\nmanaged: true\nroot: /x\n", "main", ENV).managed());
        Lake open = Lakes.parse("lake: main\nmanaged: false\nroot: /x\n", "main", ENV);
        assertEquals(false, open.managed());
        assertEquals(false, open.describe().get("managed"));
        assertEquals(false, Lakes.parse("lake: main\nmanaged: \"false\"\nroot: /x\n", "main", ENV).managed());
        assertRefused("lake: main\nmanaged: false\n", "an unmanaged lake");
        assertEquals("${AK}", Lakes.parse("lake: main\nmanaged: false\nroot: /x\nstorage:\n  access-key: ${AK}\n", "main", k -> "v").storageRefs().get("access-key"));
        assertRefused("lake: main\nmanaged: maybe\nroot: /x\n", "managed: is true or false");
        assertRefused("lake: main\nmanaged: 3\nroot: /x\n", "managed: is true or false");
        java.nio.file.Path f = java.nio.file.Files.createTempFile(java.nio.file.Path.of(System.getProperty("java.io.tmpdir")), "main", ".yaml");
        try {
            java.nio.file.Files.writeString(f, "lake: x\nmanaged: false\n");
            assertEquals(false, Lakes.managedOf(f));
            java.nio.file.Files.writeString(f, "lake: x\n");
            assertEquals(true, Lakes.managedOf(f));
        } finally {
            java.nio.file.Files.deleteIfExists(f);
        }
    }

    private static void assertRefused(String yaml, String words) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Lakes.parse(yaml, "main", ENV));
        assertTrue(e.getMessage().contains(words), e.getMessage());
    }

    @Test
    void referencesNestAndADottedNameIsReadThroughTheSettingsGiven() {
        // the build's surefire sets lake.data.dir (target/test-data), and a system property comes before the environment's form
        String before = System.clearProperty("lake.data.dir");
        try {
            Function<String, String> env = Map.of("LAKE_DATA_DIR", "/srv/drishti")::get;
            Lake l = Lakes.parse("lake: main\nroot: ${DRISHTI_DELTA_ROOT:${lake.data.dir:./data}/delta}\n", "main", env);
            assertEquals("/srv/drishti/delta", l.root());
            assertEquals("./data/delta", Lakes.parse("lake: main\nroot: ${DRISHTI_DELTA_ROOT:${lake.data.dir:./data}/delta}\n", "main",
                    k -> null).root());
            System.setProperty("lake.data.dir", "/opt/drishti");
            assertEquals("/srv/drishti/delta", Lakes.parse("lake: main\nroot: ${DRISHTI_DELTA_ROOT:${lake.data.dir:./data}/delta}\n",
                    "main", env).root(), "a lookup given is the only one read: no system property behind it (LK-6)");
            assertEquals("/opt/drishti/delta", Lakes.parse("lake: main\nroot: ${DRISHTI_DELTA_ROOT:${lake.data.dir:./data}/delta}\n",
                    "main", com.ash.drishtiplatform.lake.LakeRuntime.fromProcess().settings()).root(), "the process's settings: the property first");
        } finally {
            if (before == null) {
                System.clearProperty("lake.data.dir");
            } else {
                System.setProperty("lake.data.dir", before);
            }
        }
    }

    @Test
    void aCatalogLakeNeedsNoRootAndTheDemoLakeIsShipped() {
        Lake rest = Lakes.parse("lake: main\nformat: iceberg\ncatalog: {type: rest, uri: 'http://c:8181', namespace: risk}\n"
                + "tables:\n  risk.trade: {}\n", "main", ENV);
        Map<String, String> s = ConnectorLake.expand("t", "iceberg", List.of("trade"), Map.of("lake", "main"), () -> Lakes.of(rest), x -> { });
        assertFalse(s.containsKey("root"));
        assertEquals("rest", s.get("catalog"));
        assertEquals("http://c:8181", s.get("uri"));
        assertEquals("risk", s.get("domain"));
        // a lake the host ships comes through its LakeCatalog (aLiveModulesShippedLakesAreReadAndLeaveWithIt); its demo lake is its own check
    }

    @Test
    void aJdbcCatalogLakeHandsItsSettingsToTheConnectorAndKeepsNoPasswordValue() {
        Lake jdbc = Lakes.parse("lake: main\nformat: iceberg\nroot: /srv/wh\ncatalog: {type: jdbc, url: 'jdbc:postgresql://db:5432/cat', user: lake, password-env: CAT_PASSWORD}\n"
                + "tables:\n  risk.trade: {}\n", "main", ENV);
        Map<String, String> s = ConnectorLake.expand("t", "iceberg", List.of("trade"), Map.of("lake", "main"), () -> Lakes.of(jdbc), x -> { });
        assertEquals("jdbc", s.get("catalog"));
        assertEquals("jdbc:postgresql://db:5432/cat", s.get("url"));
        assertEquals("CAT_PASSWORD", s.get("password-env"));      // the NAME of the variable, never a password
        assertEquals("/srv/wh", s.get("root"));
        assertEquals("risk", s.get("domain"));
        IllegalArgumentException delta = assertThrows(IllegalArgumentException.class,
                () -> Lakes.parse("lake: d\nformat: delta\ncatalog: {type: jdbc, url: 'jdbc:postgresql://db/x'}\n", "d", ENV));
        assertTrue(delta.getMessage().contains("catalog: is Iceberg's"));
        IllegalArgumentException secret = assertThrows(IllegalArgumentException.class,
                () -> Lakes.parse("lake: d\nformat: iceberg\ncatalog: {type: jdbc, url: 'jdbc:postgresql://db/x', password: plain}\n", "d", ENV));
        assertTrue(secret.getMessage().contains("a secret is never written in a lake file"));
        IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class,
                () -> Lakes.parse("lake: d\nformat: iceberg\ncatalog: {type: hive}\n", "d", ENV));
        assertTrue(unknown.getMessage().contains("rest, glue, s3tables or jdbc"));
    }

    @Test
    void aLakeConnectorOpensTheStoreOfItsTablesAndNeverTwoStores() {
        Lake mixed = Lakes.parse("lake: main\nformat: delta\ntables:\n  risk.trade: {format: iceberg}\n  risk.trade_b: {format: iceberg, kind: trade_b}\n"
                + "  risk.pnl: {}\n", "main", ENV);
        java.util.function.Supplier<Lakes> lakes = () -> Lakes.of(mixed);
        assertEquals("iceberg", ConnectorLake.expand("t", "lake", List.of("trade"), Map.of("lake", "main"), lakes, x -> { }).get("format"));
        assertEquals("delta", ConnectorLake.expand("p", "lake", List.of("pnl"), Map.of("lake", "main"), lakes, x -> { }).get("format"));
        IllegalArgumentException two = assertThrows(IllegalArgumentException.class,
                () -> ConnectorLake.expand("both", "lake", List.of("trade", "pnl"), Map.of("lake", "main"), lakes, x -> { }));
        assertTrue(two.getMessage().contains("reads tables of two stores (delta: pnl; iceberg: trade)") && two.getMessage().contains("one connector per store"),
                two.getMessage());
    }

    @Test
    void aChildProcessIsHandedTheSettingsTheLakeFilesUse() throws Exception {
        Path lakes = Files.createDirectories(tmp.resolve("env-lakes"));
        Files.writeString(lakes.resolve("main.yaml"), "lake: main\nroot: ${SITE_LAKE_ROOT:/x}/delta\n");
        com.ash.drishtiplatform.lake.LakeRuntime host = com.ash.drishtiplatform.lake.LakeRuntime.builder()                     // as a --setting of the server
                .settings(Map.of(Lakes.PROPERTY, lakes.toString(), "SITE_LAKE_ROOT", "/srv/lake", "UNRELATED", "y")).build();
        Map<String, String> env = Lakes.environment(host);
        assertEquals("/srv/lake", env.get("SITE_LAKE_ROOT"));
        assertFalse(env.containsKey("UNRELATED"));
        assertEquals("/srv/lake/delta", Lakes.read(lakes, env::get).get("main").root());   // the child resolves it the same way
    }

    @Test
    void anInMemoryStoreIsALake() {
        Lake l = Lakes.parse("lake: feeds\nroot: mem://feeds\nmemory:\n  max-mb: 512\n  contract: vendor-no-disk\ntables:\n  news.news: {}\n",
                "feeds", ENV);
        assertTrue(l.inMemory());
        assertEquals("feeds", l.store());
        assertEquals("512", l.memory().get("max-mb"));
        assertEquals("feeds", Lakes.of(l).memoryStore("feeds").orElseThrow().name());
    }

    @Test
    void aConnectorThatNamesALakeGetsItsSettingsFromIt() {
        Lakes lakes = Lakes.of(main());
        List<String> warned = new ArrayList<>();
        Map<String, String> s = ConnectorLake.expand("risk-store", "delta", List.of("pnl-vector"), Map.of("lake", "main", "refresh-seconds", "5"),
                () -> lakes, warned::add);
        assertEquals("s3://acme-lake/delta", s.get("root"));
        assertEquals("risk", s.get("domain"));
        assertEquals("VALUE_TYPE,TRADE_ID", s.get("layout.pnl-vector.columns"));
        assertEquals("PNL", s.get("layout.pnl-vector.vectors"));
        assertEquals("us-east-1", s.get("s3.region"));
        assertEquals("5", s.get("refresh-seconds"));
        assertFalse(s.containsKey("lake"));

        Map<String, String> endur = ConnectorLake.expand("trade-endur", "delta", List.of("trade"),
                Map.of("lake", "main", "lake-tables", "trading.trade_endur"), () -> lakes, warned::add);
        assertEquals("trade_endur", endur.get("table.trade"));
        assertEquals("trading", endur.get("domain"));

        assertTrue(warned.isEmpty());
        // both forms: the connector's own path wins over the lake file's root, the rest still the lake's, and it is said
        Map<String, String> both = ConnectorLake.expand("x", "delta", List.of("pnl-vector"), Map.of("lake", "main", "root", "s3://vendor/delta"),
                () -> lakes, warned::add);
        assertEquals("s3://vendor/delta", both.get("root"));
        assertEquals("risk", both.get("domain"));
        assertEquals("PNL", both.get("layout.pnl-vector.vectors"));
        assertEquals(List.of("root"), ConnectorLake.overridden(Map.of("lake", "main", "root", "s3://vendor/delta")));
        assertEquals(1, warned.size());
        assertTrue(warned.get(0).contains("its own values win"), warned.get(0));
        warned.clear();

        Map<String, String> other = ConnectorLake.expand("files", "file", List.of(), Map.of("root", "/x"), () -> {
            throw new AssertionError("a connector of another plugin never reads the lakes");
        }, warned::add);
        assertEquals("/x", other.get("root"));
    }

    @Test
    void aConnectorThatNamesItsTablesByPathIsAFormOfItsOwnWithoutAWarning() {
        List<String> warned = new ArrayList<>();
        Map<String, String> path = Map.of("root", "s3://vendor-bucket/delta", "domain", "risk", "layout.pnl-vector.columns", "A");
        assertEquals(path, ConnectorLake.expand("vendor", "delta", List.of("pnl-vector"), path, Lakes::of, warned::add));
        assertTrue(warned.isEmpty());
    }

    @Test
    void anS3RootResolvesThroughTheSameReader() {
        Lake l = Lakes.parse("lake: shared\nroot: s3://${LAKE_BUCKET:acme-lake}/delta\nstorage: {region: us-east-1}\ntables:\n  risk.pnl-vector: {vectors: [PNL]}\n",
                "shared", k -> null);
        assertEquals("s3://acme-lake/delta", l.root());
        assertEquals("s3://acme-lake/delta/risk/pnl-vector", l.location(l.tables().get("risk.pnl-vector")));
        Map<String, String> s = ConnectorLake.expand("risk-store", "delta", List.of("pnl-vector"), Map.of("lake", "shared"), () -> Lakes.of(l), x -> { });
        assertEquals("s3://acme-lake/delta", s.get("root"));
        assertEquals("us-east-1", s.get("s3.region"));
    }

    @Test
    void aPacksEntryIsCopiedIntoTheLakeFileOnce() throws Exception {
        Path pack = Files.createDirectories(tmp.resolve("packs/demo"));
        Files.writeString(pack.resolve("pack.yaml"), """
                pack: demo
                lake:
                  tables:
                    risk.desk-pnl:
                      promote: [DESK_ID, CURRENCY]
                      id: DESK_PNL_ID
                """);
        Path lakes = Files.createDirectories(tmp.resolve("lakes"));
        Files.writeString(lakes.resolve("main.yaml"), "# header\nlake: main\nroot: /x\ntables:\n  risk.pnl-vector: {}\n");
        LakeTable entry = PackEntry.read(RT, pack, "desk-pnl", null).toTable("desk-pnl");
        assertTrue(LakeFiles.addTable(lakes.resolve("main.yaml"), entry));
        assertFalse(LakeFiles.addTable(lakes.resolve("main.yaml"), entry));
        Lake l = Lakes.read(lakes, ENV).get("main");
        assertEquals("DESK_PNL_ID", l.require("risk", "desk-pnl").id());
        assertTrue(Files.readString(lakes.resolve("main.yaml")).startsWith("# header"));
    }

    @Test
    void aLiveModulesShippedLakesAreReadAndLeaveWithIt() throws Exception {
        Path jar = Files.createDirectories(tmp.resolve("module/drishti/lakes"));         // a module loaded from a .dmod by its own loader
        Files.writeString(jar.resolve("shipped.txt"), "# the module's lakes\nmod-official\n");
        Files.writeString(jar.resolve("mod-official.yaml"), "lake: mod-official\nroot: /m\ntables:\n  risk-results.x:\n    kind: x\n");
        Path empty = Files.createDirectories(tmp.resolve("none"));
        try (java.net.URLClassLoader loader = new java.net.URLClassLoader(new java.net.URL[] {tmp.resolve("module").toUri().toURL()}, null)) {
            assertFalse(Lakes.read(empty, ENV).find("mod-official").isPresent());
            com.ash.drishtiplatform.lake.LakeRuntime host = com.ash.drishtiplatform.lake.LakeRuntime.builder().settings(ENV, null).catalog(new com.ash.drishtiplatform.lake.spi.LakeCatalog() {   // a host's catalog
                @Override
                public List<String> shippedLakes() {
                    return Lakes.shippedIn(loader, "drishti/lakes/shipped.txt");
                }

                @Override
                public java.io.InputStream shippedLake(String name) {
                    return loader.getResourceAsStream("drishti/lakes/" + name + ".yaml");
                }
            }).build();
            assertTrue(Lakes.shipped(host).contains("mod-official"));
            assertEquals("/m", Lakes.read(host, empty).get("mod-official").root());
            assertFalse(Lakes.read(empty, ENV).find("mod-official").isPresent());
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();   // the command line with the host's runtime sees it too
            assertEquals(0, LakesCli.run(host, new String[] {"table", "--dir", empty.toString(), "--lake", "mod-official", "--kind", "x"},
                    new java.io.PrintStream(out, true, java.nio.charset.StandardCharsets.UTF_8)));
            assertTrue(out.toString(java.nio.charset.StandardCharsets.UTF_8).contains("\"root\" : \"/m\""), out.toString());
        }
    }

    @Test
    void theCommandPrintsJsonOrTheRefusal() throws Exception {
        Path lakes = Files.createDirectories(tmp.resolve("lakes"));
        Files.writeString(lakes.resolve("demo.yaml"), "lake: demo\nroot: /x\ntables:\n  trading.trade_endur:\n    kind: trade\n");
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        assertEquals(0, LakesCli.run(new String[] {"table", "--dir", lakes.toString(), "--lake", "demo", "--kind", "trade"},
                new java.io.PrintStream(out, true, java.nio.charset.StandardCharsets.UTF_8)));
        assertTrue(out.toString(java.nio.charset.StandardCharsets.UTF_8).contains("\"location\" : \"/x/trading/trade_endur\""), out.toString());
        out.reset();
        assertEquals(2, LakesCli.run(new String[] {"table", "--dir", lakes.toString(), "--lake", "nope", "--kind", "trade"},
                new java.io.PrintStream(out, true, java.nio.charset.StandardCharsets.UTF_8)));
        assertTrue(out.toString(java.nio.charset.StandardCharsets.UTF_8).contains("no lake named nope"));
    }

    @Test
    void aLakeWithoutARootIsInItsOwnFolderAndANewLakeFileIsWrittenOnce() throws Exception {
        String before = System.clearProperty("lake.data.dir");
        try {
            Function<String, String> env = Map.of("LAKE_DATA_DIR", "/srv/drishti")::get;
            assertEquals("/srv/drishti/delta/risklake", Lakes.parse("lake: risklake\n", "risklake", env).root());
            assertEquals("./data/iceberg/risklake", Lakes.parse("lake: risklake\nformat: iceberg\n", "risklake", k -> null).root());
            assertEquals("${lake.data.dir:./data}/delta/demo", Lakes.defaultRoot("demo"));
            assertTrue(Lakes.validName("risk_lake-2"));
            assertFalse(Lakes.validName("Risk Lake"));
            assertFalse(Lakes.validName("../x"));
            Path lakes = tmp.resolve("lakes");
            LakeTable t = Lakes.parse("lake: x\nroot: /x\ntables:\n  trading.trade_endur:\n    kind: trade\n    promote: [TRADE_ID]\n", "x", k -> null)
                    .tables().get("trading.trade_endur");
            assertTrue(LakeFiles.create(lakes, "risklake", List.of(t), "a test"));
            assertFalse(LakeFiles.create(lakes, "risklake", List.of(), "a test"), "a file that exists is never touched");
            String text = Files.readString(lakes.resolve("risklake.yaml"));
            assertTrue(text.contains("${lake.data.dir:./data}/delta/risklake"), text);
            Lake l = Lakes.readFile(lakes.resolve("risklake.yaml"), env);
            assertEquals("/srv/drishti/delta/risklake", l.root());
            assertEquals("delta", l.format());
            assertEquals("trade", l.tables().get("trading.trade_endur").kind());
            assertEquals("/srv/drishti/delta/risklake/trading/trade_endur", l.location(l.tables().get("trading.trade_endur")));
            assertThrows(IllegalArgumentException.class, () -> LakeFiles.create(lakes, "Risk Lake", List.of(), "a test"));
        } finally {
            if (before != null) {
                System.setProperty("lake.data.dir", before);
            }
        }
    }

    @Test
    void aWindowsUriIsCutAtItsBackslashes() {
        Lake l = Lakes.parse("lake: w\nformat: delta\nroot: /r\ntables:\n  mx.trade_v7:\n    kind: trade\n    uri: 'D:\\a\\fo-archive\\2019\\mx_trades_v7\\'\n"
                + "  mx.trade_c:\n    kind: trade\n    uri: 'C:/data/area/trade_c'\n  mx.trade_d:\n    kind: trade\n    uri: 'D:\\data\\trade_d'\n", "w", ENV);
        String[] cut = ConnectorLake.split(l, l.require("mx", "trade", "trade_v7"));
        assertEquals("D:\\a\\fo-archive", cut[0]);                      // the original separators are kept
        assertEquals("2019", cut[1]);
        assertEquals("mx_trades_v7", cut[2]);
        assertEquals("C:/data", ConnectorLake.split(l, l.require("mx", "trade", "trade_c"))[0]);
        assertThrows(IllegalArgumentException.class, () -> ConnectorLake.split(l, l.require("mx", "trade", "trade_d")));   // a drive is not a root
    }

    @Test
    void aTableCarriesItsOwnLocationAndContract() {
        Lake l = Lakes.parse("""
                lake: bank
                format: delta
                root: s3://bank-lake/curated
                tables:
                  trading.trade_murex:
                    kind: trade
                    uri: s3://fo-data/mx/trades_v7
                    contract: trade@1
                  risk.scenario-pv:
                    path: /mnt/mart/risk/scenario_pv
                  trading.trade: {}
                """, "bank", ENV);
        LakeTable mx = l.require("trading", "trade", "trade_murex");
        assertEquals("s3://fo-data/mx/trades_v7", l.location(mx));
        assertEquals("trade@1", mx.contract());
        assertEquals("/mnt/mart/risk/scenario_pv", l.location(l.require("risk", "scenario-pv")));
        assertEquals("s3://bank-lake/curated/trading/trade", l.location(l.require("trading", "trade")));
        Map<String, String> out = ConnectorLake.expand("c", "delta", List.of("trade"), Map.of("lake", "bank", "lake-tables", "trading.trade_murex"),
                () -> Lakes.of(l), w -> { });
        assertEquals("s3://fo-data", out.get("root"));
        assertEquals("mx", out.get("domain"));
        assertEquals("trades_v7", out.get("table.trade"));
        assertEquals("s3://fo-data/mx/trades_v7", l.describe().get("tables") instanceof List<?> ts ? ((Map<?, ?>) ts.get(0)).get("location") : null);
    }

    @Test
    void aRelativeUriIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> Lakes.parse("lake: x\nformat: delta\nroot: /r\ntables:\n  a.b:\n    uri: rel/path\n", "x", ENV));
    }

    @Test
    void aUriCanBeAnchoredToTheLakeRoot() {
        Lake l = Lakes.parse("lake: x\nformat: delta\nroot: /data/x\ntables:\n  a.b:\n    uri: ${lake.root}/a/b\n", "x", ENV);
        LakeTable t = l.require("a", "b");
        assertEquals("/data/x/a/b", l.location(t));
        assertEquals("configured", t.describe().get("how"));
    }

    @Test
    void lakeFilesAndFoldersAreReadInTheOrderGivenAndATwiceDefinedNameIsRefused(@TempDir Path t) throws Exception {
        Path site = Files.createDirectories(t.resolve("site"));
        Path mod = Files.createDirectories(t.resolve("module/lakes"));
        Files.writeString(site.resolve("one.yaml"), "lake: one\nroot: /x\n");
        Files.writeString(mod.resolve("two.yaml"), "lake: two\nroot: /y\n");
        Path loose = t.resolve("three.yaml");
        Files.writeString(loose, "lake: three\nroot: /z\n");
        Lakes l = Lakes.read(List.of(site, mod, loose), ENV);
        assertEquals(List.of("one", "three", "two"), List.copyOf(l.all().keySet()));
        assertEquals(site, l.folder());
        assertEquals(List.of(site.resolve("one.yaml"), mod.resolve("two.yaml"), loose), Lakes.files(List.of(site, mod, loose)));
        assertEquals(1, Lakes.read(site, ENV).all().size());                          // the single folder as before
        // store parity: a list mixes Delta and Iceberg lake files and each keeps its own format
        Path ice = Files.writeString(t.resolve("ice.yaml"), "lake: ice\nformat: iceberg\nroot: /i\n");
        Lakes mixed = Lakes.read(List.of(site, ice), ENV);
        assertEquals("iceberg", mixed.get("ice").format());
        assertEquals("delta", mixed.get("one").format());
        Path dup = Files.createDirectories(t.resolve("other"));
        Files.writeString(dup.resolve("one.yaml"), "lake: one\nroot: /w\n");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> Lakes.read(List.of(site, dup), ENV));
        assertTrue(e.getMessage().contains(site.resolve("one.yaml").toString()) && e.getMessage().contains(dup.resolve("one.yaml").toString()),
                e.getMessage());
        assertThrows(IllegalArgumentException.class, () -> Lakes.read(List.of(site, t.resolve("missing.yaml")), ENV));
        assertEquals(List.of(Path.of("/a/b.yaml"), Path.of("/c")), Lakes.parseList(" /a/b.yaml, ,/c ", Path::of));
    }

    // a connector file is the host's: `lake demo` writes the lake's root through the host's own setting, and `lake check` must read it without refusing the host's names
    @Test
    void aConnectorNamingTheHostsSettingIsRead() throws Exception {
        Files.writeString(tmp.resolve("trade-endur.yaml"), "plugin: delta\nsettings:\n  root: ${DRISHTI_DELTA_ROOT:${lake.data.dir:${drishti.data.dir}}/delta/demo}\n"
                + "  lake: demo\n");
        var c = LakesCli.connectors(tmp);
        assertThat(c).containsKey("trade-endur");
        assertThat(c.get("trade-endur").getKey()).isEqualTo("delta");
        assertThat(c.get("trade-endur").getValue()).containsEntry("lake", "demo").containsKey("root");
    }

    @Test
    void aLakeFileStillRefusesTheHostsName() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> Lakes.parse("lake: x\nroot: '${drishti.data.dir}/x'\ntables: {}\n", "x", k -> null))
                .hasMessageContaining("is a host's setting");
    }
}
