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
package com.ash.drishtiplatform.lake.inbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.config.Lake;
import com.ash.drishtiplatform.lake.config.LakeTable;
import com.ash.drishtiplatform.lake.config.Lakes;
import com.ash.drishtiplatform.lake.config.PackEntry;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Pushing into a lake that does not exist yet (DATA_LAKE_GUIDE.md sections 3.4, 4.4 and 5.6): a table created by its first load takes its
 * kind's key from the pack (its ingest key, else its data contract's) as the lake entry's {@code id:}; a {@code .ready} file's
 * {@code key:} wins; a tar's folder may be a table name ({@code trade_endur}, {@code trade_calypso}: one kind, several tables) or a kind
 * name written either way ({@code var_limit}, {@code var-limit}).
 */
class NewLakeKeysTest {

    @TempDir Path tmp;
    Path lakes;
    Path data;

    @BeforeEach
    void folders() {
        lakes = tmp.resolve("config/lakes");
        data = tmp.resolve("data");
        System.setProperty(Lakes.PROPERTY, lakes.toString());
        System.setProperty("lake.data.dir", data.toString());   // the process's settings: the runtime reads them
    }

    @AfterEach
    void reset() {
        System.clearProperty(Lakes.PROPERTY);
        System.clearProperty("lake.data.dir");
    }

    /** A pack in the lake form, as the shipped trading pack: one kind with a table per source system, no id: in its entries, no ingest key. */
    static Path bookPack(Path base) throws IOException {
        Path pack = Files.createDirectories(base.resolve("packs/book"));
        Files.writeString(pack.resolve("pack.yaml"), """
                pack: book
                kinds: [trade, var-limit]
                connectors:
                  trade-endur:
                    plugin: delta
                    kinds: [trade]
                    settings: {lake: demo, lake-tables: book.trade_endur}
                  trade-calypso:
                    plugin: delta
                    kinds: [trade]
                    settings: {lake: demo, lake-tables: book.trade_calypso}
                  risk:
                    plugin: delta
                    kinds: [var-limit]
                    settings: {lake: demo, lake-tables: book.var-limit}
                lake:
                  tables:
                    book.trade_endur: {kind: trade, promote: [TRADE_ID, DESK]}
                    book.trade_calypso: {kind: trade, promote: [TRADE_ID, DESK]}
                    book.var-limit: {promote: [NODE_ID]}
                """);
        Files.createDirectories(pack.resolve("contracts"));
        Files.writeString(pack.resolve("contracts/trade.contract.yaml"), "kind: trade\nkey:\n- TRADE_ID\n");
        Files.writeString(pack.resolve("contracts/var-limit.contract.yaml"), "kind: var-limit\nkey:\n- NODE_ID\n");
        return pack;
    }

    static Routes.Packs packs(Path pack) {
        return new Routes.Packs() {
            @Override
            public Routes.PackInfo find(String name) {
                return name.equals("book") ? new Routes.PackInfo(pack, List.of("trade", "var-limit")) : null;
            }

            @Override
            public List<String> names() {
                return List.of("book");
            }
        };
    }

    static String nodes(String... ids) {
        StringBuilder b = new StringBuilder();
        for (String id : ids) {
            b.append("{\"NODE_ID\":\"").append(id).append("\",\"PARENT_ID\":null}\n");
        }
        return b.toString();
    }

    @Test
    void theKindsKeyComesFromTheContractWhenThePackEntryNamesNone() throws IOException {
        Path pack = bookPack(tmp);
        assertThat(PackEntry.contractKey(pack, "trade")).isEqualTo("TRADE_ID");
        assertThat(PackEntry.contractKey(pack, "nothing")).isNull();
        Files.writeString(pack.resolve("contracts/two.contract.yaml"), "key: [A, B]\n");
        assertThat(PackEntry.contractKey(pack, "two")).as("a key of two fields is no row id").isNull();
        LakeTable t = PackEntry.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), pack, "trade", "trade-calypso").toTable("trade");
        assertThat(t.name()).isEqualTo("book.trade_calypso");
        assertThat(t.id()).isEqualTo("TRADE_ID");
        assertThat(PackEntry.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), pack, "var-limit", null).toTable("var-limit").id()).isEqualTo("NODE_ID");
        assertThat(PackEntry.tables(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), pack)).extracting(PackEntry.PackTable::table)
                .containsExactly("trade_endur", "trade_calypso", "var-limit");
    }

    @Test
    void aPackWhoseConnectorsSayPluginLakeNamesTheSameTables() throws Exception {
        Path pack = bookPack(tmp);
        var runtime = com.ash.drishtiplatform.lake.LakeRuntime.fromProcess();
        List<PackEntry.PackTable> before = PackEntry.tables(runtime, pack);
        Path file = pack.resolve("pack.yaml");
        String text = Files.readString(file);
        assertThat(text).contains("plugin: delta");
        Files.writeString(file, text.replace("plugin: delta", "plugin: lake"));
        assertThat(before).isNotEmpty();
        assertThat(PackEntry.tables(runtime, pack)).isEqualTo(before);
        Routes.Route r = Routes.read(runtime, tmp.resolve("none.yaml"), "demo", packs(pack)).route("trade_endur.2026-11-06.jsonl.gz", null);
        assertThat(r.kind()).isEqualTo("trade");
        assertThat(r.connector()).isEqualTo("trade-endur");
    }

    @Test
    void aTableNameResolvesToItsKindAndConnectorAndUnderscoresMatchHyphens() throws Exception {
        Path pack = bookPack(tmp);
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(pack));
        Routes.Route r = routes.route("trade_endur.2026-11-06.jsonl.gz", null);
        assertThat(r.kind()).isEqualTo("trade");
        assertThat(r.connector()).isEqualTo("trade-endur");
        assertThat(routes.route("var_limit.2026-11-06.jsonl", null).kind()).isEqualTo("var-limit");
        List<Routes.Route> tar = routes.routeTar("eod.tar", List.of("trade_endur", "trade_calypso", "var_limit", "var-limit"), ReadyNote.EMPTY);
        assertThat(tar).extracting(Routes.Route::kind).containsExactly("trade", "trade", "var-limit", "var-limit");
        assertThat(tar).extracting(Routes.Route::connector).containsExactly("trade-endur", "trade-calypso", null, null);
        assertThat(tar).extracting(Routes.Route::dataset).containsExactly("trade_endur", "trade_calypso", "var_limit", "var-limit");
        assertThatThrownBy(() -> routes.routeTar("eod.tar", List.of("trade_murex"), ReadyNote.EMPTY))
                .hasMessageContaining("trade_murex: no pack, kind or table").hasMessageContaining("book/trade_endur");
    }

    /** WSS, SwapOne and ICI (source modules) write one shared table: a tar folder or a file named after the connector routes to it. */
    @Test
    void aTarFolderNamedAfterAConnectorOfASharedTableRoutesToThatConnector() throws Exception {
        Path pack = bookPack(tmp);
        String y = Files.readString(pack.resolve("pack.yaml")).replace("  risk:\n", """
                  trade-wss:
                    plugin: delta
                    kinds: [trade]
                    settings: {lake: demo, lake-tables: book.trades_shared, set: {SOURCE_SYSTEM: WSS}}
                  trade-swapone:
                    plugin: delta
                    kinds: [trade]
                    settings: {lake: demo, lake-tables: book.trades_shared, set: {SOURCE_SYSTEM: SWAPONE}}
                  trade-ici:
                    plugin: delta
                    kinds: [trade]
                    settings: {lake: demo, lake-tables: book.trades_shared, set: {SOURCE_SYSTEM: ICI}}
                  risk:
                """).replace("    book.var-limit:", "    book.trades_shared: {kind: trade, partition-by: [SOURCE_SYSTEM], promote: [SOURCE_SYSTEM]}\n    book.var-limit:");
        Files.writeString(pack.resolve("pack.yaml"), y);
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(pack));
        List<Routes.Route> tar = routes.routeTar("eod.tar", List.of("trade_endur", "trade_wss", "trade_swapone", "trade_ici"), ReadyNote.EMPTY);
        assertThat(tar).extracting(Routes.Route::connector).containsExactly("trade-endur", "trade-wss", "trade-swapone", "trade-ici");
        assertThat(tar).extracting(Routes.Route::kind).containsOnly("trade");
        assertThat(routes.route("trade_ici.2026-11-06.jsonl.gz", null).connector()).isEqualTo("trade-ici");
        assertThatThrownBy(() -> routes.routeTar("eod.tar", List.of("trades_shared"), ReadyNote.EMPTY))
                .as("the shared table itself names no one connector").hasMessageContaining("more than one table of that name");
    }

    @Test
    void theReadyFilesKeyWinsInTheNewLakesEntry() throws Exception {
        Path pack = bookPack(tmp);
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(pack));
        Path marker = Files.writeString(tmp.resolve("t.ready"), "lake: keylake\nkey: OTHER_ID\n");
        Routes.Route r = routes.route("trade_endur.2026-11-06.jsonl", ReadyNote.read(marker));
        LoaderProcess.lakeEntry(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), r);
        Lake lake = Lakes.readFile(lakes.resolve("keylake.yaml"), k -> null);
        assertThat(lake.tables().get("book.trade_endur").id()).isEqualTo("OTHER_ID");
    }

    /** A lake of a listed file (lake.lakes.files) is the truth: the inbox adds no folder file for it, and a read still finds it once. */
    @Test
    void aLakeOfAListedFileIsNeverShadowedByANewFolderFile() throws Exception {
        Path pack = bookPack(tmp);
        Path listed = Files.createDirectories(tmp.resolve("module")).resolve("modlake.yaml");
        Files.writeString(listed, "lake: modlake\nformat: delta\ntables: {}\n");
        System.setProperty(Lakes.FILES_PROPERTY, listed.toString());
        try {
            Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(pack));
            Path marker = Files.writeString(tmp.resolve("m.ready"), "lake: modlake\n");
            Routes.Route r = routes.route("trade_endur.2026-11-06.jsonl", ReadyNote.read(marker));
            LoaderProcess.lakeEntry(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), r);
            assertThat(lakes.resolve("modlake.yaml")).as("no second file").doesNotExist();
            assertThat(Files.readString(listed)).as("the listed file is read-only here").doesNotContain("trade_endur");
            assertThat(Lakes.current(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess()).get("modlake").name()).isEqualTo("modlake");
        } finally {
            System.clearProperty(Lakes.FILES_PROPERTY);
        }
    }

    /** add-entry on a lake of a listed file is refused, naming the file; one of the lake folder is edited as before. */
    @Test
    void addEntryRefusesAListedLakeAndEditsAFolderLake() throws Exception {
        Path pack = bookPack(tmp);
        Path listed = Files.createDirectories(tmp.resolve("module")).resolve("modlake.yaml");
        Files.writeString(listed, "lake: modlake\nformat: delta\ntables: {}\n");
        Files.createDirectories(lakes);
        Files.writeString(lakes.resolve("sitelake.yaml"), "lake: sitelake\nformat: delta\ntables: {}\n");
        System.setProperty(Lakes.FILES_PROPERTY, listed.toString());
        try {
            java.io.ByteArrayOutputStream b = new java.io.ByteArrayOutputStream();
            int code = com.ash.drishtiplatform.lake.config.LakesCli.run(new String[] {"add-entry", "--lake", "modlake", "--pack", pack.toString(), "--kind", "trade",
                    "--connector", "trade-endur"}, new java.io.PrintStream(b));
            assertThat(code).isEqualTo(2);
            assertThat(b.toString()).contains("modlake").contains(listed.toString()).contains("read-only");
            assertThat(lakes.resolve("modlake.yaml")).doesNotExist();
            assertThat(Files.readString(listed)).doesNotContain("trade_endur");
            b.reset();
            code = com.ash.drishtiplatform.lake.config.LakesCli.run(new String[] {"add-entry", "--lake", "sitelake", "--pack", pack.toString(), "--kind", "trade",
                    "--connector", "trade-endur"}, new java.io.PrintStream(b));
            assertThat(code).as(b.toString()).isEqualTo(0);
            assertThat(Files.readString(lakes.resolve("sitelake.yaml"))).contains("trade_endur");
        } finally {
            System.clearProperty(Lakes.FILES_PROPERTY);
        }
    }

    /** One file with no key: into a lake that does not exist, every row lands; the lake file's new entry carries the kind's key. */
    @Test
    void aFileIntoANewLakeWithoutKeyLoadsEveryRow() throws Exception {
        Fixture f = new Fixture(tmp);
        Path pack = bookPack(tmp);
        f.settings = f.settings.at(f.root.toString(), "demo", tmp.resolve("none.yaml").toString());
        f.drop("trade_endur.2026-11-06.jsonl", Fixture.rows("2026-11-06", "E1", "E2", "E3"), "lake: pushlake\nmode: replace\n");
        DataInbox inbox = new DataInbox(f.settings, "node-a", f.clock, Fixture.ZONE, packs(pack), new LoaderProcess(f.settings), f.signal(), null);
        Cycle.Report r = inbox.cycle("test");
        assertThat(r.files()).as(r.toString()).singleElement().satisfies(o -> {
            assertThat(o.outcome()).as(o.reason()).isEqualTo("loaded");
            assertThat(o.rows()).isEqualTo(3);
        });
        Lake lake = Lakes.readFile(lakes.resolve("pushlake.yaml"), k -> k.equals("lake.data.dir") ? data.toString() : null);
        assertThat(lake.tables()).containsOnlyKeys("book.trade_endur");
        assertThat(lake.tables().get("book.trade_endur").id()).isEqualTo("TRADE_ID");
        assertThat(data.resolve("delta/pushlake/book/trade_endur/_delta_log")).isDirectory();
    }

    /**
     * A tar into a new lake with table-named folders of one kind (trade_endur, trade_calypso) and a kind folder written with an underscore
     * (var_limit), over two dates: every table created with its key, every row lands; the same archive changed and sent again replaces
     * its dates (the rows are the new file's, never doubled).
     */
    @Test
    void aTarOfSeveralTablesOfOneKindLoadsIntoANewLakeAndAgainReplaces() throws Exception {
        Fixture f = new Fixture(tmp);
        Path pack = bookPack(tmp);
        f.settings = f.settings.at(f.root.toString(), "demo", tmp.resolve("none.yaml").toString());
        DataInbox inbox = new DataInbox(f.settings, "node-a", f.clock, Fixture.ZONE, packs(pack), new LoaderProcess(f.settings), f.signal(), null);
        Map<String, String> members = new LinkedHashMap<>();
        members.put("trade_endur/2026-11-05/a.jsonl", Fixture.rows("2026-11-05", "E1", "E2"));
        members.put("trade_endur/2026-11-06/a.jsonl", Fixture.rows("2026-11-06", "E1", "E2", "E3"));
        members.put("trade_calypso/2026-11-05/a.jsonl", Fixture.rows("2026-11-05", "C1"));
        members.put("trade_calypso/2026-11-06/a.jsonl", Fixture.rows("2026-11-06", "C1", "C2"));
        members.put("var_limit/2026-11-05/n.jsonl", nodes("N1", "N2"));
        members.put("var_limit/2026-11-06/n.jsonl", nodes("N1", "N2", "N3"));
        Files.write(f.inbox().resolve("eod.tar"), DataInboxLoaderTest.tar(members));
        Files.writeString(f.inbox().resolve("eod.tar.ready"), "lake: pushlake\nmode: replace\nrows: 13\n");
        f.age(f.inbox().resolve("eod.tar"), f.inbox().resolve("eod.tar.ready"));
        Cycle.Report r = inbox.cycle("test");
        assertThat(r.files()).as(r.toString()).singleElement().satisfies(o -> {
            assertThat(o.outcome()).as(o.reason()).isEqualTo("loaded");
            assertThat(o.rows()).isEqualTo(13);
        });
        Lake lake = Lakes.readFile(lakes.resolve("pushlake.yaml"), k -> k.equals("lake.data.dir") ? data.toString() : null);
        assertThat(lake.tables()).containsOnlyKeys("book.trade_endur", "book.trade_calypso", "book.var-limit");
        assertThat(lake.tables().values()).extracting(LakeTable::id).containsOnly("TRADE_ID", "NODE_ID");
        for (String t : List.of("book/trade_endur", "book/trade_calypso", "book/var-limit")) {
            assertThat(data.resolve("delta/pushlake/" + t + "/business_date=2026-11-05")).as(t).isDirectory();
            assertThat(data.resolve("delta/pushlake/" + t + "/business_date=2026-11-06")).as(t).isDirectory();
        }

        // the archive again, one more trade on 2026-11-06: replaced, so the dates hold the new archive's rows
        members.put("trade_endur/2026-11-06/a.jsonl", Fixture.rows("2026-11-06", "E1", "E2", "E3", "E4"));
        Files.write(f.inbox().resolve("eod.tar"), DataInboxLoaderTest.tar(members));
        Files.writeString(f.inbox().resolve("eod.tar.ready"), "lake: pushlake\nmode: replace\nrows: 14\n");
        f.age(f.inbox().resolve("eod.tar"), f.inbox().resolve("eod.tar.ready"));
        Cycle.Report again = inbox.cycle("test");
        assertThat(again.files()).as(again.toString()).singleElement().satisfies(o -> {
            assertThat(o.outcome()).as(o.reason()).isEqualTo("loaded");
            assertThat(o.rows()).isEqualTo(14);
        });
        JsonNode rep = report(f, "eod.tar.loaded.json", 2);
        long endur = 0;
        for (JsonNode t : rep.path("tables")) {
            if (t.toString().contains("trade_endur")) {
                endur = t.path("load").path("commit").path("dates").path("2026-11-06").path("rows").asLong(-1);
            }
        }
        assertThat(endur).as(rep.toString()).isEqualTo(4);
    }

    /** The {@code n}-th report of that name in the outbox (oldest first). */
    private static JsonNode report(Fixture f, String name, int n) throws IOException {
        try (Stream<Path> s = Files.walk(f.root.resolve("outbox"))) {
            List<Path> all = s.filter(x -> x.getFileName().toString().equals(name)).sorted(java.util.Comparator.comparing(x -> {
                try {
                    return Files.getLastModifiedTime(x);
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            })).toList();
            return Fixture.JSON.readTree(all.get(n - 1).toFile());
        }
    }

    @Test
    void aFileOfTheRemovedRiskHierarchyKindIsRefusedSayingWhatReplacesIt() throws Exception {
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(bookPack(tmp)));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> routes.route("risk_hierarchy.2026-11-06.jsonl", null))
                .isInstanceOf(Routes.Unrouted.class).hasMessageContaining("the risk-hierarchy kind is removed")
                .hasMessageContaining("promoted columns").hasMessageContaining("hierarchies:");
    }

    @Test
    void aFileOfTheRemovedPortfolioKindIsRefusedSayingWhatReplacesIt() throws Exception {
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), tmp.resolve("none.yaml"), "demo", packs(bookPack(tmp)));
        for (String file : List.of("portfolio.2026-09-30.jsonl.gz", "PORTFOLIO.2026-09-30.jsonl")) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> routes.route(file, null))
                    .isInstanceOf(Routes.Unrouted.class).hasMessageContaining("the portfolio kind is removed")
                    .hasMessageContaining("basket store").hasMessageContaining("var:system-baskets").hasMessageContaining("var baskets import");
        }
    }
}
