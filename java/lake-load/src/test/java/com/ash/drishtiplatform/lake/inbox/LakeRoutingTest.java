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
import com.ash.drishtiplatform.lake.config.Lakes;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The lake a file goes to (DATA_LAKE_GUIDE.md section 4): {@code lake:} in the {@code .ready} file over the rule's and the inbox's default; a
 * lake with no file yet created ({@code config/lakes/<lake>.yaml}, its own folder {@code <data>/delta/<lake>}, the pack's entry), the tables
 * landing at {@code <data>/delta/<lake>/<domain>/<table>}; and the warning when no connector reads the lake. Synthetic rows in a temporary
 * folder only.
 */
class LakeRoutingTest {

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

    /** The fixture's packs, with the lakes the connectors read ({@code null}: not known). */
    static Routes.Packs reading(Fixture f, Set<String> read) {
        Routes.Packs p = f.packs();
        return new Routes.Packs() {
            @Override
            public Routes.PackInfo find(String name) {
                return p.find(name);
            }

            @Override
            public List<String> names() {
                return p.names();
            }

            @Override
            public Set<String> lakesRead() {
                return read;
            }
        };
    }

    /** The fixture's packs, whose kind {@code trade} is served by connectors reading these lakes (one entry each; null: lake not known). */
    static Routes.Packs serving(Fixture f, Set<String> read, List<String> served) {
        Routes.Packs p = reading(f, read);
        return new Routes.Packs() {
            @Override
            public Routes.PackInfo find(String name) {
                return p.find(name);
            }

            @Override
            public List<String> names() {
                return p.names();
            }

            @Override
            public Set<String> lakesRead() {
                return read;
            }

            @Override
            public List<String> lakesServing(String pack, String kind) {
                return served;
            }
        };
    }

    @Test
    void aKindWithOneConnectorOnAKnownLakeLoadsThereWhenNoLakeIsNamed() throws Exception {
        Fixture f = new Fixture(tmp);
        Files.writeString(f.rules, "dataload:\n  rules:\n    - match: \"trades-*\"\n      pack: demo-pack\n      kind: trade\n    - match: \"named-*\"\n      pack: demo-pack\n      kind: trade\n      lake: rulelake\n");
        Routes one = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), f.rules, "demo", serving(f, Set.of("genomics"), List.of("genomics")));
        Routes.Route r = one.route("trades-a.2026-11-02.jsonl", null);
        assertThat(r.lake()).isEqualTo("genomics");
        assertThat(r.lakeBy()).isEqualTo("connector");
        assertThat(one.route("anything.jsonl", ReadyNote.of("demo-pack", "trade", null, null, null)).lake()).isEqualTo("genomics");
        // a lake named (.ready or rule): unchanged
        Path marker = tmp.resolve("m.ready");
        Files.writeString(marker, "lake: risklake\n");
        assertThat(one.route("trades-a.2026-11-02.jsonl", ReadyNote.read(marker)).lake()).isEqualTo("risklake");
        assertThat(one.route("named-a.2026-11-02.jsonl", null)).satisfies(x -> {
            assertThat(x.lake()).isEqualTo("rulelake");
            assertThat(x.lakeBy()).isEqualTo("named");
        });
        // two connectors, none, or a lake not known: the inbox default
        for (List<String> served : java.util.Arrays.<List<String>>asList(List.of("genomics", "other"), List.of(), java.util.Collections.singletonList((String) null), null)) {
            Routes many = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), f.rules, "demo", serving(f, Set.of("genomics"), served));
            assertThat(many.route("trades-a.2026-11-02.jsonl", null).lake()).as(String.valueOf(served)).isEqualTo("demo");
            assertThat(many.route("trades-a.2026-11-02.jsonl", null).lakeBy()).isEqualTo("default");
        }
    }

    @Test
    void theLoadSaysWhereItWentAndTheWarningNamesTheLakesTheConnectorsRead() throws Exception {
        // one connector: loaded into its lake, said so, no warning
        Fixture f = new Fixture(Files.createDirectories(tmp.resolve("one")));
        f.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1"), "");
        Cycle.Report r = new Cycle(f.settings, "node-a", f.clock, Fixture.ZONE, serving(f, Set.of("genomics"), List.of("genomics")), f.fakeLoader(),
                f.signal(), () -> null, null).run("test");
        assertThat(r.files()).as(r.toString()).singleElement().satisfies(o -> assertThat(o.outcome()).isEqualTo("loaded"));
        assertThat(r.notices()).containsExactly(Cycle.chosenText("genomics", "trade"));
        JsonNode rep = report(f, "trades-a.2026-11-02.jsonl.loaded.json");
        assertThat(rep.path("route").path("lake").asText()).isEqualTo("genomics");
        assertThat(rep.path("note").asText()).isEqualTo(Cycle.chosenText("genomics", "trade"));
        assertThat(rep.has("warning")).isFalse();

        // two connectors: the default lake, the warning names both
        Fixture g = new Fixture(Files.createDirectories(tmp.resolve("two")));
        g.settings = g.settings.at(g.root.toString(), "demo", g.rules.toString());
        g.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1"), "");
        Cycle.Report two = new Cycle(g.settings, "node-a", g.clock, Fixture.ZONE, serving(g, Set.of("a", "b"), List.of("a", "b")), g.fakeLoader(),
                g.signal(), () -> null, null).run("test");
        String warning = Cycle.unreadText("demo", "demo-pack", "trade", List.of("a", "b"));
        assertThat(two.notices()).containsExactly(warning);
        assertThat(warning).contains("the connectors of trade read a, b").contains("lake: a");
        assertThat(report(g, "trades-a.2026-11-02.jsonl.loaded.json").path("route").path("lake").asText()).isEqualTo("demo");

        // none: the default lake and today's warning
        Fixture h = new Fixture(Files.createDirectories(tmp.resolve("none")));
        h.settings = h.settings.at(h.root.toString(), "demo", h.rules.toString());
        h.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1"), "");
        Cycle.Report none = new Cycle(h.settings, "node-a", h.clock, Fixture.ZONE, serving(h, Set.of("x"), List.of()), h.fakeLoader(), h.signal(),
                () -> null, null).run("test");
        assertThat(none.notices()).containsExactly(Cycle.unreadText("demo", "demo-pack"));
    }

    @Test
    void theReadyFileNamesTheLakeOverTheRuleAndTheDefault() throws Exception {
        Fixture f = new Fixture(tmp);
        Path marker = tmp.resolve("m.ready");
        Files.writeString(marker, "lake: risklake\nbusiness-date: 2026-11-02\n");
        ReadyNote note = ReadyNote.read(marker);
        assertThat(note.lake()).isEqualTo("risklake");
        assertThat(ReadyNote.KEYS).contains("lake");
        Files.writeString(marker, "lake: Risk Lake\n");
        assertThatThrownBy(() -> ReadyNote.read(marker)).hasMessageContaining("lake Risk Lake").hasMessageContaining("[a-z0-9][a-z0-9_-]*");
        Files.writeString(f.rules, "dataload:\n  rules:\n    - match: \"trades-*\"\n      pack: demo-pack\n      kind: trade\n      lake: rulelake\n");
        Routes routes = Routes.read(com.ash.drishtiplatform.lake.LakeRuntime.fromProcess(), f.rules, "demo", f.packs());
        assertThat(routes.route("trades-a.2026-11-02.jsonl", note).lake()).isEqualTo("risklake");
        assertThat(routes.route("trades-a.2026-11-02.jsonl", null).lake()).isEqualTo("rulelake");
        assertThat(routes.route("anything.jsonl", ReadyNote.of("demo-pack", "trade", null, null, null)).lake()).isEqualTo("demo");
        assertThat(routes.preview("trades-a.2026-11-02.jsonl", note)).containsEntry("lake", "risklake");
    }

    @Test
    void aNewLakeIsCreatedAndItsTablesLandInItsOwnFolder() throws Exception {
        Fixture f = new Fixture(tmp);
        f.settings = f.settings.at(f.root.toString(), "demo", f.rules.toString());
        f.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1", "A2"), "lake: risklake\n");
        DataInbox inbox = new DataInbox(f.settings, "node-a", f.clock, Fixture.ZONE, reading(f, Set.of("demo")), new LoaderProcess(f.settings),
                f.signal(), null);
        Cycle.Report r = inbox.cycle("test");
        assertThat(r.files()).as(r.toString()).singleElement().satisfies(o -> assertThat(o.outcome()).isEqualTo("loaded"));
        Path file = lakes.resolve("risklake.yaml");
        assertThat(file).isRegularFile();
        assertThat(Files.readString(file)).contains("lake: risklake", "format: delta", "${lake.data.dir:./data}/delta/risklake");
        Lake lake = Lakes.readFile(file, k -> k.equals("lake.data.dir") ? data.toString() : null);
        assertThat(lake.root()).isEqualTo(data + "/delta/risklake");
        assertThat(lake.tables()).containsOnlyKeys("demo.trade");
        assertThat(lake.tables().get("demo.trade").promote()).contains("TRADE_ID", "DESK");
        assertThat(data.resolve("delta/risklake/demo/trade/_delta_log")).isDirectory();
        try (Stream<Path> s = Files.list(data.resolve("delta"))) {
            assertThat(s.map(p -> p.getFileName().toString()).toList()).containsExactly("risklake");
        }
        String warning = Cycle.unreadText("risklake", "demo-pack");
        assertThat(warning).isEqualTo("loaded into risklake, but no connector reads it: point demo-pack's connectors at it (lake: risklake) and restart");
        assertThat(r.notices()).containsExactly(warning);
        JsonNode report = report(f, "trades-a.2026-11-02.jsonl.loaded.json");
        assertThat(report.path("warning").asText()).isEqualTo(warning);
        assertThat(report.path("route").path("lake").asText()).isEqualTo("risklake");

        // a second file for the same lake: the file is kept as it is, the rows appended where the first went
        f.drop("trades-b.2026-11-03.jsonl", Fixture.rows("2026-11-03", "B1"), "lake: risklake\n");
        String text = Files.readString(file);
        Cycle.Report again = inbox.cycle("test");
        assertThat(again.files()).as(again.toString()).singleElement().satisfies(o -> assertThat(o.outcome()).isEqualTo("loaded"));
        assertThat(Files.readString(file)).isEqualTo(text);
    }

    /** Undo finds the lake a load wrote into from the ledger (DATA_LAKE_GUIDE.md section 5.5): never only the inbox's default lake. */
    @Test
    void undoFindsTheLoadsLakeFromTheLedger() throws Exception {
        Fixture f = new Fixture(tmp);
        f.settings = f.settings.at(f.root.toString(), "booklake", f.rules.toString());
        f.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1", "A2"), "lake: booklake\n");
        f.drop("trades-b.2026-11-02.jsonl", Fixture.rows("2026-11-02", "B1"), "lake: risklake\n");
        DataInbox inbox = new DataInbox(f.settings, "node-a", f.clock, Fixture.ZONE, reading(f, Set.of("booklake", "risklake")),
                new LoaderProcess(f.settings), f.signal(), null);
        Cycle.Report r = inbox.cycle("test");
        assertThat(r.files()).as(r.toString()).hasSize(2).allSatisfy(o -> assertThat(o.outcome()).isEqualTo("loaded"));
        String inBook = loadId(f, "trades-a.2026-11-02.jsonl.loaded.json");
        String inRisk = loadId(f, "trades-b.2026-11-02.jsonl.loaded.json");
        assertThat(Ledger.loadedLine(f.root.resolve("ledger"), inRisk).path("loads").has(inRisk)).isTrue();

        java.util.Map<String, Object> dry = inbox.undo(inRisk, null, true);
        assertThat(dry).containsEntry("lake", "risklake").containsEntry("lakeFrom", "ledger");
        assertThat(lines(dry)).as("found in risklake, not in the inbox default booklake").containsExactly("demo/trade removed 1");
        assertThat((List<?>) inbox.undo(inRisk, "booklake", true).get("lines")).as("the lake given wins: none of its rows in booklake").isEmpty();

        int before = f.signals.size();
        java.util.Map<String, Object> done = inbox.undo(inRisk, null, false);
        assertThat((List<?>) done.get("lines")).hasSize(1);
        // the same data-load signal a load sends, so pivots and pages read the table again at once (the rehearsal: ~30 s of the undone figure)
        assertThat(f.signals.subList(before, f.signals.size())).singleElement().satisfies(s -> {
            assertThat(s.pack()).isEqualTo("demo-pack");
            assertThat(s.kind()).isEqualTo("trade");
            assertThat(s.date()).isEqualTo(java.time.LocalDate.of(2026, 11, 2));
            assertThat(s.batch()).isEqualTo("undo:" + inRisk + "#demo/trade@2026-11-02");
        });
        assertThat((List<?>) done.get("signals")).singleElement().asString().endsWith("demo-pack/trade signalled");
        assertThat((List<?>) inbox.undo(inRisk, null, true).get("lines")).as("undone: nothing left").isEmpty();
        assertThat(inbox.undo(inBook, null, true)).containsEntry("lake", "booklake");
        assertThat(lines(inbox.undo(inBook, null, true))).as("the booklake load untouched").containsExactly("demo/trade removed 2");
        assertThat(inbox.undo("20990101T000000.000-1.1", null, true)).containsEntry("lake", "booklake").containsEntry("lakeFrom", "inbox");
    }

    @SuppressWarnings("unchecked")
    private static List<String> lines(java.util.Map<String, Object> undo) {
        return ((List<java.util.Map<String, Object>>) undo.get("lines")).stream().map(m -> m.get("table") + " removed " + m.get("removed")).toList();
    }

    private static String loadId(Fixture f, String report) throws IOException {
        return report(f, report).path("load").path("loads").fieldNames().next();
    }

    @Test
    void noWarningWhenAConnectorReadsTheLakeOrWhenTheServerCannotSay() throws Exception {
        for (Set<String> read : java.util.Arrays.asList(Set.of("demo", "risklake"), null)) {
            Path base = Files.createDirectories(tmp.resolve("case-" + (read == null ? "unknown" : "read")));
            Fixture f = new Fixture(base);
            f.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1"), "lake: risklake\n");
            Cycle.Report r = new Cycle(f.settings, "node-a", f.clock, Fixture.ZONE, reading(f, read), f.fakeLoader(), f.signal(), () -> null, null)
                    .run("test");
            assertThat(r.files()).as(r.toString()).singleElement().satisfies(o -> assertThat(o.outcome()).isEqualTo("loaded"));
            assertThat(r.notices()).isEmpty();
            assertThat(report(f, "trades-a.2026-11-02.jsonl.loaded.json").has("warning")).isFalse();
        }
    }

    @Test
    void theWarningWithTheStandInLoader() throws Exception {
        Fixture f = new Fixture(tmp);
        f.drop("trades-a.2026-11-02.jsonl", Fixture.rows("2026-11-02", "A1"), "lake: risklake\n");
        f.drop("trades-b.2026-11-02.jsonl", Fixture.rows("2026-11-02", "B1"), "lake: risklake\n");
        Cycle.Report r = new Cycle(f.settings, "node-a", f.clock, Fixture.ZONE, reading(f, Set.of("demo")), f.fakeLoader(), f.signal(), () -> null, null)
                .run("test");
        assertThat(r.files()).hasSize(2);
        assertThat(r.notices()).as("said once a cycle").containsExactly(Cycle.unreadText("risklake", "demo-pack"));
    }

    private static JsonNode report(Fixture f, String name) throws IOException {
        try (Stream<Path> s = Files.walk(f.root.resolve("outbox"))) {
            Path p = s.filter(x -> x.getFileName().toString().equals(name)).findFirst().orElseThrow();
            return new ObjectMapper().readTree(p.toFile());
        }
    }
}
