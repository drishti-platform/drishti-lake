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

import com.ash.drishtiplatform.lake.common.FileDates;
import com.ash.drishtiplatform.lake.load.LakeLoad;
import com.ash.drishtiplatform.lake.load.LakeUndo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One run of the inbox (DATA_LAKE_GUIDE.md section 3.1): the owner only, not while busy protection says the server is short, under the folder
 * lock; the stopped runs finished ({@link Recovery}); the whole batch of ready, stable files found ({@link Inbox}) and claimed at once into
 * {@code inprocess/<run>/} ({@link Claims}; files that become ready meanwhile wait for the next cycle), duplicates skipped by SHA-256 ({@link Ledger}), routed ({@link Routes}) and loaded, the files of one table in one
 * loader run ({@link LoadRunner}), one table after another; recorded, moved with their reports ({@link Outbox}) and, last, the server
 * told ({@link Signal}). Every step is written to the ledger before it is acted on.
 */
public final class Cycle {

    private static final Logger LOG = LoggerFactory.getLogger(Cycle.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final DateTimeFormatter RUN = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(java.time.ZoneOffset.UTC);

    /** What became of one file. */
    public record FileOutcome(String file, String outcome, String reason, String pack, String kind, Map<String, Long> versions, long rows, long rejected,
            String dateNote) {

        /** An outcome without a note on dates taken from the file's name. */
        public FileOutcome(String file, String outcome, String reason, String pack, String kind, Map<String, Long> versions, long rows, long rejected) {
            this(file, outcome, reason, pack, kind, versions, rows, rejected, null);
        }
    }

    /**
     * One cycle: its run id, what started it, when, its state ({@code done}, {@code skipped}, {@code failed}), why it was skipped or failed,
     * each file's outcome, the notices (a table locked three cycles in a row) and how many signals were sent.
     */
    public record Report(String run, String trigger, Instant started, Instant finished, String state, String why, List<FileOutcome> files,
            List<String> notices, int signals) {}

    /** A test's way to stop the "server" after a step ({@code claimed}, {@code loaded}, {@code recorded}, {@code moved}). */
    @FunctionalInterface
    public interface Faults {
        void at(String step);

        Faults NONE = s -> { };
    }

    /** One file claimed for this run. */
    private record Claimed(String name, Path file, Path marker, String sha, long size, ReadyNote note, Routes.Route route, List<Routes.Route> tables) {

        Claimed(String name, Path file, Path marker, String sha, long size, ReadyNote note, Routes.Route route) {
            this(name, file, marker, sha, size, note, route, null);
        }

        /** This file under another route (one table folder of a tar). */
        Claimed as(Routes.Route r) {
            return new Claimed(name, file, marker, sha, size, note, r, null);
        }
    }

    private final DataLoadSettings settings;
    private final Path root;
    private final String node;
    private final Clock clock;
    private final ZoneId zone;
    private final Routes.Packs packs;
    private final LoadRunner runner;
    private final Signal signal;
    private final Supplier<String> busy;
    private final Faults faults;
    private int loads;

    /**
     * @param busy why the server is too busy for a load now (busy protection, the disk's floor), or null
     */
    public Cycle(DataLoadSettings settings, String node, Clock clock, ZoneId zone, Routes.Packs packs, LoadRunner runner, Signal signal,
            Supplier<String> busy, Faults faults) {
        this.settings = settings;
        this.root = Path.of(settings.dir());
        this.node = node;
        this.clock = clock;
        this.zone = zone;
        this.packs = packs;
        this.runner = runner;
        this.signal = signal;
        this.busy = busy == null ? () -> null : busy;
        this.faults = faults == null ? Faults.NONE : faults;
    }

    /**
     * A new run id: its start time (UTC) and node, {@code 20261103T120000Z-drishti-main} (visible, sortable); {@code -2}, {@code -3} when a
     * run of the same second has a folder already.
     */
    String newRun() {
        String id = RUN.format(clock.instant()) + "-" + node.replaceAll("[^A-Za-z0-9._-]", "-");
        String day = java.time.LocalDate.now(clock.withZone(zone)).toString();
        String out = id;
        for (int n = 2; Files.exists(root.resolve("inprocess").resolve(out)) || Files.exists(root.resolve("outbox").resolve(day).resolve(out))
                || Files.exists(root.resolve("failed").resolve(day).resolve(out)); n++) {
            out = id + "-" + n;
        }
        return out;
    }

    /** What a cycle due while {@code holder} holds the lock says: {@code skipped: run <id> still loading (12 min)}. */
    static String stillLoading(JsonNode holder, Instant now) {
        if (holder == null) {
            return "another run holds the inbox lock";
        }
        long min = 0;
        try {
            min = Math.max(0, Duration.between(Instant.parse(holder.path("since").asText()), now).toMinutes());
        } catch (RuntimeException e) {
            // an unreadable time: the minutes are left out
        }
        String run = holder.path("run").asText("");
        return "run " + (run.isEmpty() ? "of " + holder.path("node").asText("?") : run) + " still loading (" + min + " min)";
    }

    /** Runs the cycle; {@code trigger} says who asked ({@code schedule}, {@code by a.sinha}). */
    public Report run(String trigger) {
        Instant t0 = clock.instant();
        String run = newRun();
        if (!settings.owner()) {
            return skipped(run, trigger, t0, "this node is not the inbox's owner (drishti.dataload.owner: false)");
        }
        String why = busy.get();
        if (why != null) {
            return skipped(run, trigger, t0, "busy protection: " + why + "; the next cycle tries again");
        }
        Claims claims = new Claims(root, clock);
        Duration stale = settings.interval().multipliedBy(3);
        Duration beat = Duration.ofMillis(Math.max(1000, Math.min(60_000, settings.interval().toMillis() / 3)));
        Claims.Lock lock;
        try {
            for (String folder : List.of("inbox", "inprocess", "outbox", "failed", "ledger")) {
                Files.createDirectories(root.resolve(folder));
            }
            lock = claims.lock(run, node, stale, beat);
        } catch (IOException e) {
            return skipped(run, trigger, t0, "the folder lock could not be taken: " + e.getMessage());
        }
        if (lock == null) {
            return skipped(run, trigger, t0, stillLoading(claims.holder(), clock.instant()));
        }
        List<FileOutcome> files = new ArrayList<>();
        List<String> notices = new ArrayList<>();
        int sent = 0;
        try (lock) {
            Ledger ledger = new Ledger(root.resolve("ledger"), clock);
            Outbox outbox = new Outbox(root, clock, zone);
            Recovery recovery = new Recovery(claims, ledger, outbox, signal);
            files.addAll(recovery.run());
            Routes routes;
            try {
                routes = Routes.read(settings.runtime(), Path.of(settings.rulesFile()), settings.lake(), packs).with(settings.defaultMode(), settings.newTables());
            } catch (IOException | IllegalArgumentException e) {
                return new Report(run, trigger, t0, clock.instant(), "skipped", "the routing rules cannot be read: " + e.getMessage(), files, notices, 0);
            }
            Inbox.Found found = new Inbox(outbox.inbox()).look(clock.instant(), Duration.ofSeconds(settings.stableSeconds()), settings.maxFiles(),
                    settings.maxBytes());
            for (Inbox.Refused r : found.refused()) {
                ledger.write(run, r.file().getFileName().toString(), Ledger.FAILED, JSON.createObjectNode().put("reason", r.reason()));
                outbox.failed(run, r.file(), r.marker(), report(r.file().getFileName().toString(), run, Ledger.FAILED).put("reason", r.reason()));
                files.add(new FileOutcome(r.file().getFileName().toString(), Ledger.FAILED, r.reason(), null, null, Map.of(), 0, 0));
            }
            // the whole batch claimed in one step, before anything is read: a file is in the inbox or in this run's folder, never both
            List<Path[]> claimed = new ArrayList<>();
            for (Inbox.Ready r : found.ready()) {
                ledger.write(run, r.name(), Ledger.CLAIMED, JSON.createObjectNode().put("size", r.size()).put("node", node));
                claimed.add(claims.claim(r, run));
            }
            Map<String, List<Claimed>> groups = new LinkedHashMap<>();
            List<Claimed> tars = new ArrayList<>();
            for (int i = 0; i < claimed.size(); i++) {
                Inbox.Ready r = found.ready().get(i);
                Claimed cl = examine(run, r.name(), claimed.get(i)[0], claimed.get(i)[1], r.size(), ledger, outbox, routes, files);
                if (cl != null && cl.tables() != null) {
                    tars.add(cl);
                } else if (cl != null) {
                    groups.computeIfAbsent(cl.route().group(), k -> new ArrayList<>()).add(cl);
                }
            }
            Plan plan = groups.isEmpty() ? null : new Plan(claims.run(run), run, t0, groups.values());
            faults.at("claimed");
            int t = 0;
            for (List<Claimed> g : groups.values()) {
                t++;
                if (!lock.held()) {
                    for (Claimed c : g) {
                        giveBack(run, c, Ledger.RETURNED, "the folder lock was lost (another runner took it): back in the inbox", ledger, outbox, files);
                    }
                    plan.ended(t, files);
                    continue;
                }
                plan.loading(t);
                load(run, g, ledger, outbox, files, notices);
                plan.ended(t, files);
            }
            for (Claimed tar : tars) {
                if (lock.held()) {
                    loadTar(run, tar, ledger, outbox, files, notices);
                } else {
                    giveBack(run, tar, Ledger.RETURNED, "the folder lock was lost (another runner took it): back in the inbox", ledger, outbox, files);
                }
            }
            sent = recovery.finish(run);
            outbox.readyAll(run, found.readyAll());
            int purged = outbox.purge(settings.keepOutboxDays());
            if (purged > 0) {
                LOG.info("data inbox: {} outbox and failed day folder(s) older than {} days removed", purged, settings.keepOutboxDays());
            }
        } catch (IOException | RuntimeException e) {
            LOG.warn("data inbox: run {} stopped: {}", run, e.toString());
            return new Report(run, trigger, t0, clock.instant(), "failed", e.getMessage() == null ? e.toString() : e.getMessage(), files, notices, sent);
        }
        notices.forEach(n -> LOG.warn("data inbox: {}", n));
        return new Report(run, trigger, t0, clock.instant(), "done", files.isEmpty() ? "nothing ready" : null, files, notices, sent);
    }

    private Report skipped(String run, String trigger, Instant t0, String why) {
        LOG.info("data inbox: cycle skipped: {}", why);
        return new Report(run, trigger, t0, clock.instant(), "skipped", why, List.of(), List.of(), 0);
    }

    /** A claimed file's checks before it may load: its checksum, a duplicate, its marker, its route. Null when it was handled here. */
    private Claimed examine(String run, String name, Path file, Path marker, long size, Ledger ledger, Outbox outbox, Routes routes,
            List<FileOutcome> files) throws IOException {
        String sha = Ledger.sha256(file);
        JsonNode before = ledger.loaded(sha);
        String replacedSince = before == null ? null : replacedSince(before);
        if (replacedSince != null) {
            LOG.info("data inbox: {} was loaded in run {}, but {}: loaded again", name, before.path("run").asText(), replacedSince);
        }
        if (before != null && replacedSince == null && !settings.reloadDuplicates()) {
            String why = "already loaded in run " + before.path("run").asText() + " on " + before.path("at").asText() + " (" + before.path("file").asText()
                    + ", the same SHA-256): not loaded again";
            ledger.write(run, name, Ledger.DUPLICATE, JSON.createObjectNode().put("sha256", sha).put("size", size).put("reason", why)
                    .put("alreadyRun", before.path("run").asText()));
            outbox.done(run, file, marker, report(name, run, Ledger.DUPLICATE).put("sha256", sha).put("reason", why));
            files.add(new FileOutcome(name, Ledger.DUPLICATE, why, null, null, Map.of(), 0, 0));
            return null;
        }
        ReadyNote note;
        Routes.Route route;
        try {
            note = ReadyNote.read(marker);
            String rowForm = RowForms.refusal(file);                       // loader rows, lake rows: no reader in the loader, refused
            if (rowForm != null) {
                throw new Routes.Unrouted(rowForm);
            }
            if (note.sha256() != null && !note.sha256().equals(sha)) {
                throw new Routes.Unrouted("the SHA-256 in its .ready file is not the file's (" + sha + "): it may have been cut short or changed");
            }
            if (FileDates.isTar(name)) {
                List<String> tables = new ArrayList<>(LakeLoad.tarTables(settings.runtime(), file.toString()).keySet());
                if (tables.isEmpty()) {                          // an empty archive: ignored, nothing touched (DATA_LAKE_GUIDE.md)
                    String why = "empty: ignored (no file in <table>/<YYYY-MM-DD>/); nothing was written";
                    ledger.write(run, name, Ledger.IGNORED, JSON.createObjectNode().put("sha256", sha).put("size", size).put("reason", why));
                    outbox.done(run, file, marker, report(name, run, Ledger.IGNORED).put("sha256", sha).put("reason", why));
                    files.add(new FileOutcome(name, Ledger.IGNORED, why, null, null, Map.of(), 0, 0));
                    return null;
                }
                List<Routes.Route> each = routes.routeTar(name, tables, note);
                return new Claimed(name, file, marker, sha, size, note, each.get(0), each);
            }
            route = routes.route(name, note);
        } catch (Routes.Unrouted | IllegalArgumentException e) {
            fail(run, name, file, marker, sha, size, e.getMessage(), null, ledger, outbox, files);
            return null;
        }
        return new Claimed(name, file, marker, sha, size, note, route);
    }

    /**
     * Why an identical file loaded before is not in the lake any more (null: it is, or that cannot be said, and the file is a duplicate):
     * the duplicate check keys on what the lake holds now, not only on the file's checksum (DATA_LAKE_GUIDE.md section 3.1). Each table the
     * earlier load committed (a tar: each of its tables) is asked which dates still hold that load's rows ({@code _load_id}); a date the
     * load wrote that holds none of them now was replaced (or undone) by a later load, and the file loads again.
     */
    String replacedSince(JsonNode loaded) {
        List<JsonNode> parts = new ArrayList<>();
        parts.add(loaded);
        loaded.path("tables").forEach(t -> parts.add(t.path("load")));
        for (JsonNode p : parts) {
            String table = p.path("table").asText("");
            JsonNode dates = p.has("dates") ? p.path("dates") : p.path("commit").path("dates");
            if (table.isEmpty() || dates.size() == 0 || p.path("loads").size() == 0) {
                continue;
            }
            java.util.Set<String> holding = new java.util.TreeSet<>();
            boolean known = true;
            for (var it = p.path("loads").fieldNames(); it.hasNext(); ) {
                java.util.Set<String> h = LakeUndo.datesHolding(settings.runtime(), table, it.next());
                if (h == null) {
                    known = false;
                    break;
                }
                holding.addAll(h);
            }
            if (!known) {
                continue;
            }
            List<String> gone = new ArrayList<>();
            dates.fieldNames().forEachRemaining(d -> {
                if (!holding.contains(d)) {
                    gone.add(d);
                }
            });
            if (!gone.isEmpty()) {
                return "its date " + String.join(", ", gone) + " in " + table.replace('\\', '/').replaceAll(".*/([^/]+/[^/]+)$", "$1")
                        + " no longer holds its rows (replaced or undone since)";
            }
        }
        return null;
    }

    /** One table's files through the loader; on a failure of several files, each again alone, so one bad file fails alone. */
    private void load(String run, List<Claimed> group, Ledger ledger, Outbox outbox, List<FileOutcome> files, List<String> notices) throws IOException {
        List<Claimed> go = new ArrayList<>();
        for (Claimed c : group) {
            if (c.note().rows() == null) {
                go.add(c);
                continue;
            }
            // rows named in the .ready file: the loader reads the file first without writing (a dry run), and its count must match
            Loaded check = runLoader(run, List.of(c), List.of("--dry-run"), "check");
            long docs = check.summary() == null ? -1 : check.summary().path("documents").asLong(-1);
            if (check.result().code() == LakeLoad.FAILED || docs != c.note().rows()) {
                fail(run, c.name(), c.file(), c.marker(), c.sha(), c.size(), checkFailed(c.note().rows(), docs, check.result().code() == LakeLoad.FAILED
                        ? reason(check) : null, check.summary()), check.summary(), ledger, outbox, files);
                continue;
            }
            go.add(c);
        }
        if (go.isEmpty()) {
            return;
        }
        Loaded l = runLoader(run, go, List.of(), "");
        faults.at("loaded");
        int code = l.result().code();
        if (l.result().timedOut()) {
            for (Claimed c : go) {
                giveBack(run, c, Ledger.RETURNED, l.result().detail() + ": back in the inbox", ledger, outbox, files);
            }
            return;
        }
        if (code == LakeLoad.LOCKED) {
            for (Claimed c : go) {
                int times = ledger.lockedTimes(c.sha()) + 1;
                giveBack(run, c, Ledger.LOCKED, "the table is locked by another load (" + reason(l) + "): back in the inbox, tried again next cycle",
                        ledger, outbox, files);
                if (times >= 3) {
                    notices.add(c.name() + ": its table " + c.route().pack() + "/" + c.route().kind() + " has been locked " + times
                            + " cycles in a row; another load holds it (see the lake's _drishti-lake/locks)");
                }
            }
            return;
        }
        boolean committed = l.summary() != null && l.summary().path("commit").path("dates").size() > 0;
        if (code == LakeLoad.FAILED && go.size() > 1 && !committed) {
            for (Claimed c : go) {
                load(run, List.of(c), ledger, outbox, files, notices);
            }
            return;
        }
        List<Signal.Landed> landed = committed ? Recovery.landed(l.summary(), go.get(0).route().pack(), go.get(0).route().kind(), l.batch(),
                go.stream().map(Claimed::name).toList()) : List.of();
        if (code == LakeLoad.FAILED) {
            Recovery.addPending(l.dir(), landed);
            for (Claimed c : go) {
                fail(run, c.name(), c.file(), c.marker(), c.sha(), c.size(), reason(l) + (committed ? " (the dates committed before the failure "
                        + "stay, and the server is told of them)" : ""), l.summary(), ledger, outbox, files);
            }
            return;
        }
        ObjectNode routeNode = effectiveMode(routeNode(go.get(0).route(), l.batch()), List.of(l.summary()));
        for (Claimed c : go) {
            ledger.write(run, c.name(), Ledger.LOADED, loadedFields(l.summary(), routeNode, c.sha(), c.size()));
        }
        Recovery.addPending(l.dir(), landed);
        faults.at("recorded");
        for (Claimed c : go) {
            ObjectNode rep = report(c.name(), run, Ledger.LOADED).put("sha256", c.sha()).put("size", c.size());
            rep.set("route", routeNode);
            rep.put("dateBy", c.route().dateBy());                              // this file's business date, and where it came from
            String chosen = chosen(c.route());
            if (chosen != null) {
                rep.put("note", chosen);
                if (!notices.contains(chosen)) {
                    notices.add(chosen);
                }
            }
            String unread = unread(c.route());
            if (unread != null) {
                rep.put("warning", unread);
                if (!notices.contains(unread)) {
                    notices.add(unread);
                }
            }
            rep.set("filesInLoad", JSON.valueToTree(go.stream().map(Claimed::name).toList()));
            if (l.summary() != null) {
                rep.set("load", l.summary());
            }
            String rejects = rejectsText(l.summary(), code == LakeLoad.PARTIAL);
            if (rejects != null) {
                rep.put("rejects", rejects);
                String n = c.name() + ": " + rejects;
                if (!notices.contains(n)) {
                    notices.add(n);                                  // loud: the cycle's notices (Admin, the log as a warning, the CLI)
                }
            }
            outbox.done(run, c.file(), c.marker(), rep);
            files.add(new FileOutcome(c.name(), Ledger.LOADED, rejects, c.route().pack(),
                    c.route().kind(), versions(l.summary()), l.summary() == null ? 0 : l.summary().path("accepted").asLong(),
                    l.summary() == null ? 0 : l.summary().path("rejected").asLong(), dateNote(l.summary(), c.name())));
        }
        faults.at("moved");
    }

    /**
     * A tar archive (DATA_LAKE_GUIDE.md sections 4.4 and 4): each table folder loaded in turn (table order), every load with one run id so
     * the archive's rows share one load id; if a table's load fails, the tables already committed are undone (all or nothing) and the
     * archive goes to {@code failed/} saying what failed and what was rolled back; else one data-load signal per table and date.
     */
    private void loadTar(String run, Claimed tar, Ledger ledger, Outbox outbox, List<FileOutcome> files, List<String> notices) throws IOException {
        String runId = run + "-" + Math.abs(tar.sha().hashCode() % 100000);
        String loadId = runId + ".1";
        List<String> committed = new ArrayList<>();
        ArrayNode tables = JSON.createArrayNode();
        List<Signal.Landed> landed = new ArrayList<>();
        long rows = 0;
        long rejected = 0;
        Map<String, Long> versions = new LinkedHashMap<>();
        Loaded last = null;
        if (tar.note().rows() != null) {
            // rows: in its .ready file: every table folder read first without writing (a dry run), the documents of all of them must match
            long docs = 0;
            List<String> each = new ArrayList<>();
            for (Routes.Route r : tar.tables()) {
                Loaded check = runLoader(run, List.of(tar.as(r)), List.of("--dry-run"), "check-" + r.dataset());
                long n = check.summary() == null ? -1 : check.summary().path("documents").asLong(-1);
                if (check.result().code() == LakeLoad.FAILED) {           // rows rejected beyond reject-max-percent, a bad line ...: the real cause
                    fail(run, tar.name(), tar.file(), tar.marker(), tar.sha(), tar.size(), "table " + r.dataset() + ": "
                            + checkFailed(n, n, reason(check), check.summary()).replace(": not loaded", "") + "; nothing was loaded",
                            check.summary(), ledger, outbox, files);
                    return;
                }
                docs += Math.max(0, n);
                each.add(r.dataset() + " " + n);
            }
            if (docs != tar.note().rows()) {
                fail(run, tar.name(), tar.file(), tar.marker(), tar.sha(), tar.size(), "its .ready file says " + tar.note().rows()
                        + " rows, the archive holds " + docs + " documents (" + String.join(", ", each) + "): not loaded, nothing was written", null,
                        ledger, outbox, files);
                return;
            }
        }
        for (Routes.Route r : tar.tables()) {
            Loaded l = runLoader(run, List.of(tar.as(r)), List.of("--run-id", runId), "tar-" + r.dataset());
            last = l;
            int code = l.result().code();
            boolean wrote = l.summary() != null && l.summary().path("commit").path("dates").size() > 0;
            if (wrote) {
                committed.add(l.summary().path("table").asText());
            }
            if (code == LakeLoad.FAILED || code == LakeLoad.LOCKED || l.result().timedOut()) {
                String undone = rollback(tar, loadId, committed);
                fail(run, tar.name(), tar.file(), tar.marker(), tar.sha(), tar.size(), "table " + r.dataset() + " (" + r.pack() + "/" + r.kind() + "): "
                        + reason(l) + "; " + undone, l.summary(), ledger, outbox, files);
                return;
            }
            if (wrote) {
                landed.addAll(Recovery.landed(l.summary(), r.pack(), r.kind(), l.batch(), List.of(tar.name())));
                versions.putAll(versions(l.summary()));
            }
            rows += l.summary() == null ? 0 : l.summary().path("accepted").asLong();
            rejected += l.summary() == null ? 0 : l.summary().path("rejected").asLong();
            ObjectNode t = tables.addObject().put("table", r.dataset()).put("pack", r.pack()).put("kind", r.kind());
            if (l.summary() != null) {
                t.set("load", l.summary());
            }
        }
        List<JsonNode> summaries = new ArrayList<>();
        tables.forEach(t -> summaries.add(t.path("load")));
        ObjectNode routeNode = effectiveMode(routeNode(tar.route(), "inbox:" + run), summaries).put("loadId", loadId);
        ObjectNode fields = loadedFields(last == null ? null : last.summary(), routeNode, tar.sha(), tar.size());
        fields.set("tables", tables);
        ledger.write(run, tar.name(), Ledger.LOADED, fields);
        if (last != null) {
            Recovery.addPending(last.dir(), landed);
        }
        ObjectNode rep = report(tar.name(), run, Ledger.LOADED).put("sha256", tar.sha()).put("size", tar.size()).put("loadId", loadId);
        rep.set("tables", tables);
        rep.put("dateBy", "each table and date from the archive's folders");
        for (Routes.Route r : tar.tables()) {
            String chosen = chosen(r);
            if (chosen != null && !notices.contains(chosen)) {
                notices.add(chosen);
                rep.put("note", chosen);
            }
            String unread = unread(r);
            if (unread != null && !notices.contains(unread)) {
                notices.add(unread);
                rep.put("warning", unread);
            }
        }
        String rejects = rejectsText(tables, rejected);
        if (rejects != null) {
            rep.put("rejects", rejects);
            notices.add(tar.name() + ": " + rejects);
        }
        outbox.done(run, tar.file(), tar.marker(), rep);
        files.add(new FileOutcome(tar.name(), Ledger.LOADED, rejects, tar.route().pack(), tar.route().kind(),
                versions, rows, rejected));
    }

    /**
     * The words of a load that rejected rows, with the counts and the reasons ({@code loaded with rejects: 3 of 120 rows rejected: no id
     * (field 'TRADE_ID' is missing or empty) 2; ...}): what the Admin page, the outcome and {@code drishti.py dataload} say. Null when none.
     */
    static String rejectsText(JsonNode summary, boolean partial) {
        long rej = summary == null ? 0 : summary.path("rejected").asLong();
        if (rej == 0) {
            return partial ? "loaded with rejects" : null;
        }
        return "loaded with rejects: " + rej + " of " + summary.path("documents").asLong() + " rows rejected: " + reasons(summary.path("rejects").path("byReason"));
    }

    /** The same for an archive: each table's rejects. */
    static String rejectsText(ArrayNode tables, long rejected) {
        if (rejected == 0) {
            return null;
        }
        List<String> each = new ArrayList<>();
        for (JsonNode t : tables) {
            long r = t.path("load").path("rejected").asLong();
            if (r > 0) {
                each.add(t.path("table").asText() + " " + r + " of " + t.path("load").path("documents").asLong() + ": "
                        + reasons(t.path("load").path("rejects").path("byReason")));
            }
        }
        return "loaded with rejects: " + rejected + " rows rejected (" + String.join("; ", each) + ")";
    }

    private static String reasons(JsonNode byReason) {
        List<String> out = new ArrayList<>();
        byReason.fields().forEachRemaining(e -> {
            if (out.size() < 5) {
                out.add(e.getKey() + " (" + e.getValue().asLong() + ")");
            }
        });
        return out.isEmpty() ? "see the load's rejects file" : String.join("; ", out) + (byReason.size() > 5 ? "; …" : "");
    }

    /** Undoes load {@code loadId} in the tables an archive had committed; the words for the failure's reason. */
    private String rollback(Claimed tar, String loadId, List<String> committed) {
        if (committed.isEmpty()) {
            return "nothing had been committed";
        }
        try {
            List<String> names = committed.stream().map(t -> {
                String p = t.replace('\\', '/');
                String[] parts = p.split("/");
                return parts.length >= 2 ? parts[parts.length - 2] + "/" + parts[parts.length - 1] : p;
            }).toList();
            LakeUndo.undoAll(settings.runtime(), lakeRoot(settings.runtime(), tar.route().lake()), loadId, names, false);
            return "rolled back: " + String.join(", ", names) + " (load " + loadId + " undone)";
        } catch (Exception e) {
            LOG.warn("data inbox: the rollback of load {} failed: {}", loadId, e.toString());
            return "the rollback of " + String.join(", ", committed) + " failed (" + e.getMessage() + "): undo load " + loadId + " by hand";
        }
    }

    /** One loader run: its load file, its route beside it (for a restart), its summary when it wrote one. */
    private record Loaded(LoadRunner.Result result, JsonNode summary, Path dir, String batch) {}

    private Loaded runLoader(String run, List<Claimed> files, List<String> extra, String what) throws IOException {
        Path dir = new Claims(root, clock).run(run);
        int n = ++loads;
        String base = Recovery.LOAD + n + (what.isEmpty() ? "" : "-" + what);
        Path config = dir.resolve(base + ".yaml");
        Path summary = dir.resolve(base + ".summary.json");
        Routes.Route r = files.get(0).route();
        String batch = "inbox:" + run + "#" + n;
        InboxLoads.writeConfig(settings.runtime(), config, r, files.stream().map(Claimed::file).toList(), summary, dir.resolve(base + ".rejects.jsonl"),
                settings.rejectMaxPercent(), null);
        if (what.isEmpty()) {
            Files.writeString(dir.resolve(base + ".route.json"), routeNode(r, batch).toPrettyString());
        }
        LoadRunner.Result res = runner.run(config, extra, dir.resolve(base + ".log"));
        JsonNode s = null;
        if (Files.isRegularFile(summary)) {
            try {
                s = JSON.readTree(summary.toFile());
            } catch (IOException e) {
                s = null;
            }
        }
        return new Loaded(res, s, dir, batch);
    }

    /**
     * Why a file whose {@code .ready} names its rows was not loaded, in the real cause's words: the check run failed (rows rejected beyond
     * {@code reject-max-percent}, a bad line ...: {@code failure}, with the rejects' reasons), and/or the file's documents differ from the
     * count; a count that matches is never given as the cause.
     */
    static String checkFailed(long said, long docs, String failure, JsonNode summary) {
        String count = docs >= 0 && docs != said ? "its .ready file says " + said + " rows, the file holds " + docs + " documents" : null;
        if (failure == null) {
            return count + ": not loaded";
        }
        String why = failure.replace("rejects.max-pct", "reject-max-percent").replace(": nothing was written", "");
        long rej = summary == null ? 0 : summary.path("rejected").asLong();
        if (rej > 0) {
            why += " (" + reasons(summary.path("rejects").path("byReason")) + ")";
        }
        return "its check failed before loading: " + why + (count == null ? "" : "; " + count) + ": not loaded";
    }

    private static String reason(Loaded l) {
        String e = l.summary() == null ? null : l.summary().path("error").asText(null);
        if (e != null && !e.isBlank()) {
            return e;
        }
        String d = l.result().detail() == null ? "" : l.result().detail().strip();
        String last = d.isEmpty() ? "" : d.substring(d.lastIndexOf('\n') + 1);
        return last.isEmpty() ? "the loader ended with exit code " + l.result().code() : last;
    }

    private void fail(String run, String name, Path file, Path marker, String sha, long size, String why, JsonNode summary, Ledger ledger, Outbox outbox,
            List<FileOutcome> files) throws IOException {
        ledger.write(run, name, Ledger.FAILED, JSON.createObjectNode().put("sha256", sha).put("size", size).put("reason", why));
        ObjectNode rep = report(name, run, Ledger.FAILED).put("sha256", sha).put("size", size).put("reason", why);
        if (summary != null) {
            rep.set("load", summary);
        }
        outbox.failed(run, file, marker, rep);
        files.add(new FileOutcome(name, Ledger.FAILED, why, null, null, Map.of(), 0, 0));
    }

    private void giveBack(String run, Claimed c, String outcome, String why, Ledger ledger, Outbox outbox, List<FileOutcome> files) throws IOException {
        ledger.write(run, c.name(), outcome, JSON.createObjectNode().put("sha256", c.sha()).put("size", c.size()).put("reason", why));
        outbox.back(c.file(), c.marker());
        files.add(new FileOutcome(c.name(), outcome, why, c.route().pack(), c.route().kind(), Map.of(), 0, 0));
    }

    /**
     * The warning for a load into a lake that no connector reads (DATA_LAKE_GUIDE.md section 4): the rows are in the lake, but nothing shows
     * them until a pack's connectors name it; null when a connector reads it, or when the server cannot say which lakes its connectors read.
     */
    String unread(Routes.Route r) {
        if (r == null || r.lake() == null || !com.ash.drishtiplatform.lake.config.Lakes.validName(r.lake())) {
            return null;
        }
        java.util.Set<String> read = packs.lakesRead();
        if (read == null || read.contains(r.lake())) {
            return null;
        }
        java.util.List<String> served = packs.lakesServing(r.pack(), r.kind());
        java.util.List<String> kindLakes = served == null ? java.util.List.of() : served.stream().filter(java.util.Objects::nonNull).distinct().toList();
        return kindLakes.isEmpty() ? unreadText(r.lake(), r.pack()) : unreadText(r.lake(), r.pack(), r.kind(), kindLakes);
    }

    /** What the load did when the kind's one connector chose the lake (no lake was named): said in the report and the cycle's notices. */
    String chosen(Routes.Route r) {
        return r != null && "connector".equals(r.lakeBy()) ? chosenText(r.lake(), r.kind()) : null;
    }

    /** The words of {@link #chosen}. */
    public static String chosenText(String lake, String kind) {
        return "no lake was named: loaded into " + lake + ", the lake the connector of " + kind + " reads";
    }

    /** The words of {@link #unread}, when no connector of the kind reads a known lake. */
    public static String unreadText(String lake, String pack) {
        return "loaded into " + lake + ", but no connector reads it: point " + pack + "'s connectors at it (lake: " + lake + ") and restart";
    }

    /** The words of {@link #unread}, naming the lake(s) the kind's connector(s) read (the load stayed where the file or the inbox put it). */
    public static String unreadText(String lake, String pack, String kind, java.util.List<String> kindLakes) {
        return "loaded into " + lake + ", but no connector reads it: the connector" + (kindLakes.size() == 1 ? " of " : "s of ") + kind + " read"
                + (kindLakes.size() == 1 ? "s " : " ") + String.join(", ", kindLakes) + ". Name that lake in the .ready file (lake: " + kindLakes.get(0)
                + ") or in a rule, or point " + pack + "'s connectors at " + lake + " (lake: " + lake + ") and restart";
    }

    /** The folder of a lake for an undo: a lake of config/lakes/ by its root, else the folder given (the old form). */
    static String lakeRoot(com.ash.drishtiplatform.lake.LakeRuntime runtime, String lake) {
        if (lake != null && com.ash.drishtiplatform.lake.config.Lakes.validName(lake)) {
            try {
                return com.ash.drishtiplatform.lake.config.Lakes.current(runtime).get(lake).root();
            } catch (IllegalArgumentException | java.io.UncheckedIOException e) {
                LOG.warn("data inbox: the lake {} cannot be read for the rollback: {}", lake, e.getMessage());
            }
        }
        return lake;
    }

    private ObjectNode report(String name, String run, String outcome) {
        return JSON.createObjectNode().put("file", name).put("run", run).put("node", node).put("at", clock.instant().toString()).put("outcome", outcome);
    }

    private static ObjectNode routeNode(Routes.Route r, String batch) {
        ObjectNode n = JSON.createObjectNode().put("pack", r.pack()).put("kind", r.kind()).put("lake", r.lake()).put("format", r.format()).put("by", r.by())
                .put("batch", batch);
        n.put("connector", r.connector()).put("table", r.table()).put("dateField", r.dateField()).put("asOf", r.asOf() == null ? null : r.asOf().toString())
                .put("dateFrom", r.dateFrom()).put("dateBy", r.dateBy()).put("mode", r.mode());
        return n;
    }

    /**
     * The route's {@code mode} as the load ran it ({@code replace} or {@code append}, with {@code modeFrom}: given, the lake file's entry,
     * the inbox's default-mode), from the loader's summaries; the route's own default would say {@code append} for a load the lake file's
     * entry made a replace. An archive whose tables loaded in different modes says {@code per table} (each table's {@code load.mode}).
     */
    static ObjectNode effectiveMode(ObjectNode route, List<JsonNode> summaries) {
        java.util.Set<String> modes = new java.util.LinkedHashSet<>();
        java.util.Set<String> from = new java.util.LinkedHashSet<>();
        for (JsonNode s : summaries) {
            if (s != null && s.hasNonNull("mode")) {
                modes.add("append".equals(com.ash.drishtiplatform.lake.load.LoadModes.canonical(s.path("mode").asText(), false)) ? "append" : "replace-date");
                if (s.hasNonNull("modeFrom")) {
                    from.add(s.path("modeFrom").asText());
                }
            }
        }
        if (!modes.isEmpty()) {
            route.put("mode", modes.size() == 1 ? modes.iterator().next() : "per table");
            route.put("modeFrom", from.size() == 1 ? from.iterator().next() : from.isEmpty() ? null : "per table");
        }
        return route;
    }

    /**
     * The loader's words for the rows of {@code name} (or of its archive's members) whose own date field said another date than the one
     * taken from the name ({@code fileDates} of its summary); null when there were none.
     */
    static String dateNote(JsonNode summary, String name) {
        if (summary == null) {
            return null;
        }
        List<String> notes = new ArrayList<>();
        String field = summary.path("date").asText(null);
        for (JsonNode f : summary.path("fileDates")) {
            String file = f.path("file").asText();
            long n = f.path("otherDateRows").asLong();
            if (n > 0 && (file.equals(name) || file.startsWith(name + "!/"))) {
                notes.add(FileDates.otherDateNote(n, file, field, LocalDate.parse(f.path("date").asText())));
            }
        }
        return notes.isEmpty() ? null : String.join("; ", notes);
    }

    /** The ledger's {@code loaded} line: the file's checksum and size, the route, the table, each date's version and rows. */
    static ObjectNode loadedFields(JsonNode summary, JsonNode route, String sha, long size) {
        ObjectNode n = JSON.createObjectNode().put("sha256", sha).put("size", size);
        n.set("route", route);
        if (summary != null) {
            n.put("table", summary.path("table").asText()).put("documents", summary.path("documents").asLong())
                    .put("accepted", summary.path("accepted").asLong()).put("rejected", summary.path("rejected").asLong())
                    .put("loaderRun", summary.path("run").asText());
            n.set("dates", summary.path("commit").path("dates"));
            if (summary.path("loads").size() > 0) {
                n.set("loads", summary.path("loads"));         // the load ids it wrote: an undo finds the load's lake by them
            }
            if (summary.path("fileDates").size() > 0) {
                n.set("fileDates", summary.path("fileDates"));
            }
        }
        return n;
    }

    /** Each committed date's Delta version (or Iceberg snapshot sequence), from a summary. */
    static Map<String, Long> versions(JsonNode summary) {
        Map<String, Long> out = new LinkedHashMap<>();
        if (summary != null) {
            summary.path("commit").path("dates").fields().forEachRemaining(e -> out.put(e.getKey(), e.getValue().path("version").asLong()));
        }
        return out;
    }

    /**
     * The run's plan, {@code inprocess/<run>/load-plan.json} (the Admin screen's Loading column): the files claimed and the tables they load
     * into, one after another, each {@code waiting}, {@code loading}, {@code committed}, {@code failed} or {@code returned}, with its start,
     * end, versions, rows and rejects. Rewritten whole (a temporary {@code .part} renamed over it) at each table's start and end, and moved
     * with the loader's files to {@code outbox/<day>/<run>/loads/} at the run's end. A file of facts only: nothing reads it to decide.
     */
    final class Plan {

        static final String FILE = Recovery.LOAD + "plan.json";

        private final Path file;
        private final ObjectNode doc;

        /** The files that load (a duplicate or a refused file of the run is already in the outbox or failed/), by table. */
        Plan(Path dir, String run, Instant started, java.util.Collection<List<Claimed>> groups) {
            this.file = dir.resolve(FILE);
            doc = JSON.createObjectNode().put("run", run).put("node", node).put("startedAt", started.toString());
            var fs = doc.putArray("files");
            for (List<Claimed> g : groups) {
                for (Claimed c : g) {
                    fs.addObject().put("file", c.name()).put("size", c.size());
                }
            }
            var ts = doc.putArray("tables");
            int n = 0;
            for (List<Claimed> g : groups) {
                Routes.Route r = g.get(0).route();
                ObjectNode t = ts.addObject().put("n", ++n).put("pack", r.pack()).put("kind", r.kind()).put("connector", r.connector())
                        .put("table", r.table()).put("state", "waiting");
                var names = t.putArray("files");
                long bytes = 0;
                for (Claimed c : g) {
                    names.addObject().put("file", c.name()).put("size", c.size());
                    bytes += c.size();
                }
                t.put("bytes", bytes);
            }
            save();
        }

        private ObjectNode table(int n) {
            return (ObjectNode) doc.path("tables").get(n - 1);
        }

        void loading(int n) {
            table(n).put("state", "loading").put("startedAt", clock.instant().toString());
            save();
        }

        /** A table's end, from what became of its files: committed when any loaded, else failed, else returned to the inbox. */
        void ended(int n, List<FileOutcome> outcomes) {
            ObjectNode t = table(n);
            java.util.Set<String> mine = new java.util.HashSet<>();
            t.path("files").forEach(f -> mine.add(f.path("file").asText()));
            int loaded = 0;
            int failed = 0;
            long rows = 0;
            long rejected = 0;
            Map<String, Long> versions = new java.util.TreeMap<>();
            String reason = null;
            List<String> dateNotes = new ArrayList<>();
            for (FileOutcome o : outcomes) {
                if (!mine.contains(o.file())) {
                    continue;
                }
                if (Ledger.LOADED.equals(o.outcome())) {
                    loaded++;
                    if (o.dateNote() != null) {
                        dateNotes.add(o.dateNote());
                    }
                    versions.putAll(o.versions());
                    rows = Math.max(rows, o.rows());                        // the files of one load share its summary: its rows, once
                    rejected = Math.max(rejected, o.rejected());
                } else if (Ledger.FAILED.equals(o.outcome())) {
                    failed++;
                    reason = o.reason();
                } else if (reason == null) {
                    reason = o.reason();
                }
            }
            t.put("state", loaded > 0 ? "committed" : failed > 0 ? "failed" : "returned").put("finishedAt", clock.instant().toString())
                    .put("loadedFiles", loaded).put("failedFiles", failed).put("rows", rows).put("rejected", rejected).put("reason", reason);
            t.set("versions", JSON.valueToTree(versions));
            t.set("dateNotes", JSON.valueToTree(dateNotes));
            save();
        }

        private void save() {
            Path part = file.resolveSibling(FILE + ".part");
            try {
                Files.createDirectories(file.getParent());
                Files.writeString(part, doc.toPrettyString());
                Files.move(part, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException | RuntimeException e) {
                LOG.debug("data inbox: the run's plan could not be written: {}", e.toString());   // facts for the screen only: the load goes on
            }
        }
    }
}
