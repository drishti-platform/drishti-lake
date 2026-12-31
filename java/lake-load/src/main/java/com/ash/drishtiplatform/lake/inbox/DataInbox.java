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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The data inbox as the server runs it (DATA_LAKE_GUIDE.md sections 3.1, 6 and 10): a cycle every {@code interval} on its own thread
 * ({@code dataload-cycle}), one at a time; Load now; Retry; and the status Admin and {@code drishti.py dataload status} show (the files
 * waiting, the last cycles, the failures with their reasons, the lock's holder, the next cycle's time). The server makes one, wires its
 * signal, packs and busy check, and starts and stops it with the engine's switch.
 */
public final class DataInbox {

    private static final Logger LOG = LoggerFactory.getLogger(DataInbox.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int HISTORY = 20;

    private final DataLoadSettings settings;
    private final String node;
    private final Clock clock;
    private final ZoneId zone;
    private final Routes.Packs packs;
    private final LoadRunner runner;
    private final Signal signal;
    private final Supplier<String> busy;
    private final Deque<Cycle.Report> history = new ArrayDeque<>();
    private volatile ScheduledExecutorService ticker;
    private volatile java.util.concurrent.ExecutorService worker;
    /** Start, stop and Load now one at a time (a lock, not synchronized: stopping waits on the loader, which would pin a virtual thread). */
    private final java.util.concurrent.locks.ReentrantLock guard = new java.util.concurrent.locks.ReentrantLock();
    private final java.util.concurrent.atomic.AtomicBoolean busyRun = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile Instant next;
    private volatile boolean driven;
    private volatile Instant current;
    private volatile String currentTrigger;

    public DataInbox(DataLoadSettings settings, String node, Clock clock, ZoneId zone, Routes.Packs packs, LoadRunner runner, Signal signal,
            Supplier<String> busy) {
        this.settings = settings;
        this.node = node;
        this.clock = clock;
        this.zone = zone;
        this.packs = packs;
        this.runner = runner;
        this.signal = signal;
        this.busy = busy;
    }

    public DataLoadSettings settings() {
        return settings;
    }

    /**
     * Starts the schedule (the engine turned on): the first cycle a minute after (or one interval, if shorter), then every interval. A
     * cycle due while a run still loads is not started: it is recorded as skipped, with the run and how long it has loaded.
     */
    public void start() {
        guard.lock();
        try {
            startLocked();
        } finally {
            guard.unlock();
        }
    }

    private void startLocked() {
        if (worker != null) {
            return;
        }
        ticker = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("dataload-clock").daemon(true).factory());
        worker = Executors.newSingleThreadExecutor(Thread.ofPlatform().name("dataload-cycle").daemon(true).factory());
        long first = Math.min(settings.interval().toMillis(), Duration.ofMinutes(1).toMillis());
        next = clock.instant().plusMillis(first);
        ticker.scheduleAtFixedRate(() -> {
            next = clock.instant().plus(settings.interval());
            startOrSkip("schedule");
        }, first, settings.interval().toMillis(), TimeUnit.MILLISECONDS);
        LOG.info("data inbox: on ({}), a cycle every {}{}", Path.of(settings.dir()).toAbsolutePath().normalize(), settings.interval(),
                settings.owner() ? "" : "; this node is not the owner, so cycles are skipped");
    }

    /**
     * Starts the inbox for a host scheduler that drives it: the worker, and no clock of its own. The host calls {@link #fire} at each due
     * cycle; Load now, Retry and the status work as with {@link #start}. {@link #stop} stops it the same way.
     */
    public void startDriven() {
        guard.lock();
        try {
            if (worker != null) {
                return;
            }
            worker = Executors.newSingleThreadExecutor(Thread.ofPlatform().name("dataload-cycle").daemon(true).factory());
            driven = true;
            LOG.info("data inbox: on ({}), a cycle when the host's scheduler fires{}", Path.of(settings.dir()).toAbsolutePath().normalize(),
                    settings.owner() ? "" : "; this node is not the owner, so cycles are skipped");
        } finally {
            guard.unlock();
        }
    }

    /**
     * A due cycle from the host's scheduler (after {@link #startDriven}): started on the inbox's worker, or recorded as skipped while a
     * run still loads, exactly as a cycle of the inbox's own clock. {@code next} is the scheduler's next fire, shown on the status.
     * Answers null when the cycle started, else why not (the same words as {@link #runNow}).
     */
    public String fire(Instant next) {
        guard.lock();
        try {
            if (worker != null) {
                this.next = next;
            }
            return startOrSkipLocked("schedule");
        } finally {
            guard.unlock();
        }
    }

    /** Stops the schedule and a load that runs now (the engine turned off, the server stopping). Files claimed go back at the next start. */
    public void stop() {
        guard.lock();
        try {
            stopLocked();
        } finally {
            guard.unlock();
        }
    }

    private void stopLocked() {
        if (worker == null) {
            return;
        }
        if (ticker != null) {
            ticker.shutdownNow();
        }
        worker.shutdownNow();
        runner.stopRunning();
        ticker = null;
        worker = null;
        driven = false;
        next = null;
    }

    /** Whether the inbox is on (its own clock, or driven by the host's scheduler). */
    public boolean started() {
        return worker != null;
    }

    /** Whether the host's scheduler drives the cycles ({@link #startDriven}). */
    public boolean driven() {
        return driven;
    }

    /**
     * Load now: a cycle started at once on the inbox's thread. Answers null when it started, else why not: the inbox is off, or a run
     * still loads ({@code skipped: run <id> still loading (12 min)}, recorded as a skipped cycle).
     */
    public String runNow(String by) {
        return startOrSkip("by " + by);
    }

    /** Starts a cycle on the worker, or records it as skipped while a run loads (runs never overlap); null when it started. */
    private String startOrSkip(String trigger) {
        guard.lock();
        try {
            return startOrSkipLocked(trigger);
        } finally {
            guard.unlock();
        }
    }

    private String startOrSkipLocked(String trigger) {
        if (worker == null) {
            return "the data inbox is off on this server";
        }
        if (!busyRun.compareAndSet(false, true)) {
            String why = loadingNow();
            record(new Cycle.Report("-", trigger, clock.instant(), clock.instant(), "skipped", why, List.of(), List.of(), 0));
            LOG.info("data inbox: cycle skipped: {}", why);
            return "skipped: " + why;
        }
        try {
            worker.execute(() -> {
                try {
                    cycle(trigger);
                } finally {
                    busyRun.set(false);
                }
            });
        } catch (RuntimeException e) {
            busyRun.set(false);
            throw e;
        }
        return null;
    }

    /** The run that loads now, in words: from the inbox lock (its run id and start), else from this server's own clock. */
    private String loadingNow() {
        JsonNode h = new Claims(Path.of(settings.dir()), clock).holder();
        if (h != null && !h.path("run").asText("").isEmpty()) {
            return Cycle.stillLoading(h, clock.instant());
        }
        Instant since = current;
        long min = since == null ? 0 : Math.max(0, Duration.between(since, clock.instant()).toMinutes());
        return "a run started at " + (since == null ? "?" : since.toString()) + " still loading (" + min + " min)";
    }

    /** Runs one cycle on the calling thread (the worker; a test). */
    public Cycle.Report cycle(String trigger) {
        current = clock.instant();
        currentTrigger = trigger;
        Cycle.Report r;
        try {
            r = new Cycle(settings, node, clock, zone, packs, runner, signal, busy, Cycle.Faults.NONE).run(trigger);
        } catch (RuntimeException e) {
            LOG.warn("data inbox: the cycle failed: {}", e.toString());
            r = new Cycle.Report("-", trigger, current, clock.instant(), "failed", e.toString(), List.of(), List.of(), 0);
        } finally {
            current = null;
            currentTrigger = null;
        }
        record(r);
        return r;
    }

    private void record(Cycle.Report r) {
        synchronized (history) {
            history.addFirst(r);
            while (history.size() > HISTORY) {
                history.removeLast();
            }
        }
    }

    /** Retry: a failed file and its marker back into the inbox (the next cycle loads it); recorded in the ledger. */
    public Map<String, Object> retry(String name, String by) throws IOException {
        Path root = Path.of(settings.dir());
        Path from = new Outbox(root, clock, zone).retry(name);
        Path rel = root.resolve("failed").relativize(from);
        new Ledger(root.resolve("ledger"), clock).write(rel.getName(1).toString(), name, "retried",
                JSON.createObjectNode().put("by", by).put("reason", "moved back to the inbox by " + by));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("file", name);
        out.put("from", root.relativize(from).toString().replace('\\', '/'));
        out.put("to", "inbox/" + name);
        out.put("next", started() ? "the next cycle loads it (or Load now)" : "the inbox is off: turn it on to load it");
        return out;
    }

    /**
     * Undo load {@code id} (DATA_LAKE_GUIDE.md section 5.5) in the lake it wrote into: {@code lake} when given, else the lake of its
     * {@code loaded} line in the ledger (the route's {@code lake}), else the inbox's default lake (a load the inbox did not make). The answer:
     * {@code lake}, {@code lakeFrom} ({@code given}, {@code ledger} or {@code inbox}) and a line per table and date ({@code lines}).
     */
    public Map<String, Object> undo(String id, String lake, boolean dryRun) throws Exception {
        String name = lake == null || lake.isBlank() ? null : lake.trim();
        String from = "given";
        JsonNode line = Ledger.loadedLine(Path.of(settings.dir()).resolve("ledger"), id);
        if (name == null) {
            name = line == null ? null : line.path("route").path("lake").asText(null);
            from = "ledger";
        }
        if (name == null || name.isBlank()) {
            name = settings.lake();
            from = "inbox";
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("lake", name);
        out.put("lakeFrom", from);
        List<Map<String, Object>> lines = com.ash.drishtiplatform.lake.load.LakeUndo.undoAll(settings.runtime(), Cycle.lakeRoot(settings.runtime(), name), id, List.of(), dryRun);
        out.put("lines", lines);
        if (!dryRun) {
            out.put("signals", signalUndone(id, line, lines));
        }
        return out;
    }

    /**
     * After an undo, the same data-load signal a load sends, one per table and date undone, so the server's caches, pivots and pages read
     * the table again at once (a load's signal does that; without it a pivot showed the undone figure until its refresh). The table's pack
     * and kind are the ledger's (the load's route, or an archive's table); a table the ledger does not name (a load the inbox did not make)
     * is undone without a signal, and said.
     */
    List<String> signalUndone(String id, JsonNode line, List<Map<String, Object>> lines) {
        Map<String, String[]> kinds = new LinkedHashMap<>();
        if (line != null) {
            if (line.hasNonNull("table") && line.path("route").hasNonNull("kind")) {
                kinds.put(tail(line.path("table").asText()), new String[] {line.path("route").path("pack").asText(), line.path("route").path("kind").asText()});
            }
            for (JsonNode t : line.path("tables")) {
                if (t.path("load").hasNonNull("table")) {
                    kinds.put(tail(t.path("load").path("table").asText()), new String[] {t.path("pack").asText(), t.path("kind").asText()});
                }
            }
        }
        List<String> out = new ArrayList<>();
        for (Map<String, Object> l : lines) {
            String table = tail(String.valueOf(l.get("table")));
            String[] pk = kinds.get(table);
            if (pk == null || pk[0].isBlank() || pk[1].isBlank()) {
                out.add(table + " " + l.get("date") + ": no signal (the ledger does not name its kind; the pages read it at their next refresh)");
                continue;
            }
            java.time.LocalDate date = java.time.LocalDate.parse(String.valueOf(l.get("date")));
            long rows = l.get("restored") instanceof Number n ? n.longValue() : 0;
            try {
                signal.landed(new Signal.Landed(pk[0], pk[1], date, rows, null, "undo:" + id + "#" + table + "@" + date, List.of("undo of load " + id)));
                out.add(table + " " + date + ": " + pk[0] + "/" + pk[1] + " signalled");
            } catch (RuntimeException e) {
                out.add(table + " " + date + ": the signal failed (" + e.getMessage() + ")");
            }
        }
        return out;
    }

    /** {@code domain/table}: the last two parts of a table's path. */
    private static String tail(String table) {
        String[] p = table.replace('\\', '/').split("/");
        return p.length >= 2 ? p[p.length - 2] + "/" + p[p.length - 1] : table;
    }

    /** What Admin and the command line show. */
    public Map<String, Object> status() {
        Path root = Path.of(settings.dir());
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("on", started());
        out.put("owner", settings.owner());
        out.put("node", node);
        out.put("dir", root.toAbsolutePath().normalize().toString());
        out.put("interval", settings.interval().toString());
        out.put("nextCycleAt", next == null ? null : next.toString());
        Map<String, Object> run = null;
        if (current != null) {
            run = new LinkedHashMap<>();
            run.put("startedAt", current.toString());
            run.put("trigger", currentTrigger);
        }
        out.put("running", run);
        JsonNode holder = new Claims(root, clock).holder();
        out.put("lock", holder == null ? null : JSON.convertValue(holder, Map.class));
        try {
            Inbox.Found f = new Inbox(root.resolve("inbox")).look(clock.instant(), Duration.ofSeconds(settings.stableSeconds()), settings.maxFiles(),
                    settings.maxBytes());
            List<Map<String, Object>> waiting = new ArrayList<>();
            f.ready().forEach(r -> waiting.add(entry(r.name(), r.size(), r.modified(), "ready: the next cycle takes it")));
            f.waiting().forEach(w -> waiting.add(entry(w.name(), w.size(), w.modified(), w.why())));
            f.refused().forEach(r -> waiting.add(entry(r.file().getFileName().toString(), -1, null, "refused at the next cycle: " + r.reason())));
            out.put("waiting", waiting);
            out.put("markersWithoutFile", f.orphanMarkers());
            out.put("readyAll", f.readyAll() != null);
            Outbox ob = new Outbox(root, clock, zone);
            List<Path> failed = ob.failedCopies();
            out.put("failed", failed.subList(Math.max(0, failed.size() - 50), failed.size()).reversed().stream().map(ob::describeFailed).toList());
            out.put("ledger", Ledger.tail(root.resolve("ledger"), 20));
        } catch (IOException e) {
            out.put("error", "the inbox's folders cannot be read: " + e.getMessage());
        }
        List<Cycle.Report> cycles;
        synchronized (history) {
            cycles = List.copyOf(history);
        }
        out.put("cycles", cycles);
        // the Admin screen's board (Waiting, Loading, Last cycles, failures, duplicates, rules, settings): every figure in words, from here
        new InboxStatus(settings, node, clock, zone, packs).addTo(out, started(), next, current, cycles);
        return out;
    }

    /**
     * A report of a handled file, for the Admin screen's links: {@code <file>.loaded.json}, {@code <file>.failed.json}, or a loader's
     * {@code load-<n>.summary.json} / {@code load-<n>.rejects.jsonl} (the first 500 lines), under {@code outbox/} or {@code failed/} only.
     * Refuses any other path (no {@code ..}, no data file, nothing outside those folders).
     */
    public Object report(String path) throws IOException {
        if (path == null || path.isBlank() || path.contains("..") || path.contains("\\") || path.startsWith("/")) {
            throw new IllegalArgumentException("give a report's path under outbox/ or failed/ as the status names it");
        }
        Path root = Path.of(settings.dir()).toAbsolutePath().normalize();
        Path p = root.resolve(path).normalize();
        String name = p.getFileName().toString();
        boolean json = name.endsWith(".loaded.json") || name.endsWith(".failed.json") || name.endsWith(".summary.json") || name.equals(Cycle.Plan.FILE);
        boolean rejects = name.startsWith(Recovery.LOAD) && name.endsWith(".rejects.jsonl");
        if (!(p.startsWith(root.resolve("outbox")) || p.startsWith(root.resolve("failed"))) || !(json || rejects) || name.startsWith(".")) {
            throw new IllegalArgumentException(path + " is not a report of the inbox (a .loaded.json, .failed.json, .summary.json or .rejects.jsonl "
                    + "under outbox/ or failed/)");
        }
        if (!java.nio.file.Files.isRegularFile(p, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new java.nio.file.NoSuchFileException("no report at " + path + " (the outbox keeps " + settings.keepOutboxDays() + " days)");
        }
        if (json) {
            return JSON.readTree(p.toFile());
        }
        List<JsonNode> lines = new ArrayList<>();
        try (var r = java.nio.file.Files.newBufferedReader(p, java.nio.charset.StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null && lines.size() < 500) {
                if (!line.isBlank()) {
                    try {
                        lines.add(JSON.readTree(line));
                    } catch (IOException e) {
                        lines.add(JSON.getNodeFactory().textNode(line));
                    }
                }
            }
        }
        return lines;
    }

    private static Map<String, Object> entry(String name, long size, Instant modified, String state) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("file", name);
        m.put("size", size < 0 ? null : size);
        m.put("modified", modified == null ? null : modified.toString());
        m.put("state", state);
        return m;
    }
}
