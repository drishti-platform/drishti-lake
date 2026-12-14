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

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.io.read.Problems;
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.read.LakeHealth;
import com.ash.drishtiplatform.lake.read.LakeReader;
import com.ash.drishtiplatform.lake.read.ReadProblems;
import com.ash.drishtiplatform.lake.read.TableIdentity;
import com.ash.drishtiplatform.lake.read.TableReader;
import com.ash.drishtiplatform.lake.read.TableShape;
import com.ash.drishtiplatform.lake.read.TableSnapshot;
import com.ash.drishtiplatform.lake.rowstore.SegmentLog;
import com.ash.drishtiplatform.lake.rowstore.Snapshot;
import com.ash.drishtiplatform.lake.spi.AsOf;
import com.ash.drishtiplatform.lake.spi.TableCommit;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableVersion;
import java.io.IOException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The read API over one domain of a PostgreSQL lake: the tables of the domain are those the schema's log lists, each version is a snapshot
 * of the table's log ({@link SegmentLog}), and a snapshot reads exactly the segments that version lists ({@link PgSnapshot}). Reads use a
 * connection pool of their own ({@link PgConnect#sibling}), so a long scan never waits for a load's connections nor holds one. A table not in
 * the layout (written by another engine) is not read here: the shaped read is of files in Delta, Iceberg and JSON Lines.
 */
final class PgLakeReader implements LakeReader {

    final PgConnect connect;
    final PostgresStore store;
    final String root;
    final String domain;
    final Map<String, String> names;
    final Problems problems;
    private final Map<String, Table> tables = new ConcurrentHashMap<>();

    PgLakeReader(PostgresStore store, PgConnect connect, LakeRuntime runtime, LakeAddress address) {
        this.store = store;
        this.connect = connect;
        this.root = address.root();
        this.domain = address.domain();
        this.names = address.tableNames();
        this.problems = new Problems(connect.describe(), Problems::describe);
    }

    /** The table's own name under the domain ({@code table.<name>} names another). */
    String stored(String name) {
        return names.getOrDefault(name, name);
    }

    TableRef ref(String name) {
        return new TableRef(root, domain, stored(name));
    }

    @Override
    public String format() {
        return PostgresStore.FORMAT;
    }

    @Override
    public List<String> tables() throws IOException {
        List<String> out = new ArrayList<>(PgLogBackend.tables(connect, domain));
        if (!names.isEmpty()) {
            List<String> named = new ArrayList<>();
            names.forEach((name, table) -> {
                if (out.contains(table)) {
                    named.add(name);
                }
            });
            out.clear();
            out.addAll(named);
        }
        out.sort(null);
        return out;
    }

    @Override
    public List<String> newTables(Set<String> known) throws IOException {
        List<String> out = new ArrayList<>();
        for (String t : tables()) {
            if (!known.contains(t)) {
                out.add(t);
            }
        }
        return out;
    }

    @Override
    public TableReader table(String name) {
        return tables.computeIfAbsent(name, Table::new);
    }

    @Override
    public TableReader foreign(String name, TableShape shape) {
        throw new UnsupportedOperationException("a postgres lake reads the tables it wrote (its layout); a table another engine wrote is read as files: "
                + "name it in a Delta, Iceberg or files lake (" + name + ")");
    }

    @Override
    public LakeHealth health(Instant now) {
        boolean there;
        try (PgConnect.Lease l = connect.lease(); Statement s = l.get().createStatement()) {
            s.execute("SELECT 1");
            there = true;
        } catch (Exception e) {
            there = false;
        }
        return new LakeHealth(there, false, connect.describe(), "postgresql", List.of());
    }

    @Override
    public ReadProblems problems() {
        return problems;
    }

    @Override
    public void refresh() {
        tables.values().forEach(Table::forget);
    }

    @Override
    public void purge() {
        refresh();
    }

    @Override
    public void purge(LocalDate date) {
        refresh();
    }

    @Override
    public void close() {
        refresh();                                            // the pool is the store's, shared by every reader: it is not closed here
    }

    /** One table: its snapshots per version (the newest four). */
    final class Table implements TableReader {
        private final String name;
        private final LinkedHashMap<Long, PgSnapshot> kept = new LinkedHashMap<>();
        private TableIdentity identity;

        Table(String name) {
            this.name = name;
        }

        synchronized void forget() {
            kept.clear();
            identity = null;
        }

        @Override
        public String name() {
            return name;
        }

        /** {@code postgres:<table>@<when its first commit was made>}: the same from any replica or reopen, and different for a table dropped and made again. */
        @Override
        public synchronized TableIdentity identity() throws IOException {
            if (identity == null) {
                TableRef ref = ref(name);
                long first = store.log(ref).origin();                 // the time of the table's first entry: kept by a checkpoint
                String where = ref.location();
                if (first < 0) {                                      // not committed yet: nothing to keep, the first commit gives the identity
                    return new TableIdentity("location", connect.settings().url() + "/" + connect.schema() + ":" + where, where);
                }
                identity = new TableIdentity(PostgresStore.FORMAT, PgNames.key(ref) + "@" + first, where);
            }
            return identity;
        }

        /** What reading the log found: a version, no table, or the reason the asked version is refused (thrown outside the read, as the other stores do). */
        private record Found(Snapshot snap, String refusal) {}

        @Override
        public Optional<TableSnapshot> snapshot(AsOf asOf) throws IOException {
            TableRef ref = ref(name);
            Found found = problems.read(name, null, -1, () -> {
                SegmentLog log = store.log(ref);
                if (log.head() < 0) {
                    return new Found(null, null);
                }
                if (asOf.latest()) {
                    return new Found(log.latest(), null);
                }
                long swept = log.sweptThrough();
                TableVersion at = asOf.resolve(log.versions());
                if (asOf.version() != null && asOf.version() >= 0 && asOf.version() < swept) {
                    return new Found(null, ref.location() + ": version " + asOf.version() + " is no longer held: the sweep removed its rows (time travel reaches back the retention)");
                }
                if (at == null && asOf.time() != null) {
                    return swept > 0 ? new Found(null, ref.location() + ": no version at or before " + asOf.time() + " is held any more: the sweep removed its rows")
                            : new Found(null, null);                      // a time before the first commit: no table then
                }
                if (at == null) {
                    return new Found(null, asOf.missing(ref.location()));
                }
                return new Found(log.snapshot(at.version()), null);
            });
            if (found.refusal() != null) {
                throw new IOException(found.refusal());
            }
            if (found.snap() == null) {
                return Optional.empty();
            }
            Snapshot snap = found.snap();
            PgSnapshot s;
            synchronized (this) {
                s = kept.get(snap.version());
                if (s == null) {
                    s = new PgSnapshot(PgLakeReader.this, name, ref, snap, store.columnsOf(snap));
                    kept.put(snap.version(), s);
                    while (kept.size() > 4) {
                        kept.remove(kept.keySet().iterator().next());
                    }
                }
            }
            if (asOf.latest()) {
                problems.version(name, snap.version());
            }
            return Optional.of(s);
        }
    }
}
