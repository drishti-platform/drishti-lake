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
import com.ash.drishtiplatform.lake.spi.LoadRow;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * What the PostgreSQL container tests share: a schema of their own in the one PostgreSQL server of the run, a store and a connector to it,
 * a loader's row, and a load driven through the store's writer as the loader drives it (open, begin, files, commit). It is test code only.
 */
final class PgFixture implements AutoCloseable {

    static final LakeRuntime RUNTIME = LakeRuntime.builder().build();
    static final String ROOT = "postgres://test/lake";

    final String schema;
    final PgConnect connect;
    final PostgresStore store;

    PgFixture(String name) {
        this.schema = DbContainers.uniqueName(name);
        this.connect = connect(schema);
        this.store = PostgresStore.createForTest(connect, java.time.Duration.ZERO);
    }

    static PgConnect connect(String schema) {
        PgConnect.Settings s = PgConnect.settings(Map.of("url", DbContainers.postgresJdbcUrl(), "user", DbContainers.PG_USER, "schema", schema,
                "password-env", "PG_TEST_PASSWORD"), k -> k.equals("PG_TEST_PASSWORD") ? DbContainers.PG_PASSWORD : null);
        return PgConnect.of(s, k -> null);
    }

    /** Another store on the same database and schema, as another process's loader would have. */
    PostgresStore another() {
        return PostgresStore.createForTest(connect(schema), java.time.Duration.ZERO);
    }

    TableRef table(String name) {
        return new TableRef(ROOT, "risk", name);
    }

    static WriteSpec spec(String table, boolean appends, String batch, Map<String, String> slice, List<String> partition, List<String> promoted,
            List<String> vectors, String... loadIds) {
        return new WriteSpec(RUNTIME, "postgres", ROOT + "/risk/" + table, ROOT, "risk", table, Map.of(), Map.of(), Map.of(), appends, batch, slice,
                partition, promoted, vectors, List.of("id"), true, true, List.of(loadIds),
                new WriteSpec.FileLayout("auto", 0, "auto", false, false));
    }

    static WriteSpec spec(String table, boolean appends, String... loadIds) {
        return spec(table, appends, null, Map.of(), List.of(), List.of(), List.of(), loadIds);
    }

    /** A loader's row. */
    static Row row(String id, String load) {
        return new Row(id, load);
    }

    static final class Row implements LoadRow {
        final String id;
        final String load;
        String[] partition = new String[0];
        Object[] promoted = new Object[0];
        double[] vector;
        int pad;

        Row(String id, String load) {
            this.id = id;
            this.load = load;
        }

        Row part(String... p) {
            this.partition = p;
            return this;
        }

        Row promoted(Object... p) {
            this.promoted = p;
            return this;
        }

        /** A document of about {@code bytes} bytes. */
        Row pad(int bytes) {
            this.pad = bytes;
            return this;
        }

        Row vector(double... v) {
            this.vector = v;
            return this;
        }

        @Override
        public byte[] id() {
            return id.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] doc() {
            return ("{\"id\":\"" + id + "\"" + (pad > 0 ? ",\"pad\":\"" + "x".repeat(pad) + "\"" : "") + "}").getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] key() {
            return id();
        }

        @Override
        public byte tag(int i) {
            Object o = promoted[i];
            return o == null ? NULL : o instanceof Number ? NUM : o instanceof List<?> ? JSON : STR;
        }

        @Override
        public double num(int i) {
            return ((Number) promoted[i]).doubleValue();
        }

        @Override
        public byte[] numText(int i) {
            return String.valueOf(promoted[i]).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] text(int i) {
            Object o = promoted[i];
            if (o instanceof List<?> l) {
                StringBuilder b = new StringBuilder("[");
                for (int k = 0; k < l.size(); k++) {
                    b.append(k == 0 ? "" : ",").append('"').append(l.get(k)).append('"');
                }
                return b.append(']').toString().getBytes(StandardCharsets.UTF_8);
            }
            return String.valueOf(o).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String partition(int j) {
            return partition[j];
        }

        @Override
        public double[] vector(int k) {
            return vector;
        }

        @Override
        public byte[] loadId() {
            return load == null ? null : load.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public byte[] sourceFile() {
            return "file.jsonl".getBytes(StandardCharsets.UTF_8);
        }
    }

    /**
     * Loads {@code rows} into one date as the loader does: open with the load's columns, begin the date, one file of the rows (split by
     * partition values), commit. Returns the version committed (-1: nothing).
     */
    static long load(PostgresStore store, WriteSpec spec, LocalDate date, Row... rows) throws Exception {
        try (TableWriter w = store.writer(spec)) {
            return loadWith(w, spec, date, rows);
        }
    }

    static long loadWith(TableWriter w, WriteSpec spec, LocalDate date, Row... rows) throws Exception {
        int p = spec.promoted().size();
        boolean[] numeric = new boolean[p];
        boolean[] seen = new boolean[p];
        boolean[] list = new boolean[p];
        for (Row r : rows) {
            for (int i = 0; i < p; i++) {
                if (i < r.promoted.length && r.promoted[i] != null) {
                    seen[i] = true;
                    numeric[i] = r.promoted[i] instanceof Number;
                    list[i] = r.promoted[i] instanceof List<?>;
                }
            }
        }
        w.open(new TableWriter.LoadColumns(spec.promoted(), numeric, seen, list));
        w.begin(date);
        return w.commit(date, write(w, date, rows));
    }

    /** Writes {@code rows} as files (one per run of equal partition values), not committed. */
    static List<TableWriter.WrittenFile> write(TableWriter w, LocalDate date, Row... rows) throws Exception {
        List<TableWriter.WrittenFile> files = new ArrayList<>();
        TableWriter.FileOut out = null;
        String[] at = null;
        for (Row r : rows) {
            if (out != null && !java.util.Arrays.equals(at, r.partition)) {
                files.add(out.finish());
                out = null;
            }
            if (out == null) {
                at = r.partition;
                out = w.newFile(date, at, date + "-" + files.size());
            }
            out.write(r);
        }
        if (out != null) {
            files.add(out.finish());
        }
        return files;
    }

    // ---- reading by SQL (the reader of S2b is not here yet): the rows of the segments the log lists

    /** The ids a reader of the table's latest version reads: the rows of its live segments only, the newest copy winning, sorted. */
    List<String> read(PostgresStore s, TableRef t) throws Exception {
        return readAt(s, t, s.log(t).latest());
    }

    List<String> readAt(PostgresStore s, TableRef t, com.ash.drishtiplatform.lake.rowstore.Snapshot snap) throws Exception {
        java.util.TreeMap<String, String> newest = new java.util.TreeMap<>();
        for (com.ash.drishtiplatform.lake.rowstore.Segment seg : snap.all()) {          // in the snapshot's order: the newest copy of an id is the last
            for (String r : sql("SELECT id || '@' || coalesce(\"_load_id\", '') FROM " + PgNames.q(schema, PgNames.relation(t)) + " WHERE business_date = '"
                    + seg.date() + "' AND _segment = '" + seg.id() + "' ORDER BY _row")) {
                newest.put(r.substring(0, r.indexOf('@')), r);
            }
        }
        return new ArrayList<>(newest.values());
    }

    /** One text column of a query, as text. */
    List<String> sql(String query) throws SQLException {
        try (Connection c = DriverManager.getConnection(DbContainers.postgresJdbcUrl(), DbContainers.PG_USER, DbContainers.PG_PASSWORD);
                Statement s = c.createStatement(); ResultSet r = s.executeQuery(query)) {
            List<String> out = new ArrayList<>();
            while (r.next()) {
                out.add(r.getString(1));
            }
            return out;
        }
    }

    long count(String relation) throws SQLException {
        return Long.parseLong(sql("SELECT count(*) FROM " + PgNames.q(schema, relation)).get(0));
    }

    @Override
    public void close() {
        try (Connection c = DriverManager.getConnection(DbContainers.postgresJdbcUrl(), DbContainers.PG_USER, DbContainers.PG_PASSWORD);
                Statement s = c.createStatement()) {
            s.execute("DROP SCHEMA IF EXISTS " + PgNames.q(schema) + " CASCADE");
        } catch (SQLException e) {
            throw new IllegalStateException("the test schema " + schema + " was not dropped: " + e.getMessage(), e);
        }
        connect.close();
    }
}
