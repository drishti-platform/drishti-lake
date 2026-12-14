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
package com.ash.drishtiplatform.lake.aerospike;

import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.Snapshot;
import com.ash.drishtiplatform.lake.spi.LoadRow;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * What the Aerospike container tests share: a domain of their own (so their sets are theirs) in the one Aerospike server of the run, a store
 * and a connector to it, a loader's row, a load driven through the store's writer as the loader drives it (open, begin, files, commit), and a
 * read of the live rows straight from the records (the reader is a later slice). It is test code only.
 */
final class AsFixture implements AutoCloseable {

    static final LakeRuntime RUNTIME = LakeRuntime.builder().build();
    static final String ROOT = "aerospike://test/lake";

    final String domain;
    final AsConnect connect;
    final AerospikeStore store;

    AsFixture(String name) {
        this(name, Map.of());
    }

    AsFixture(String name, Map<String, String> more) {
        this.domain = "t" + Long.toString(System.nanoTime(), 36) + name.toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9]", "");
        this.connect = connect(more);
        this.store = AerospikeStore.createForTest(connect, Duration.ZERO);
    }

    static AsConnect connect(Map<String, String> more) {
        DbContainers.Endpoint e = DbContainers.aerospike();
        Map<String, String> given = new java.util.HashMap<>(Map.of("hosts", e.host() + ":" + e.port(), "namespace", DbContainers.AEROSPIKE_NAMESPACE));
        given.putAll(more);
        AsConnect connect = AsConnect.of(AsConnect.settings(given, k -> null), k -> null);
        long until = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
        while (true) {                       // a fresh server answers "node not yet fully initialized" for a moment after its log says ready
            try {
                connect.client();
                return connect;
            } catch (com.aerospike.client.AerospikeException.Connection refused) {
                if (System.nanoTime() > until) {
                    throw refused;
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw refused;
                }
            }
        }
    }

    /** Another store on the same cluster, as another process's loader would have. */
    AerospikeStore another() {
        return AerospikeStore.createForTest(connect(Map.of()), Duration.ZERO);
    }

    TableRef table(String name) {
        return new TableRef(ROOT, domain, name);
    }

    static WriteSpec spec(String table, boolean appends, String batch, Map<String, String> slice, List<String> partition, List<String> promoted,
            List<String> vectors, String domain, String... loadIds) {
        return new WriteSpec(RUNTIME, "aerospike", ROOT + "/" + domain + "/" + table, ROOT, domain, table, Map.of(), Map.of(), Map.of(), appends, batch, slice,
                partition, promoted, vectors, List.of("id"), true, true, List.of(loadIds),
                new WriteSpec.FileLayout("auto", 0, "auto", false, false));
    }

    WriteSpec spec(String table, boolean appends, String... loadIds) {
        return spec(table, appends, null, Map.of(), List.of(), List.of(), List.of(), domain, loadIds);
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
    static long load(AerospikeStore store, WriteSpec spec, LocalDate date, Row... rows) throws Exception {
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

    // ---- reading the records (the reader of a later slice is not here yet): the rows of the segments the log lists

    /** The ids a reader of the table's latest version reads: the rows of its live segments only, the newest copy winning, as {@code id@load}, sorted. */
    List<String> read(TableRef t) throws Exception {
        return readAt(t, store.log(t).latest());
    }

    List<String> readAt(TableRef t, Snapshot snap) throws Exception {
        TreeMap<String, String> newest = new TreeMap<>();
        int loadAt = new ArrayList<>(snap.columns().keySet()).indexOf("_load_id");
        for (Segment seg : snap.all()) {                       // in the snapshot's order: the newest copy of an id is the last
            for (Record r : records(t, seg.id())) {
                String id = r.getString("c0");
                newest.put(id, id + "@" + (loadAt < 0 || r.getString(AsNames.bin(loadAt)) == null ? "" : r.getString(AsNames.bin(loadAt))));
            }
        }
        return new ArrayList<>(newest.values());
    }

    /** Every record of a segment, in row order, found through its directory records. */
    List<Record> records(TableRef t, String segment) {
        List<Record> out = new ArrayList<>();
        String set = AsNames.set(t);
        for (AsSegmentStore.Directory d : AsSegmentStore.directory(connect.client(), connect.namespace(), set, segment)) {
            for (int j = 0; j < d.ids().size(); j++) {
                Record r = connect.client().get(null, new Key(connect.namespace(), set, AsNames.row(segment, d.first() + j)));
                if (r != null) {
                    out.add(r);
                }
            }
        }
        return out;
    }

    /** The number of records of a segment that are in the namespace. */
    long present(TableRef t, String segment) {
        return records(t, segment).size();
    }

    @Override
    public void close() {
        connect.close();
    }
}
