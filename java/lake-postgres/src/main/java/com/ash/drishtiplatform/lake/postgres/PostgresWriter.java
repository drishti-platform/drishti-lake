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

import com.ash.drishtiplatform.lake.rows.PromotedValues;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.SegmentLog;
import com.ash.drishtiplatform.lake.rowstore.SegmentPlan;
import com.ash.drishtiplatform.lake.spi.Column;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.LoadRow;
import com.ash.drishtiplatform.lake.spi.TableProperties;
import com.ash.drishtiplatform.lake.spi.TableRef;
import com.ash.drishtiplatform.lake.spi.TableWriter;
import com.ash.drishtiplatform.lake.spi.WriteSpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The loader's writer into a PostgreSQL table. Each segment is a {@link PgCopySegment}: its rows are copied into the table (committed there)
 * before the commit lists them in the log, so a reader follows the log and reads only the segments a version lists. A new table's columns
 * are this load's (as Delta makes them); an existing table keeps its columns and gains the ones the load brings. A replace of an
 * append-only table is refused ({@link TableProperties#refuseReplace}). {@code base} is the log's head when the writer was made: a replace
 * of a date another writer changed since commits nothing and throws {@link LostReplace}, and the segments this load wrote are dropped.
 * The files go to the log in the order the loader gives them, which is the order a reader meets them in (the newest copy of an id wins).
 */
final class PostgresWriter implements TableWriter {

    private final PostgresStore store;
    private final PgConnect connect;
    private final WriteSpec spec;
    private final TableRef table;
    private final String relation;
    private final String key;
    private final SegmentLog log;
    private final long base;
    private final List<String> leftOut = new ArrayList<>();
    private final List<PgCopySegment> open = new CopyOnWriteArrayList<>();
    private Columns columns;
    /** Per column after the first three: 'p' partition, 'c' promoted, 'v' vector, 'l' load id, 's' source file, 0 none; and its index. */
    private char[] kind;
    private int[] index;
    private List<String> copyColumns;

    PostgresWriter(PostgresStore store, PgConnect connect, WriteSpec spec) throws IOException {
        this.store = store;
        this.connect = connect;
        this.spec = spec;
        this.table = new TableRef(spec.root(), spec.domain(), spec.table());
        this.relation = PgNames.relation(table);
        this.key = PgNames.key(table);
        this.log = store.log(table);
        this.base = log.head();                              // the load's base: a replace of a date committed since is lost (TableWriter)
    }

    @Override
    public void open(LoadColumns c) throws IOException {
        PgLogBackend.ensureInfrastructure(connect);
        List<Column> wanted = new ArrayList<>(PostgresStore.BASE.all());
        spec.partition().forEach(p -> wanted.add(new Column(p, ColumnType.STRING)));
        for (int i = 0; i < c.promoted().size(); i++) {
            wanted.add(new Column(c.promoted().get(i), c.list()[i] ? ColumnType.STRING_LIST : c.numeric()[i] ? ColumnType.DOUBLE : ColumnType.STRING));
        }
        ColumnType vector = spec.layout().float32Vectors() ? ColumnType.FLOAT_LIST : ColumnType.DOUBLE_LIST;
        spec.vectors().forEach(v -> wanted.add(new Column(v, vector)));
        if (spec.loadColumns()) {
            wanted.add(new Column(PostgresStore.LOAD_ID, ColumnType.STRING));
            wanted.add(new Column(PostgresStore.SOURCE_FILE, ColumnType.STRING));
        }
        Columns before = store.columnsOf(log.latest());
        if (before == null) {
            columns = Columns.of(wanted);
        } else {
            TableProperties.refuseReplace(log.latest().properties(), spec);
            List<Column> cols = new ArrayList<>(before.all());
            List<String> newParts = spec.partition().stream().filter(p -> before.indexOf(p) < 0).toList();
            if (!newParts.isEmpty()) {
                throw new IllegalStateException(spec.table() + " has no partition column " + String.join(", ", newParts) + ": give the table's "
                        + "partition-by, or write a new table");
            }
            for (Column w : wanted) {                        // a column the load sends that the table lacks is added; earlier rows read it as null
                if (before.indexOf(w.name()) < 0) {
                    cols.add(w);
                }
            }
            columns = Columns.of(cols);
        }
        PgTables.ensureTable(connect, relation, columns.all());
        kind = new char[columns.size()];
        index = new int[columns.size()];
        copyColumns = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++) {
            copyColumns.add(columns.get(i).name());
        }
        for (int i = 3; i < columns.size(); i++) {
            String n = columns.get(i).name();
            kind[i] = n.equals(PostgresStore.LOAD_ID) ? 'l' : n.equals(PostgresStore.SOURCE_FILE) ? 's' : 0;
            find(n, spec.partition(), 'p', i);
            find(n, spec.vectors(), 'v', i);
            find(n, spec.promoted(), 'c', i);
        }
    }

    private void find(String name, List<String> in, char k, int i) {
        int at = in.indexOf(name);
        if (kind[i] == 0 && at >= 0) {
            kind[i] = k;
            index[i] = at;
        }
    }

    @Override
    public void begin(LocalDate date) throws IOException {
        PgTables.ensurePartition(connect, relation, date);
    }

    @Override
    public FileOut newFile(LocalDate date, String[] partitionValues, String name) throws IOException {
        SegmentPlan.Tally tally = new SegmentPlan.Tally(date, partitionValues);
        PgCopySegment seg = new PgCopySegment(connect, key, relation, copyColumns, tally);
        open.add(seg);
        List<String> partitionNames = spec.partition();
        return new FileOut() {
            @Override
            public void write(LoadRow row) throws IOException {
                refuseNul(row);                                  // before a byte of the row is sent: the segment stays whole
                seg.startRow();
                seg.text(row.id());
                seg.date(date);
                seg.text(row.doc());
                Map<String, String> slice = new LinkedHashMap<>();
                for (int i = 3; i < columns.size(); i++) {
                    Column c = columns.get(i);
                    int k = index[i];
                    switch (kind[i]) {
                        case 'p' -> {
                            String v = row.partition(k);
                            if (v == null || v.isEmpty()) {
                                seg.nul();
                            } else {
                                seg.text(v);
                                slice.put(partitionNames.get(k), v);   // the segment's slice: what every row of it has in common
                            }
                        }
                        case 'v' -> seg.vector(row.vector(k), c.type() == ColumnType.FLOAT_LIST);
                        case 'l' -> seg.text(row.loadId());
                        case 's' -> seg.text(row.sourceFile());
                        case 'c' -> {
                            switch (c.type()) {
                                case DOUBLE -> seg.float8(PromotedValues.number(row, k));
                                case STRING_LIST -> seg.textArray(PromotedValues.list(row, k));
                                default -> seg.text(PromotedValues.text(row, k));
                            }
                        }
                        default -> seg.nul();
                    }
                }
                byte[] load = row.loadId();
                seg.endRow(load == null ? null : new String(load, StandardCharsets.UTF_8), slice);
            }

            @Override
            public long length() {
                return seg.length();
            }

            @Override
            public WrittenFile finish() throws IOException {
                Segment s = seg.finish();
                open.remove(seg);
                return new WrittenFile(seg.path(), s.rows(), s.bytes(), s, partitionValues, List.of(), List.of());
            }
        };
    }

    /** PostgreSQL text cannot hold a 0x00 byte: such a row is refused, naming it, before any of it is written. */
    private void refuseNul(LoadRow row) {
        boolean bad = nul(row.id()) || nul(row.doc()) || nul(row.loadId()) || nul(row.sourceFile());
        for (int j = 0; !bad && j < spec.partition().size(); j++) {
            String v = row.partition(j);
            bad = v != null && v.indexOf('\0') >= 0;
        }
        for (int i = 0; !bad && i < spec.promoted().size(); i++) {
            byte tag = row.tag(i);
            bad = (tag == LoadRow.STR || tag == LoadRow.JSON) && nul(row.text(i));
        }
        if (bad) {
            throw new IllegalArgumentException("row " + new String(row.id(), StandardCharsets.UTF_8).replace('\0', '?') + " holds a 0x00 byte in a text value, "
                    + "which PostgreSQL cannot store; the row was not written");
        }
    }

    private static boolean nul(byte[] b) {
        if (b != null) {
            for (byte x : b) {
                if (x == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public long commit(LocalDate date, List<WrittenFile> files) throws IOException {
        List<Segment> segments = SegmentPlan.segments(files);
        boolean append = spec.appends();
        Map<String, String> columnTypes = new LinkedHashMap<>();
        columns.all().forEach(c -> columnTypes.put(c.name(), c.type().name()));
        SegmentLog.Commit c = new SegmentLog.Commit(append ? "append" : "replace", date, spec.loadIds(), spec.batchId(), segments, spec.slice(),
                !append && spec.partitionsOnly(), base, columnTypes, spec.properties());
        long version;
        try {
            version = log.commit(c);
        } catch (LostReplace e) {
            drop(segments);                                  // nothing was committed: the rows are not listed
            throw e;
        }
        // any other failure (an IOException whose answer was lost) may have committed the entry: the rows stay, and if the entry is not there
        // the sweep removes them as an abandoned load's
        if (version < 0) {
            drop(segments);                                  // nothing to list: nothing to add, or the batch was committed already
        }
        return version;
    }

    private void drop(List<Segment> segments) throws IOException {
        for (Segment s : segments) {
            store.segmentStore(table).drop(s);
        }
    }

    @Override
    public boolean appended(LocalDate date) throws IOException {
        return log.appended(date, spec.batchId());
    }

    @Override
    public Map<String, String> columnTypes() {
        Map<String, String> out = new LinkedHashMap<>();
        for (Column c : columns.all()) {
            out.put(c.name(), switch (c.type()) {
                case DOUBLE -> "double";
                case DATE -> "date";
                case STRING_LIST -> "list";
                case DOUBLE_LIST, FLOAT_LIST -> "vector";
                default -> "string";
            });
        }
        return out;
    }

    @Override
    public List<String> leftOut() {
        return leftOut;
    }

    @Override
    public void close() {
        for (PgCopySegment s : open) {
            s.abort();                                       // a load that stopped: its open segments are given up
        }
        open.clear();
    }
}
