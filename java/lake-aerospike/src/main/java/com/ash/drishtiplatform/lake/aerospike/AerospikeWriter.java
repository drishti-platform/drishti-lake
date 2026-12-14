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
 * The loader's writer into an Aerospike table. Each segment is an {@link AsSegment}: its records are written (and committed there) before the
 * commit lists them in the log, so a reader follows the log and reads only the segments a version lists. A new table's columns are this load's
 * (as Delta makes them); an existing table keeps its columns and gains the ones the load brings, at the end (the bins are positional). A
 * replace of an append-only table is refused ({@link TableProperties#refuseReplace}). {@code base} is the log's head when the writer was
 * made: a replace of a date another writer changed since commits nothing and throws {@link LostReplace}, and the segments this load wrote
 * are dropped. The files go to the log in the order the loader gives them, which is the order a reader meets them in (the newest copy of an
 * id wins).
 */
final class AerospikeWriter implements TableWriter {

    private final AerospikeStore store;
    private final AsConnect connect;
    private final WriteSpec spec;
    private final TableRef table;
    private final String set;
    private final String key;
    private final SegmentLog log;
    private final long base;
    private final List<String> leftOut = new ArrayList<>();
    private final List<AsSegment> open = new CopyOnWriteArrayList<>();
    private Columns columns;
    /** Per column after the first three: 'p' partition, 'c' promoted, 'v' vector, 'l' load id, 's' source file, 0 none; and its index. */
    private char[] kind;
    private int[] index;

    AerospikeWriter(AerospikeStore store, AsConnect connect, WriteSpec spec) throws IOException {
        this.store = store;
        this.connect = connect;
        this.spec = spec;
        this.table = new TableRef(spec.root(), spec.domain(), spec.table());
        this.set = AsNames.set(table);
        this.key = AsNames.key(table);
        this.log = store.log(table);
        this.base = log.head();                              // the load's base: a replace of a date committed since is lost (TableWriter)
    }

    @Override
    public void open(LoadColumns c) throws IOException {
        List<Column> wanted = new ArrayList<>(AerospikeStore.BASE.all());
        spec.partition().forEach(p -> wanted.add(new Column(p, ColumnType.STRING)));
        for (int i = 0; i < c.promoted().size(); i++) {
            wanted.add(new Column(c.promoted().get(i), c.list()[i] ? ColumnType.STRING_LIST : c.numeric()[i] ? ColumnType.DOUBLE : ColumnType.STRING));
        }
        ColumnType vector = spec.layout().float32Vectors() ? ColumnType.FLOAT_LIST : ColumnType.DOUBLE_LIST;
        spec.vectors().forEach(v -> wanted.add(new Column(v, vector)));
        if (spec.loadColumns()) {
            wanted.add(new Column(AerospikeStore.LOAD_ID, ColumnType.STRING));
            wanted.add(new Column(AerospikeStore.SOURCE_FILE, ColumnType.STRING));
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
            for (Column w : wanted) {                        // a column the load sends that the table lacks is added at the end; earlier rows read it as null
                if (before.indexOf(w.name()) < 0) {
                    cols.add(w);
                }
            }
            columns = Columns.of(cols);
        }
        // the columns are bins by position. A table that exists gets this load's new columns reserved in the log before the first row, so a
        // writer adding other columns at the same time gets other positions; the positions are the log's columns as they stand. A new table
        // has no entry to put them in without making a version of its own: its first commit places them, and a commit that finds another
        // writer placed other columns first fails before anything is listed (SegmentLog#commitPositional).
        if (before != null) {
            Map<String, String> wantedTypes = new LinkedHashMap<>();
            columns.all().forEach(col -> wantedTypes.put(col.name(), col.type().name()));
            List<Column> placed = new ArrayList<>();
            log.ensureColumns(wantedTypes, spec.properties()).forEach((n, t) -> placed.add(new Column(n, ColumnType.valueOf(t))));
            columns = Columns.of(placed);
        }
        kind = new char[columns.size()];
        index = new int[columns.size()];
        for (int i = 3; i < columns.size(); i++) {
            String n = columns.get(i).name();
            kind[i] = n.equals(AerospikeStore.LOAD_ID) ? 'l' : n.equals(AerospikeStore.SOURCE_FILE) ? 's' : 0;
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
    public void begin(LocalDate date) {
        // nothing to prepare: a segment's records and registry entry are written as the file is
    }

    private static String text(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    @Override
    public FileOut newFile(LocalDate date, String[] partitionValues, String name) throws IOException {
        SegmentPlan.Tally tally = new SegmentPlan.Tally(date, partitionValues);
        AsSegment seg = new AsSegment(connect, set, key, tally);
        open.add(seg);
        List<String> partitionNames = spec.partition();
        return new FileOut() {
            @Override
            public void write(LoadRow row) throws IOException {
                Object[] cells = new Object[columns.size()];
                String id = text(row.id());
                cells[0] = id;
                cells[2] = text(row.doc());
                Map<String, String> slice = new LinkedHashMap<>();
                for (int i = 3; i < columns.size(); i++) {
                    Column c = columns.get(i);
                    int k = index[i];
                    switch (kind[i]) {
                        case 'p' -> {
                            String v = row.partition(k);
                            if (v != null && !v.isEmpty()) {
                                cells[i] = v;
                                slice.put(partitionNames.get(k), v);   // the segment's slice: what every row of it has in common
                            }
                        }
                        case 'v' -> {
                            double[] v = row.vector(k);
                            if (v != null) {
                                List<Double> l = new ArrayList<>(v.length);
                                boolean f32 = c.type() == ColumnType.FLOAT_LIST;      // the table's own element type (an append keeps it)
                                for (double d : v) {
                                    l.add(Double.isNaN(d) ? null : f32 ? (double) (float) d : d);      // a null element is NaN in memory; a float32 vector is stored as the float it is, read back widened
                                }
                                cells[i] = l;
                            }
                        }
                        case 'l' -> cells[i] = text(row.loadId());
                        case 's' -> cells[i] = text(row.sourceFile());
                        case 'c' -> cells[i] = switch (c.type()) {
                            case DOUBLE -> PromotedValues.number(row, k);
                            case STRING_LIST -> PromotedValues.list(row, k);
                            default -> PromotedValues.text(row, k);
                        };
                        default -> {
                            // a column of the table this load does not bring: no value
                        }
                    }
                }
                seg.row(id, cells, text(row.loadId()), slice);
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
            version = log.commitPositional(c);
        } catch (LostReplace | SegmentLog.ColumnsMoved e) {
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
        for (AsSegment s : open) {
            s.abort();                                       // a load that stopped: its open segments are given up
        }
        open.clear();
    }
}
