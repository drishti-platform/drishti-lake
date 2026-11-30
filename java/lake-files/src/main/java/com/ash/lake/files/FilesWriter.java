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
package com.ash.lake.files;

import com.ash.lake.rows.PromotedValues;
import com.ash.lake.spi.Column;
import com.ash.lake.spi.ColumnType;
import com.ash.lake.spi.Columns;
import com.ash.lake.spi.LoadRow;
import com.ash.lake.spi.TableWriter;
import com.ash.lake.spi.TableWriter.LostReplace;
import com.ash.lake.spi.WriteSpec;
import com.fasterxml.jackson.core.io.JsonStringEncoder;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The loader's writer into the files store: each writer thread's rows go to a part file in the table's log folder, one line per row
 * ({@code {"domain", "kind", "id", "date", "doc", "columns"}}, {@code columns} holding the table's typed columns: partition values,
 * promoted values, vectors and the load columns); the commit joins each date's parts in the loader's order (after the day's present
 * lines, for an append) into that date's content and commits every date of the load in ONE log entry ({@link FilesLog#commitDays}), then
 * publishes the day files. A new table's columns are this load's, as Delta
 * makes them; an existing table keeps its columns (a column the load brings is left out and reported) and gains the load columns.
 */
final class FilesWriter implements TableWriter {

    private final WriteSpec spec;
    private final FilesLog log;
    private final List<String> leftOut = new ArrayList<>();
    private Columns columns;
    private boolean columnsChanged;
    /** Whether this load creates the table: its properties are written with its columns. */
    private boolean created;
    /** Per column after the first three: 'p' partition, 'c' promoted, 'v' vector, 'l' load id, 's' source file, 0 none; and its index. */
    private char[] kind;
    private int[] index;

    /** The log's newest version when the load began (-1: none): a replace of a date committed since is lost (TableWriter). */
    private final long base;

    FilesWriter(WriteSpec spec, Place root) throws IOException {
        this.spec = spec;
        this.log = new FilesLog(root.resolve(spec.domain()), spec.table());
        this.base = log.head();
    }

    static final String LOAD_ID = "_load_id";
    static final String SOURCE_FILE = "_source_file";

    @Override
    public void open(LoadColumns c) throws IOException {
        List<Column> wanted = new ArrayList<>(FilesStore.BASE.all());
        spec.partition().forEach(p -> wanted.add(new Column(p, ColumnType.STRING)));
        for (int i = 0; i < c.promoted().size(); i++) {
            wanted.add(new Column(c.promoted().get(i), c.list()[i] ? ColumnType.STRING_LIST : c.numeric()[i] ? ColumnType.DOUBLE : ColumnType.STRING));
        }
        ColumnType vector = spec.layout().float32Vectors() ? ColumnType.FLOAT_LIST : ColumnType.DOUBLE_LIST;
        spec.vectors().forEach(v -> wanted.add(new Column(v, vector)));
        if (spec.loadColumns()) {
            wanted.add(new Column(LOAD_ID, ColumnType.STRING));
            wanted.add(new Column(SOURCE_FILE, ColumnType.STRING));
        }
        Columns before = log.columns();
        if (before == null) {
            columns = Columns.of(wanted);
            columnsChanged = true;
            created = true;
        } else {
            com.ash.lake.spi.TableProperties.refuseReplace(log.properties(), spec);
            List<Column> cols = new ArrayList<>(before.all());
            List<String> newParts = spec.partition().stream().filter(p -> before.indexOf(p) < 0).toList();
            if (!newParts.isEmpty()) {
                throw new IllegalStateException(spec.table() + " has no partition column " + String.join(", ", newParts) + ": give the table's "
                        + "partition-by, or write a new table");
            }
            // a column the load sends that the table lacks (a promoted or vector column first sent by a later load, the load columns of a
            // table made before them) is added, as Delta and Iceberg add it: the rows written before read it as null
            for (Column w : wanted) {
                if (before.indexOf(w.name()) < 0) {
                    cols.add(w);
                    columnsChanged = true;
                }
            }
            columns = Columns.of(cols);
        }
        kind = new char[columns.size()];
        index = new int[columns.size()];
        for (int i = 3; i < columns.size(); i++) {
            String n = columns.get(i).name();
            kind[i] = n.equals(LOAD_ID) ? 'l' : n.equals(SOURCE_FILE) ? 's' : 0;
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
    public void begin(List<LocalDate> dates) {
    }

    @Override
    public FileOut newFile(LocalDate date, String[] partitionValues, String name) throws IOException {
        Path part = com.ash.lake.common.TempFiles.of(spec.runtime()).createFile("files-part-", ".jsonl");   // the writer's own, local
        byte[] head = ("{\"domain\":" + quote(spec.domain()) + ",\"kind\":" + quote(spec.table()) + ",\"id\":").getBytes(StandardCharsets.UTF_8);
        byte[] dated = (",\"date\":\"" + date + "\",\"doc\":").getBytes(StandardCharsets.UTF_8);
        byte[] cols = ",\"columns\":".getBytes(StandardCharsets.UTF_8);
        OutputStream out = new BufferedOutputStream(Files.newOutputStream(part), 1 << 16);
        return new FileOut() {
            private long rows;
            private long bytes;

            @Override
            public void write(LoadRow row) throws IOException {
                byte[] id = quote(new String(row.id(), StandardCharsets.UTF_8)).getBytes(StandardCharsets.UTF_8);
                byte[] doc = row.doc();
                byte[] values = FilesLog.JSON.writeValueAsBytes(values(row));
                out.write(head);
                out.write(id);
                out.write(dated);
                out.write(doc);
                out.write(cols);
                out.write(values);
                out.write('}');
                out.write('\n');
                bytes += head.length + id.length + dated.length + doc.length + cols.length + values.length + 2;
                rows++;
            }

            @Override
            public long length() {
                return bytes;
            }

            @Override
            public WrittenFile finish() throws IOException {
                out.close();
                return new WrittenFile(part.toString(), rows, bytes, part, partitionValues, List.of(), List.of());
            }
        };
    }

    /** The row's typed columns (nulls left out: a reader reads a missing column as null). */
    private Map<String, Object> values(LoadRow row) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (int i = 3; i < columns.size(); i++) {
            Column c = columns.get(i);
            int k = index[i];
            Object v = switch (kind[i]) {
                case 'p' -> row.partition(k) == null || row.partition(k).isEmpty() ? null : row.partition(k);   // empty is null, as Delta's
                case 'v' -> vector(row.vector(k), c.type() == ColumnType.FLOAT_LIST);
                case 'l' -> text(row.loadId());
                case 's' -> text(row.sourceFile());
                case 'c' -> c.type() == ColumnType.DOUBLE ? PromotedValues.number(row, k)
                        : c.type() == ColumnType.STRING_LIST ? PromotedValues.list(row, k) : PromotedValues.text(row, k);
                default -> null;
            };
            if (v != null) {
                out.put(c.name(), v);
            }
        }
        return out;
    }

    /** A vector's elements (NaN: null); a float32 column's rounded to float as Parquet's {@code float} holds them, widened exactly. */
    private static List<Double> vector(double[] v, boolean float32) {
        if (v == null) {
            return null;
        }
        List<Double> out = new ArrayList<>(v.length);
        for (double d : v) {
            out.add(Double.isNaN(d) ? null : float32 ? (double) (float) d : d);
        }
        return out;
    }

    private static String text(byte[] b) {
        return b == null ? null : new String(b, StandardCharsets.UTF_8);
    }

    private static String quote(String s) {
        return "\"" + new String(JsonStringEncoder.getInstance().quoteAsString(s)) + "\"";
    }

    @Override
    public long commit(java.util.SortedMap<LocalDate, List<WrittenFile>> files) throws IOException {
        if (columnsChanged) {
            if (created) {
                log.properties(spec.properties());               // the table's properties, as a new Delta or Iceberg table's
                created = false;
            }
            log.columns(columns);
            columnsChanged = false;
        }
        boolean append = spec.appends();
        Map<String, String> slice = spec.slice();
        try {
            while (true) {                                         // an append is built on each date's newest version, again if another writer moved one
                List<FilesLog.Commit> all = log.commits();
                List<FilesLog.Day> days = new ArrayList<>();
                Map<LocalDate, Long> builtOn = new java.util.HashMap<>();
                try {
                    for (Map.Entry<LocalDate, List<WrittenFile>> e : files.entrySet()) {
                        FilesLog.Day d = day(e.getKey(), e.getValue(), all, append, slice, builtOn);
                        if (d != null) {
                            days.add(d);
                        }
                    }
                } catch (IOException | RuntimeException x) {
                    dropContents(days);
                    throw x;
                }
                if (days.isEmpty()) {
                    return -1;                                     // nothing to add, nothing to remove
                }
                String op = append ? "append" : "replace";
                List<FilesLog.Commit> c = append
                        ? log.commitDays(op, spec.loadIds(), spec.batchId(), days, (d, now) -> (now == null ? -1 : now.version()) == builtOn.get(d))
                        : log.commitDays(op, spec.loadIds(), null, days, (d, now) -> now == null || now.version() <= base);
                if (c != null) {
                    return c.get(0).version();
                }
                dropContents(days);
                if (!append) {
                    throw new LostReplace(spec.domain() + "/" + spec.table(), days.get(0).date());
                }
            }
        } finally {
            for (List<WrittenFile> l : files.values()) {
                for (WrittenFile f : l) {
                    Files.deleteIfExists((Path) f.handle());
                }
            }
        }
    }

    /**
     * One date's content for the load's commit: the date's present lines first for an append (the version it is built on recorded in
     * {@code builtOn}), the lines a replace does not take out (another load's slice, the partitions it does not bring), then the load's
     * parts in order; null when the date has nothing to add and nothing to remove.
     */
    private FilesLog.Day day(LocalDate date, List<WrittenFile> files, List<FilesLog.Commit> all, boolean append, Map<String, String> slice,
            Map<LocalDate, Long> builtOn) throws IOException {
        java.util.Set<List<String>> parts = !append && spec.partitionsOnly() ? TableWriter.partitionsOf(files) : null;   // overwrite-partitions
        boolean keepOthers = !slice.isEmpty() || parts != null;    // a replace that leaves some of the date's lines
        if (files.isEmpty() && (append || !log.day(date).isFile())) {
            return null;
        }
        FilesLog.Commit latest = append || keepOthers ? log.at(all, date, Long.MAX_VALUE) : null;
        builtOn.put(date, latest == null ? -1L : latest.version());
        Place before = latest != null ? log.content(latest)                   // a day file without a log (written before it): its lines
                : (append || keepOthers) && log.day(date).isFile() ? log.day(date) : null;
        Place content = null;
        long rows = 0;
        if (!files.isEmpty() || before != null && keepOthers) {
            content = log.newContent();
            try (OutputStream out = new BufferedOutputStream(content.out(), 1 << 16)) {
                if (before != null && append) {
                    rows += before.countLines();
                    before.copyTo(out);
                } else if (before != null) {
                    rows += others(before, slice, parts, out); // the other loads' slices, the partitions this load does not bring
                }
                for (WrittenFile f : files) {
                    Files.copy((Path) f.handle(), out);
                    rows += f.rows();
                }
            }
            if (rows == 0) {
                content.delete();
                content = null;                                    // nothing left of the date
            }
        }
        return new FilesLog.Day(date, rows, content);
    }

    private static void dropContents(List<FilesLog.Day> days) throws IOException {
        for (FilesLog.Day d : days) {
            if (d.content() != null) {
                d.content().delete();
            }
        }
    }

    /**
     * Copies the lines of {@code day} this replace does not take out: outside the slice (a line whose columns hold every value of the slice
     * is in it), or, for overwrite-partitions ({@code parts} not null), of a partition the load does not bring; their count.
     */
    private long others(Place day, Map<String, String> slice, java.util.Set<List<String>> parts, OutputStream out) throws IOException {
        long n = 0;
        try (java.io.BufferedReader r = day.reader()) {
            for (String line = r.readLine(); line != null; line = r.readLine()) {
                if (line.isBlank()) {
                    continue;
                }
                com.fasterxml.jackson.databind.JsonNode cols = FilesLog.JSON.readTree(line).path("columns");
                if (inSlice(cols, slice) && (parts == null || parts.contains(partitionOf(cols)))) {
                    continue;
                }
                out.write(line.getBytes(StandardCharsets.UTF_8));
                out.write('\n');
                n++;
            }
        }
        return n;
    }

    /** A line's partition values (the load's partition-by columns), an empty value as null (TableWriter.partitionsOf). */
    private List<String> partitionOf(com.fasterxml.jackson.databind.JsonNode cols) {
        List<String> out = new ArrayList<>(spec.partition().size());
        for (String p : spec.partition()) {
            com.fasterxml.jackson.databind.JsonNode v = cols.get(p);
            out.add(v == null || v.isNull() || v.asText().isEmpty() ? null : v.asText());
        }
        return out;
    }

    private static boolean inSlice(com.fasterxml.jackson.databind.JsonNode columns, Map<String, String> slice) {
        for (Map.Entry<String, String> e : slice.entrySet()) {
            com.fasterxml.jackson.databind.JsonNode v = columns.get(e.getKey());
            if (v == null || v.isNull() || !e.getValue().equals(v.asText())) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean appended(LocalDate date) throws IOException {
        String batch = spec.batchId();
        return batch != null && log.commits().stream().anyMatch(c -> c.op().equals("append") && batch.equals(c.batch()) && c.date().equals(date));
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
    }
}
