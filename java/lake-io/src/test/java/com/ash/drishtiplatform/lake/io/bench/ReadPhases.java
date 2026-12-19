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
package com.ash.drishtiplatform.lake.io.bench;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.DummyRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;

/**
 * One Parquet file read in the phases the study separates (C6): the <b>footer</b> (open the file and parse its footer), the
 * <b>read</b> (a row group's column chunks fetched and their pages decompressed), the <b>decode</b> (pages to typed values,
 * column by column, nothing built from them) and the <b>convert</b> (the values built into one {@code Object[]} per row, what a
 * caller of the lake gets). Warm file cache: the reads come from memory, so "read" is the copy plus the decompression, not the disk.
 */
public final class ReadPhases {

    /** Nanoseconds per phase and what was read; sums over files with {@link #plus}. */
    public record Phases(long replayNs, long footerNs, long readNs, long decodeNs, long convertNs, long rows, long bytes, int files) {

        /** No time, no rows. */
        public static final Phases ZERO = new Phases(0, 0, 0, 0, 0, 0, 0, 0);

        /** The sum of two. */
        public Phases plus(Phases o) {
            return new Phases(replayNs + o.replayNs, footerNs + o.footerNs, readNs + o.readNs, decodeNs + o.decodeNs, convertNs + o.convertNs,
                    rows + o.rows, bytes + o.bytes, files + o.files);
        }

        /** The same with the log replay's time. */
        public Phases withReplay(long ns) {
            return new Phases(ns, footerNs, readNs, decodeNs, convertNs, rows, bytes, files);
        }

        /** The load time: every phase. */
        public long totalNs() {
            return replayNs + footerNs + readNs + decodeNs + convertNs;
        }

        /** {@code ns} as a share of the load time (0 when nothing was timed). */
        public double share(long ns) {
            long t = totalNs();
            return t == 0 ? 0.0 : (double) ns / t;
        }
    }

    private ReadPhases() {}

    /** Reads every file of {@code files} (all columns) and sums the phases; the replay time is the caller's to add. */
    public static Phases files(List<Path> files) throws IOException {
        Phases sum = Phases.ZERO;
        for (Path f : files) {
            sum = sum.plus(file(f));
        }
        return sum;
    }

    /** Reads one file, all columns, all row groups. */
    public static Phases file(Path file) throws IOException {
        InputFile in = StudyInputs.plain(file);
        ParquetReadOptions options = StudyInputs.options().build();
        long t0 = System.nanoTime();
        long footerNs;
        long readNs = 0;
        long decodeNs = 0;
        long convertNs = 0;
        long rows = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(in, options)) {
            ParquetMetadata footer = reader.getFooter();
            footerNs = System.nanoTime() - t0;
            MessageType schema = footer.getFileMetaData().getSchema();
            String createdBy = footer.getFileMetaData().getCreatedBy();
            while (true) {
                long a = System.nanoTime();
                PageReadStore pages = reader.readNextRowGroup();
                long b = System.nanoTime();
                readNs += b - a;
                if (pages == null) {
                    break;
                }
                Columns cols = decode(pages, schema, createdBy);
                long c = System.nanoTime();
                decodeNs += c - b;
                rows += convert(cols, (int) pages.getRowCount()).length;
                convertNs += System.nanoTime() - c;
            }
        }
        return new Phases(0, footerNs, readNs, decodeNs, convertNs, rows, Files.size(file), 1);
    }

    /** The values of every column of one row group: arrays by physical type, and which entries are present. */
    static final class Columns {
        final MessageType schema;
        final Object[] values;
        final boolean[][] present;
        final int[] counts;

        Columns(MessageType schema) {
            this.schema = schema;
            int n = schema.getColumns().size();
            this.values = new Object[n];
            this.present = new boolean[n][];
            this.counts = new int[n];
        }
    }

    /** Pages to typed values, column by column (the decode phase: nothing is built from them). */
    static Columns decode(PageReadStore pages, MessageType schema, String createdBy) {
        ColumnReadStoreImpl store = new ColumnReadStoreImpl(pages, new DummyRecordConverter(schema).getRootConverter(), schema, createdBy);
        Columns out = new Columns(schema);
        List<ColumnDescriptor> descriptors = schema.getColumns();
        for (int c = 0; c < descriptors.size(); c++) {
            ColumnDescriptor d = descriptors.get(c);
            ColumnReader r = store.getColumnReader(d);
            int n = (int) r.getTotalValueCount();
            boolean[] present = new boolean[n];
            int max = d.getMaxDefinitionLevel();
            switch (d.getPrimitiveType().getPrimitiveTypeName()) {
                case INT32 -> {
                    int[] v = new int[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getInteger();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
                case INT64 -> {
                    long[] v = new long[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getLong();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
                case FLOAT -> {
                    float[] v = new float[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getFloat();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
                case DOUBLE -> {
                    double[] v = new double[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getDouble();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
                case BOOLEAN -> {
                    boolean[] v = new boolean[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getBoolean();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
                default -> {                                          // BINARY, FIXED_LEN_BYTE_ARRAY, INT96
                    Binary[] v = new Binary[n];
                    for (int i = 0; i < n; i++) {
                        if (r.getCurrentDefinitionLevel() == max) {
                            v[i] = r.getBinary();
                            present[i] = true;
                        }
                        r.consume();
                    }
                    out.values[c] = v;
                }
            }
            out.present[c] = present;
            out.counts[c] = n;
        }
        return out;
    }

    /** The values built into rows (the convert phase): one {@code Object[]} per row, strings for string columns. */
    static Object[][] convert(Columns cols, int rowCount) {
        int n = cols.values.length;
        boolean[] text = new boolean[n];
        List<ColumnDescriptor> descriptors = cols.schema.getColumns();
        for (int c = 0; c < n; c++) {
            text[c] = descriptors.get(c).getPrimitiveType().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation;
        }
        Object[][] rows = new Object[rowCount][];
        for (int i = 0; i < rowCount; i++) {
            Object[] row = new Object[n];
            for (int c = 0; c < n; c++) {
                if (i < cols.counts[c] && cols.present[c][i]) {
                    row[c] = switch (cols.values[c]) {
                        case int[] v -> v[i];
                        case long[] v -> v[i];
                        case float[] v -> v[i];
                        case double[] v -> v[i];
                        case boolean[] v -> v[i];
                        case Binary[] v -> text[c] ? v[i].toStringUsingUTF8() : v[i].getBytes();
                        default -> null;
                    };
                }
            }
            rows[i] = row;
        }
        return rows;
    }

    /** The paths of a list of files as text, for the report's notes. */
    static List<String> names(List<Path> files) {
        List<String> out = new ArrayList<>();
        for (Path f : files) {
            out.add(f.getFileName().toString());
        }
        return out;
    }
}
