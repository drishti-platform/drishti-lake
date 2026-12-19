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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

/**
 * The D9 candidates, each timed as the same work (open, footer, row groups read and decoded; nothing built from the values) so the
 * gain of a candidate is {@code (baseline - candidate) / baseline}. The dictionary filter is a point lookup, so it has its own
 * baseline: the same lookup with statistics pruning only.
 */
public final class Variants {

    /** The candidates (and the baselines they are compared with). */
    public enum Variant {
        BASELINE("baseline"), MMAP("mmap"), VECTORED("vectored-io"), PARALLEL_GROUPS("parallel-row-groups"),
        POINT_BASELINE("point-lookup-stats-only"), DICTIONARY_FILTER("dictionary-filter");

        /** The name in the JSON lines and the report. */
        public final String label;

        Variant(String label) {
            this.label = label;
        }

        /** The variant this one is compared with. */
        public Variant baseline() {
            return this == DICTIONARY_FILTER || this == POINT_BASELINE ? POINT_BASELINE : BASELINE;
        }
    }

    /** A point lookup: one string value of one flat column, taken from the last row group so the others can be ruled out. */
    public record Point(String column, Binary value) {}

    private static final AtomicLong SINK = new AtomicLong();

    private Variants() {}

    /** A point to look up in {@code files}, or null when no flat string column exists. */
    public static Point pickPoint(List<Path> files) throws IOException {
        if (files.isEmpty()) {
            return null;
        }
        Path last = files.get(files.size() - 1);
        try (ParquetFileReader reader = ParquetFileReader.open(StudyInputs.plain(last), StudyInputs.options().build())) {
            MessageType schema = reader.getFooter().getFileMetaData().getSchema();
            List<BlockMetaData> blocks = reader.getFooter().getBlocks();
            if (blocks.isEmpty()) {
                return null;
            }
            int target = -1;
            for (ColumnDescriptor d : schema.getColumns()) {
                if (d.getPath().length == 1 && d.getPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.BINARY) {
                    target = schema.getColumns().indexOf(d);
                    break;
                }
            }
            if (target < 0) {
                return null;
            }
            PageReadStore pages = null;
            for (int i = 0; i < blocks.size(); i++) {
                pages = reader.readNextRowGroup();                        // walk to the last row group
                if (i < blocks.size() - 1) {
                    pages = null;
                }
            }
            ReadPhases.Columns cols = ReadPhases.decode(pages, schema, reader.getFooter().getFileMetaData().getCreatedBy());
            Binary[] v = (Binary[]) cols.values[target];
            for (int i = 0; i < v.length; i++) {
                if (cols.present[target][i]) {
                    return new Point(schema.getColumns().get(target).getPath()[0], v[i].copy());
                }
            }
            return null;
        }
    }

    /**
     * The time in nanoseconds of {@code variant} reading every file of {@code files}, or -1 when the variant does not apply (no point
     * to look up). {@code threads} is the parallel variant's pool size. An exception is the caller's to report.
     */
    public static long timeNs(List<Path> files, Variant variant, Point point, int threads) throws Exception {
        if ((variant == Variant.POINT_BASELINE || variant == Variant.DICTIONARY_FILTER) && point == null) {
            return -1;
        }
        ExecutorService pool = variant == Variant.PARALLEL_GROUPS ? Executors.newFixedThreadPool(threads) : null;
        try {
            long t0 = System.nanoTime();
            for (Path f : files) {
                readAndDecode(f, variant, point, pool);
            }
            return System.nanoTime() - t0;
        } finally {
            if (pool != null) {
                pool.shutdownNow();
            }
        }
    }

    /** The checksum of everything the variants decoded (keeps the work from being optimised away; the tests read it). */
    public static long sink() {
        return SINK.get();
    }

    private static void readAndDecode(Path file, Variant v, Point point, ExecutorService pool) throws Exception {
        InputFile in = switch (v) {
            case MMAP -> StudyInputs.mapped(file);
            case VECTORED -> StudyInputs.vectored(file);
            default -> StudyInputs.plain(file);
        };
        ParquetReadOptions.Builder b = StudyInputs.options();
        if (v == Variant.VECTORED) {
            b.withUseHadoopVectoredIo(true);
        }
        if (v == Variant.POINT_BASELINE || v == Variant.DICTIONARY_FILTER) {
            b.withRecordFilter(FilterCompat.get(FilterApi.eq(FilterApi.binaryColumn(point.column()), point.value())));
            b.useDictionaryFilter(v == Variant.DICTIONARY_FILTER);
        }
        ParquetReadOptions options = b.build();
        if (v == Variant.PARALLEL_GROUPS) {
            parallel(in, options, pool);
            return;
        }
        try (ParquetFileReader reader = ParquetFileReader.open(in, options)) {
            drain(reader);
        }
    }

    private static void drain(ParquetFileReader reader) throws IOException {
        MessageType schema = reader.getFooter().getFileMetaData().getSchema();
        String createdBy = reader.getFooter().getFileMetaData().getCreatedBy();
        PageReadStore pages;
        long sum = 0;
        while ((pages = reader.readNextRowGroup()) != null) {
            ReadPhases.Columns cols = ReadPhases.decode(pages, schema, createdBy);
            for (int c : cols.counts) {
                sum += c;
            }
        }
        SINK.addAndGet(sum);
    }

    private static void parallel(InputFile in, ParquetReadOptions options, ExecutorService pool) throws Exception {
        ParquetMetadata footer;
        try (ParquetFileReader first = ParquetFileReader.open(in, options)) {
            footer = first.getFooter();
        }
        List<Future<?>> parts = new ArrayList<>();
        for (BlockMetaData block : footer.getBlocks()) {
            ParquetMetadata one = new ParquetMetadata(footer.getFileMetaData(), List.of(block));
            parts.add(pool.submit(() -> {
                try (ParquetFileReader r = ParquetFileReader.open(in, one, options, in.newStream())) {
                    drain(r);
                }
                return null;
            }));
        }
        for (Future<?> p : parts) {
            p.get();
        }
    }
}
