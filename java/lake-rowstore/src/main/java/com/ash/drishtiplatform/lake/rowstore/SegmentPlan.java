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
package com.ash.drishtiplatform.lake.rowstore;

import com.ash.drishtiplatform.lake.spi.TableWriter.WrittenFile;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * How a database store cuts the rows of a load into segments. The loader cuts a file by {@code FileOut.length()}; a database store's
 * {@code FileOut} is a segment, so {@link #full} is its cut, and {@link Tally} is what its {@code finish()} hands the commit: the
 * segment's descriptor, carried as the {@code WrittenFile}'s handle.
 */
public final class SegmentPlan {

    /** The default size a segment is cut at (bytes the writer counted). */
    public static final long DEFAULT_BYTES = 64L << 20;

    private final long maxBytes;

    public SegmentPlan(long maxBytes) {
        if (maxBytes < 1) {
            throw new IllegalArgumentException("a segment is cut at 1 byte or more, not " + maxBytes);
        }
        this.maxBytes = maxBytes;
    }

    /** Whether a segment of {@code bytes} is to be cut here (the loader starts the next one). */
    public boolean full(long bytes) {
        return bytes >= maxBytes;
    }

    /** A new segment id: the date, then random letters and digits (unique in the table, in any process). */
    public static String newId(LocalDate date) {
        return date.toString().replace("-", "") + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
    }

    /** The segments the finished files carry (their handles); a file whose handle is not a segment is refused in words. */
    public static List<Segment> segments(List<WrittenFile> files) {
        List<Segment> out = new ArrayList<>(files.size());
        for (WrittenFile f : files) {
            if (!(f.handle() instanceof Segment s)) {
                throw new IllegalArgumentException("a written file of a database store carries its segment as its handle, not " + f.handle());
            }
            out.add(s);
        }
        return out;
    }

    /** The count of a segment being written: its rows, bytes and the rows of each load id. Not thread-safe (one writer thread owns it). */
    public static final class Tally {
        private final String id;
        private final LocalDate date;
        private final List<String> partition;
        private final Map<String, String> slice;
        private final Map<String, Long> loadRows = new LinkedHashMap<>();
        private long rows;
        private long bytes;

        public Tally(LocalDate date, String[] partition, Map<String, String> slice) {
            this.id = newId(date);
            this.date = date;
            this.partition = new ArrayList<>(partition.length);
            for (String v : partition) {
                this.partition.add(v == null || v.isEmpty() ? null : v);
            }
            this.slice = slice;
        }

        /** The segment's id: the writer tags every row of it with it. */
        public String id() {
            return id;
        }

        /** Counts a row of load {@code loadId} (null: a row with none) of {@code size} bytes. */
        public void add(String loadId, long size) {
            rows++;
            bytes += size;
            loadRows.merge(loadId == null ? "" : loadId, 1L, Long::sum);
        }

        public long bytes() {
            return bytes;
        }

        /** The segment described. */
        public Segment finish() {
            Map<String, Long> loads = new LinkedHashMap<>(loadRows);
            loads.remove("");
            return new Segment(id, date, rows, bytes, partition, slice, loads);
        }
    }
}
