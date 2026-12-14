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
 * Helpers of a database store's writer. The loader cuts a file by {@code FileOut.length()} against the layout's {@code fileBytes()} (the one
 * cut rule); a database store's {@code FileOut} is a segment, and {@link Tally} is what its {@code finish()} hands the commit: the segment's
 * descriptor, carried as the {@code WrittenFile}'s handle.
 */
public final class SegmentPlan {

    private SegmentPlan() {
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

    /**
     * The count of a segment being written: its rows, bytes, the rows of each load id and the column values constant across its rows
     * (the segment's {@link Segment#slice()}). Not thread-safe (one writer thread owns it).
     */
    public static final class Tally {
        private final String id;
        private final LocalDate date;
        private final List<String> partition;
        private final Map<String, Long> loadRows = new LinkedHashMap<>();
        private Map<String, String> constant;
        private long rows;
        private long bytes;

        public Tally(LocalDate date, String[] partition) {
            this(date, partition, newId(date));
        }

        /** A tally of the segment {@code id} (the id a rewrite was handed: {@link SegmentStore#rewrite}). */
        public Tally(LocalDate date, String[] partition, String id) {
            this.id = id;
            this.date = date;
            this.partition = new ArrayList<>(partition.length);
            for (String v : partition) {
                this.partition.add(v == null || v.isEmpty() ? null : v);
            }
        }

        /** The segment's id: the writer tags every row of it with it. */
        public String id() {
            return id;
        }

        /** Counts a row of load {@code loadId} (null: a row with none) of {@code size} bytes, with no column value to track. */
        public void add(String loadId, long size) {
            add(loadId, size, Map.of());
        }

        /**
         * Counts a row of load {@code loadId} (null: a row with none) of {@code size} bytes. {@code values} are the row's values of the
         * columns a replace may slice by ({@code desk=A}); a column stays in the segment's slice while every row has the same value.
         */
        public void add(String loadId, long size, Map<String, String> values) {
            if (constant == null) {
                constant = new LinkedHashMap<>(values);
            } else {
                constant.entrySet().removeIf(e -> !e.getValue().equals(values.get(e.getKey())));
            }
            rows++;
            bytes += size;
            loadRows.merge(loadId == null ? "" : loadId, 1L, Long::sum);
        }

        public long bytes() {
            return bytes;
        }

        /** The segment described (rank unassigned: the log ranks it when it commits). */
        public Segment finish() {
            Map<String, Long> loads = new LinkedHashMap<>(loadRows);
            loads.remove("");
            return new Segment(id, date, rows, bytes, partition, constant == null ? Map.of() : constant, loads);
        }
    }
}
