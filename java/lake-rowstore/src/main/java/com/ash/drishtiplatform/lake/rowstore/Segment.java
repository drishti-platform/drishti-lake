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

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A stored segment: a batch of rows of one business date that one writer thread wrote and the log lists. It is what a database store has
 * for a data file: the rows carry the segment's id, so a reader that follows the log reads exactly the segments a version lists.
 *
 * @param id        the segment's id (unique in the table; the store tags every row of it with the id)
 * @param date      the business date of every row
 * @param rows      the rows
 * @param bytes     the bytes the writer counted (its own measure; used to cut and to group)
 * @param partition the partition values after the date (an empty value as null, as every store keeps it)
 * @param slice     the column values that are constant across the segment's rows (what the writer's {@link SegmentPlan.Tally} saw, whatever
 *                  the load declared): a replace of a slice takes out the segments whose rows are all in it, as Delta does by partition values
 *                  and Iceberg by file bounds; a segment that mixes the values has no entry for the column and is another slice's
 * @param loadRows  the rows per load id (the load ids the rows carry): an undo of a load removes its rows
 * @param rank      where the segment stands among its date's segments when two hold the same id: the newest copy wins, as in Delta and the
 *                  files store. The log gives a segment the rank of the entry that first adds it ({@code version * }{@link #STEP}{@code  + index in
 *                  its added list}; negative until then); an undo keeps it, and a rewrite's output takes the newest rank of the run it replaces
 */
public record Segment(String id, LocalDate date, long rows, long bytes, List<String> partition, Map<String, String> slice,
        Map<String, Long> loadRows, long rank) {

    /** The ranks of one entry's segments are this far apart from the next entry's. */
    public static final long STEP = 1_000_000L;

    /** A segment the log has not ranked yet. */
    public Segment(String id, LocalDate date, long rows, long bytes, List<String> partition, Map<String, String> slice,
            Map<String, Long> loadRows) {
        this(id, date, rows, bytes, partition, slice, loadRows, -1);
    }

    public Segment {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(date, "date");
        java.util.List<String> normal = new java.util.ArrayList<>();
        if (partition != null) {
            for (String v : partition) {
                normal.add(v == null || v.isEmpty() ? null : v);     // an empty value as null, as every store keeps it
            }
        }
        partition = java.util.Collections.unmodifiableList(normal);
        slice = slice == null ? Map.of() : java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(slice));
        loadRows = loadRows == null ? Map.of() : java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(loadRows));
    }

    /** This segment at {@code newRank}. */
    public Segment withRank(long newRank) {
        return new Segment(id, date, rows, bytes, partition, slice, loadRows, newRank);
    }

    /** The rows of load {@code loadId} in this segment. */
    public long rowsOf(String loadId) {
        return loadRows.getOrDefault(loadId, 0L);
    }

    /** Whether every row of the segment belongs to {@code loadId} (an undo drops the whole segment). */
    public boolean onlyOf(String loadId) {
        return rows > 0 && rowsOf(loadId) == rows;
    }

    /** Whether the segment holds rows of {@code loadId} (and of other loads too when it is not {@link #onlyOf}). */
    public boolean holds(String loadId) {
        return rowsOf(loadId) > 0;
    }

    /** Whether this segment is in the slice {@code wanted}: every entry of {@code wanted} is the segment's (an empty slice takes every segment). */
    public boolean inSlice(Map<String, String> wanted) {
        for (Map.Entry<String, String> e : wanted.entrySet()) {
            if (!e.getValue().equals(slice.get(e.getKey()))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the segments come from more than one load, the only way a date holds an id twice that a reader must resolve. A segment without
     * its loads counted counts as unknown: yes.
     */
    public static boolean severalLoads(List<Segment> segs) {
        java.util.Set<String> loads = new java.util.HashSet<>();
        for (Segment s : segs) {
            if (s.loadRows().isEmpty()) {
                return true;
            }
            loads.addAll(s.loadRows().keySet());
            if (loads.size() > 1) {
                return true;
            }
        }
        return false;
    }
}
