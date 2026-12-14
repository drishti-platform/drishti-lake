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

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * What the log needs of the rows a database store holds, beyond the log itself: to write a segment again (compact, sort, take one load's
 * rows out of a mixed segment), to drop the rows of a dead segment, and to list the segments the database holds. The store's writer and
 * reader are its own; this is the part the shared maintenance ({@link Rewrite}, {@link Sweep}) and the undo reach rows through.
 */
public interface SegmentStore {

    /**
     * Writes a new segment {@code newId} holding the rows of {@code from} (in this order) whose load id {@code keepLoad} accepts, sorted
     * by id when {@code sorted}; the same business date, partition and slice as {@code from} (the caller passes segments of one date,
     * partition and slice). Returns its descriptor, or null when no row is kept (nothing is written).
     */
    Segment rewrite(String newId, List<Segment> from, Predicate<String> keepLoad, boolean sorted) throws IOException;

    /** Deletes the rows of a segment (idempotent: a segment already gone is not an error). */
    void drop(Segment segment) throws IOException;

    /** Deletes the rows of a segment the log never listed (a load that stopped before its commit), known by its id alone. */
    void dropOrphan(String id) throws IOException;

    /** Every segment id the database holds, with when its rows were written (the sweep takes the log's unknown ones as orphans once they are older than the retention). */
    Map<String, Instant> listSegments() throws IOException;
}
