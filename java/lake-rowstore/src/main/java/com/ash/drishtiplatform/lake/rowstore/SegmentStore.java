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
import java.util.function.Supplier;

/**
 * What the log needs of the rows a database store holds, beyond the log itself: to write a segment again (compact, sort, take one load's
 * rows out of a mixed segment), to drop the rows of a dead segment, and to list the segments the database holds. The store's writer and
 * reader are its own; this is the part the shared maintenance ({@link Rewrite}, {@link Sweep}) and the undo reach rows through.
 */
public interface SegmentStore {

    /**
     * Writes new segments holding the rows of {@code from} (in this order) whose load id {@code keepLoad} accepts, sorted by id when
     * {@code sorted}, cut into segments of about {@code targetBytes} each (a segment is closed once it holds that many bytes; one segment
     * when {@code targetBytes} is {@link Long#MAX_VALUE}, so no whole date is ever sorted in memory by a store that can stream). Each takes
     * its id from {@code ids}, has the business date and partition of {@code from} (the caller passes segments of one date and partition)
     * and the slice its own rows have. Returns the descriptors in order, empty when no row is kept (nothing is written). The log ranks them.
     */
    default List<Segment> rewrite(Supplier<String> ids, List<Segment> from, Predicate<String> keepLoad, boolean sorted, long targetBytes) throws IOException {
        return rewrite(ids, from, keepLoad, sorted, targetBytes, (segment, row) -> true);
    }

    /**
     * As {@link #rewrite(Supplier, List, Predicate, boolean, long)}, keeping only the rows {@code keepRow} accepts: it is given the id of the
     * segment a row is in and the row's ordinal in it (what {@link Segment} rows are numbered by when the store writes them).
     */
    List<Segment> rewrite(Supplier<String> ids, List<Segment> from, Predicate<String> keepLoad, boolean sorted, long targetBytes,
            java.util.function.BiPredicate<String, Long> keepRow) throws IOException;

    /** Deletes the rows of a segment (idempotent: a segment already gone is not an error). */
    void drop(Segment segment) throws IOException;

    /** Deletes the rows of a segment the log never listed (a load that stopped before its commit), known by its id alone. */
    void dropOrphan(String id) throws IOException;

    /** Every segment id the database holds, with when its rows were written (the sweep takes the log's unknown ones as orphans once they are older than the retention). */
    Map<String, Instant> listSegments() throws IOException;
}
