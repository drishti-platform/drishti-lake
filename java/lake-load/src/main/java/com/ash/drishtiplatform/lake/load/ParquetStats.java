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
package com.ash.drishtiplatform.lake.load;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * What a load's Parquet inputs cost in fidelity, counted by their readers ({@link ParquetLines}) and told in the load report: rows, files,
 * NaN and infinity read as null, nanosecond values cut to microseconds, decimal columns wider than 15 digits (held as doubles in a
 * document, as a JSON Lines input with the same numbers is), and the largest row group (the heap a reader holds of its file).
 */
final class ParquetStats {

    final LongAdder files = new LongAdder();
    final LongAdder rows = new LongAdder();
    final LongAdder nonFinite = new LongAdder();
    final LongAdder nanosCut = new LongAdder();
    final LongAdder wideDecimals = new LongAdder();
    final AtomicLong largestGroupBytes = new AtomicLong();

    boolean any() {
        return files.sum() > 0;
    }

    /** The report's words (only what applies). */
    java.util.List<String> notes() {
        java.util.List<String> out = new java.util.ArrayList<>();
        out.add(String.format(Locale.ROOT, "%,d rows from %,d Parquet file%s; largest row group %.1f MB", rows.sum(), files.sum(), files.sum() == 1 ? "" : "s",
                largestGroupBytes.get() / 1048576.0));
        if (nonFinite.sum() > 0) {
            out.add(String.format(Locale.ROOT, "%,d non-finite number%s (NaN, infinity) read as null", nonFinite.sum(), nonFinite.sum() == 1 ? "" : "s"));
        }
        if (nanosCut.sum() > 0) {
            out.add(String.format(Locale.ROOT, "%,d nanosecond value%s cut to microseconds", nanosCut.sum(), nanosCut.sum() == 1 ? "" : "s"));
        }
        if (wideDecimals.sum() > 0) {
            out.add(String.format(Locale.ROOT, "%,d decimal column%s wider than 15 digits %s stored as doubles", wideDecimals.sum(),
                    wideDecimals.sum() == 1 ? "" : "s", wideDecimals.sum() == 1 ? "is" : "are"));
        }
        return out;
    }

    ObjectNode json(ObjectNode into) {
        into.put("files", files.sum()).put("rows", rows.sum()).put("nonFiniteAsNull", nonFinite.sum()).put("nanosecondsCut", nanosCut.sum())
                .put("wideDecimalColumns", wideDecimals.sum()).put("largestRowGroupBytes", largestGroupBytes.get());
        ArrayNode n = into.putArray("notes");
        notes().forEach(n::add);
        return into;
    }
}
