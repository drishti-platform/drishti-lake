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
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/** A table as one version of its log lists it: the live segments of each business date, the columns and the properties. Immutable. */
public final class Snapshot {

    private final long version;
    private final long at;
    private final Map<String, String> columns;
    private final Map<String, String> properties;
    private final SortedMap<LocalDate, List<Segment>> days;

    Snapshot(long version, long at, Map<String, String> columns, Map<String, String> properties, SortedMap<LocalDate, List<Segment>> days) {
        this.version = version;
        this.at = at;
        this.columns = Collections.unmodifiableMap(new LinkedHashMap<>(columns));
        this.properties = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
        SortedMap<LocalDate, List<Segment>> copy = new TreeMap<>();
        days.forEach((d, l) -> {
            if (!l.isEmpty()) {
                copy.put(d, List.copyOf(l));
            }
        });
        this.days = Collections.unmodifiableSortedMap(copy);
    }

    /** The version (the log entry's number); -1 for a table without a log. */
    public long version() {
        return version;
    }

    /** When the version was committed (epoch milliseconds). */
    public long at() {
        return at;
    }

    /** The table's columns (name to type), in order; empty for a table without a log. */
    public Map<String, String> columns() {
        return columns;
    }

    public Map<String, String> properties() {
        return properties;
    }

    /** Whether the table exists (its log has an entry up to this version). */
    public boolean exists() {
        return version >= 0;
    }

    /** The business dates that have live segments, oldest first. */
    public Set<LocalDate> dates() {
        return days.keySet();
    }

    /** The live segments of {@code date}, in commit order; empty for a date the table does not hold. */
    public List<Segment> segments(LocalDate date) {
        return days.getOrDefault(date, List.of());
    }

    /** The rows of {@code date}. */
    public long rows(LocalDate date) {
        return segments(date).stream().mapToLong(Segment::rows).sum();
    }

    /** The rows of every date. */
    public SortedMap<LocalDate, Long> rowsByDate() {
        SortedMap<LocalDate, Long> out = new TreeMap<>();
        days.forEach((d, l) -> out.put(d, l.stream().mapToLong(Segment::rows).sum()));
        return out;
    }

    /** The ids of every live segment. */
    public Set<String> liveIds() {
        Set<String> out = new LinkedHashSet<>();
        days.values().forEach(l -> l.forEach(s -> out.add(s.id())));
        return out;
    }

    /** Every live segment, by date then commit order. */
    public List<Segment> all() {
        List<Segment> out = new ArrayList<>();
        days.values().forEach(out::addAll);
        return out;
    }
}
