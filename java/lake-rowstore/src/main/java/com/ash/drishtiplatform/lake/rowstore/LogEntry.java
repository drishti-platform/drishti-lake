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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One commit of a table's log: the Delta log's idea applied to row segments. It names its number ({@code version}, from 0, one more than
 * the entry before it), the time, the operation, the business dates it touches, the load ids and batch, the segments it adds and the ids
 * of the segments it removes. The first entry of a table, and any that adds columns, carries the table's {@code columns} (name to type,
 * in order) and a new table's {@code properties}; the others leave them null. An entry never changes after it is committed.
 *
 * @param op  {@code replace}, {@code append}, {@code delete}, {@code undo}, {@code rewrite}, {@code schema} (columns and properties only) or
 *            {@code sweep} (the cut: no segment changes) or
 *            {@code checkpoint} (the table as it stands: every live segment in {@code added}, its columns and properties; nothing changes)
 * @param cut the version a {@code sweep} cut at: versions before it are no longer held and their segments may be gone (-1 for any other op)
 * @param origin for a {@code checkpoint}: the time of the table's first entry, which a log read from the checkpoint no longer holds (-1 for any other op)
 */
public record LogEntry(long version, long at, String op, List<LocalDate> dates, List<String> loads, String batch, List<Segment> added,
        List<String> removed, Map<String, String> columns, Map<String, String> properties, long cut, long origin) {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** An entry that is not a checkpoint. */
    public LogEntry(long version, long at, String op, List<LocalDate> dates, List<String> loads, String batch, List<Segment> added,
            List<String> removed, Map<String, String> columns, Map<String, String> properties, long cut) {
        this(version, at, op, dates, loads, batch, added, removed, columns, properties, cut, -1);
    }

    /** An entry that is not a sweep. */
    public LogEntry(long version, long at, String op, List<LocalDate> dates, List<String> loads, String batch, List<Segment> added,
            List<String> removed, Map<String, String> columns, Map<String, String> properties) {
        this(version, at, op, dates, loads, batch, added, removed, columns, properties, -1);
    }

    public LogEntry {
        dates = List.copyOf(dates);
        loads = List.copyOf(loads);
        added = List.copyOf(added);
        removed = List.copyOf(removed);
        columns = columns == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(columns));
        properties = properties == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(properties));
    }

    /** Whether the entry touches {@code date}. */
    public boolean touches(LocalDate date) {
        return dates.contains(date);
    }

    /** The entry as one JSON text (what a backend stores). */
    public String toJson() {
        try {
            ObjectNode o = JSON.createObjectNode().put("version", version).put("at", at).put("op", op);
            ArrayNode d = o.putArray("dates");
            dates.forEach(x -> d.add(x.toString()));
            ArrayNode l = o.putArray("loads");
            loads.forEach(l::add);
            if (cut >= 0) {
                o.put("cut", cut);
            }
            if (origin >= 0) {
                o.put("origin", origin);
            }
            if (batch != null) {
                o.put("batch", batch);
            }
            ArrayNode a = o.putArray("added");
            for (Segment s : added) {
                ObjectNode n = a.addObject().put("id", s.id()).put("date", s.date().toString()).put("rows", s.rows()).put("bytes", s.bytes()).put("rank", s.rank());
                ArrayNode p = n.putArray("partition");
                s.partition().forEach(v -> {
                    if (v == null) {
                        p.addNull();
                    } else {
                        p.add(v);
                    }
                });
                ObjectNode sl = n.putObject("slice");
                s.slice().forEach(sl::put);
                ObjectNode lr = n.putObject("loadRows");
                s.loadRows().forEach(lr::put);
            }
            ArrayNode r = o.putArray("removed");
            removed.forEach(r::add);
            if (columns != null) {
                ObjectNode c = o.putObject("columns");
                columns.forEach(c::put);
            }
            if (properties != null) {
                ObjectNode c = o.putObject("properties");
                properties.forEach(c::put);
            }
            return JSON.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("a log entry does not serialise: " + e.getMessage(), e);
        }
    }

    /** The entry a backend stored. */
    public static LogEntry fromJson(String text) {
        try {
            JsonNode o = JSON.readTree(text);
            List<LocalDate> dates = new ArrayList<>();
            o.path("dates").forEach(n -> dates.add(LocalDate.parse(n.asText())));
            List<String> loads = new ArrayList<>();
            o.path("loads").forEach(n -> loads.add(n.asText()));
            List<Segment> added = new ArrayList<>();
            for (JsonNode n : o.path("added")) {
                List<String> part = new ArrayList<>();
                n.path("partition").forEach(v -> part.add(v.isNull() ? null : v.asText()));
                Map<String, String> slice = new LinkedHashMap<>();
                n.path("slice").properties().forEach(e -> slice.put(e.getKey(), e.getValue().asText()));
                Map<String, Long> loadRows = new LinkedHashMap<>();
                n.path("loadRows").properties().forEach(e -> loadRows.put(e.getKey(), e.getValue().asLong()));
                added.add(new Segment(n.path("id").asText(), LocalDate.parse(n.path("date").asText()), n.path("rows").asLong(),
                        n.path("bytes").asLong(), part, slice, loadRows, n.path("rank").asLong(-1)));
            }
            List<String> removed = new ArrayList<>();
            o.path("removed").forEach(n -> removed.add(n.asText()));
            return new LogEntry(o.path("version").asLong(), o.path("at").asLong(), o.path("op").asText(), dates, loads,
                    o.hasNonNull("batch") ? o.get("batch").asText() : null, added, removed, map(o.get("columns")), map(o.get("properties")),
                    o.path("cut").asLong(-1), o.path("origin").asLong(-1));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("a log entry is not readable: " + e.getMessage(), e);
        }
    }

    private static Map<String, String> map(JsonNode n) {
        if (n == null || n.isNull()) {
            return null;
        }
        Map<String, String> out = new LinkedHashMap<>();
        n.properties().forEach(e -> out.put(e.getKey(), e.getValue().asText()));
        return out;
    }
}
