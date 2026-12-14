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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Turns one JSON line into one row record ({@link RowPlan}) in a single streaming pass (Jackson's parser, no tree): the document is
 * written out again as {@code lake build} keeps it ({@link PyJson}: compact, Python's number text), the fields the plan wants are caught
 * on the way, and a vector field's numbers go straight into a {@code double[]}, never boxed. The rules are {@code tools/lake/stage.py}'s,
 * with its reject reasons: no id, an id that is not a single value, no business date or one that is not a date, a vector that is not a
 * list of numbers, a line that is not JSON or not an object, then (with {@code target.contract}) the document breaking its data contract
 * (the document as sent, read again as a tree only then). Used by one thread; a parser thread keeps one.
 */
final class RowParser {

    /** A field's value as caught. */
    private static final class Cap {
        static final byte MISSING = 0;
        static final byte NULLV = 1;
        static final byte STRING = 2;
        static final byte INT = 3;
        static final byte FLOAT = 4;
        static final byte BOOL = 5;
        static final byte CONTAINER = 6;
        byte kind;
        String text;
        double num;
        int start;
        int end;
        /** A container's shape: 0 an object, 1 a list of simple values, 2 a list holding an object or a list. */
        byte list;
    }

    /** A step of the wanted paths. */
    private static final class Node {
        Map<String, Node> fields;
        Map<Integer, Node> items;
        int slot = -1;
        int vector = -1;
        boolean top;
    }

    private static final Pattern YMD = Pattern.compile("^(\\d{4})(\\d{2})(\\d{2})$");
    private static final Pattern STEP = Pattern.compile("([^.\\[\\]]+)|\\[(\\d+)]");
    private static final JsonFactory JSON = JsonFactory.builder().enable(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS)
            .enable(com.fasterxml.jackson.core.StreamReadFeature.USE_FAST_DOUBLE_PARSER).build();     // numbers to doubles several times faster, exactly

    private final RowPlan plan;
    private final Node root = new Node();
    private final Cap[] caps;
    private final int keySlot;
    /** A loader row's own values (no document field has these names): its id and its date. */
    private static final String WRAP_ID = "\u0000id";
    private static final String WRAP_DATE = "\u0000date";
    private static final com.fasterxml.jackson.databind.ObjectMapper TREE = new com.fasterxml.jackson.databind.ObjectMapper();
    /** Loader rows: per promoted column, the wrapper's {@code columns} value (used when the document has none); null for documents. */
    private final Cap[] wrapColumns;
    private final int dateSlot;
    private final int latestSlot;
    private final int[] promotedSlots;
    private final int[] partitionSlots;
    private final int[] flattenSlots;
    private final String[] flattenNames;
    private final String[] setNames;
    private final String[] setValues;
    private final int[] setSlots;
    /** Per set: constant, whether it is a partition column (a slice of a shared table: a load replaces only its own slice). */
    private final boolean[] setSlice;
    private final Set<String> topNames;
    private final DoubleList[] vectors;
    private final boolean[] vectorPresent;
    /** Loader rows: per vector, the document held the stored form {@code {"$vector": "<column>"}} (its numbers are the wrapper's column). */
    private final boolean[] vectorStored;
    private final Node[] vectorNodes;
    private String badVector;
    /** {@code target.contract} (null: none), and the current document's bytes as read (the contract checks the document as sent). */
    private final com.ash.drishtiplatform.lake.contract.Contract contract;
    private byte[] source;
    private int sourceOff;
    private int sourceLen;
    private static final com.fasterxml.jackson.databind.ObjectMapper CONTRACT_TREE = new com.fasterxml.jackson.databind.ObjectMapper(
            JsonFactory.builder().enable(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS).build());

    final Bytes doc = new Bytes(1 << 16);
    final Bytes record = new Bytes(1 << 16);
    private final Bytes key = new Bytes(256);
    /** After an accepted line: its business date (days since the epoch), its id and the id's hash. */
    int epochDay;
    /**
     * The date the current file's name carries (days since the epoch; {@link #NO_FILE_DAY}: none), set per chunk by the parser thread:
     * it is the business date of every row of the file; {@link #otherDate} says the row's own date field held another date.
     */
    int fileDay = NO_FILE_DAY;
    static final int NO_FILE_DAY = Integer.MIN_VALUE;
    boolean otherDate;
    /**
     * A file whose business date is neither given nor in its name ({@code FileDates.decide}'s {@code today}): each row goes under its own
     * date field when it has one, else under {@link #todayDay}; the load then checks that the file's rows agree on one date ({@code Loader}).
     */
    boolean rowsOrToday;
    int todayDay;
    /** The row's own date field (days since the epoch), {@link #NO_FILE_DAY} when it has none: counted per file ({@code ParseWorker}). */
    int ownDay = NO_FILE_DAY;
    String id;
    long idHash;
    /** A second, independent hash of the id: two ids are one record's copies only when both hashes agree. */
    long idHash2;
    /** The record's {@code latest-by} timestamp ({@link Latest#micros}), {@link Latest#NONE} without one. */
    long latest;
    /** Per promoted column: a value that is not a number was seen (or it is an id field); a value was seen at all. */
    final boolean[] notNumeric;
    final boolean[] seen;
    /**
     * Per promoted column: a list of simple values was seen ({@code listSeen}); a value that is not one was seen ({@code notList}: a
     * scalar, an object, a list holding containers). A column whose every value is a list of simple values is an {@code array<string>}
     * column (DATA_LAKE_GUIDE.md section 2.4).
     */
    final boolean[] listSeen;
    final boolean[] notList;

    RowParser(RowPlan plan) {
        this.plan = plan;
        this.contract = plan.contract;
        Map<String, Integer> slots = new HashMap<>();
        boolean wrapped = plan.loaderRowsOf != null;              // loader rows: the id and the row's date are the wrapper's, never a document field
        keySlot = slot(slots, wrapped ? WRAP_ID : plan.key, false);
        dateSlot = wrapped ? slot(slots, WRAP_DATE, false) : plan.date == null ? -1 : slot(slots, plan.date, false);
        wrapColumns = wrapped ? new Cap[plan.promoted.size()] : null;
        latestSlot = plan.latestBy == null ? -1 : slot(slots, plan.latestBy, false);
        promotedSlots = new int[plan.promoted.size()];
        for (int i = 0; i < promotedSlots.length; i++) {
            promotedSlots[i] = slot(slots, plan.promoted.get(i).path(), false);
        }
        partitionSlots = new int[plan.partition.size()];
        for (int i = 0; i < partitionSlots.length; i++) {
            partitionSlots[i] = slot(slots, plan.partition.get(i), false);
        }
        flattenNames = plan.flatten.keySet().toArray(new String[0]);
        flattenSlots = new int[flattenNames.length];
        for (int i = 0; i < flattenNames.length; i++) {
            flattenSlots[i] = slot(slots, plan.flatten.get(flattenNames[i]), true);
        }
        setNames = plan.set.keySet().toArray(new String[0]);
        setValues = plan.set.values().toArray(new String[0]);
        setSlots = new int[setNames.length];
        for (int i = 0; i < setNames.length; i++) {
            setSlots[i] = slot(slots, setNames[i], false);
        }
        setSlice = new boolean[setNames.length];
        for (int i = 0; i < setNames.length; i++) {
            String n = setNames[i];
            setSlice[i] = plan.slice.containsKey(RowPlan.column(n));
        }
        vectors = new DoubleList[plan.vectors.size()];
        vectorPresent = new boolean[vectors.length];
        vectorStored = new boolean[vectors.length];
        vectorNodes = new Node[vectors.length];
        for (int i = 0; i < vectors.length; i++) {
            RowPlan.Vector v = plan.vectors.get(i);
            Node n = node(v.path(), false);
            vectorNodes[i] = n;
            n.vector = i;
            n.top = v.top();
            vectors[i] = new DoubleList();
        }
        caps = new Cap[slots.size()];
        for (int i = 0; i < caps.length; i++) {
            caps[i] = new Cap();
        }
        topNames = flattenNames.length > 0 || setNames.length > 0 ? new HashSet<>() : null;
        notNumeric = new boolean[plan.promoted.size()];
        seen = new boolean[plan.promoted.size()];
        listSeen = new boolean[plan.promoted.size()];
        notList = new boolean[plan.promoted.size()];
        for (int i = 0; i < notNumeric.length; i++) {
            notNumeric[i] = plan.promoted.get(i).idField();
        }
    }

    private int slot(Map<String, Integer> slots, String path, boolean indexed) {
        String k = (indexed ? "i:" : "d:") + path;
        Integer s = slots.get(k);
        if (s == null) {
            s = slots.size();
            slots.put(k, s);
            node(path, indexed).slot = s;
        }
        return s;
    }

    /** The trie node of a path: dotted names ({@code stage.get}), or with list indexes too ({@code LEGS[0].NOTIONAL}, {@code stage.get_indexed}). */
    private Node node(String path, boolean indexed) {
        Node n = root;
        if (!indexed) {
            for (String part : path.split("\\.", -1)) {
                if (n.fields == null) {
                    n.fields = new HashMap<>();
                }
                n = n.fields.computeIfAbsent(part, x -> new Node());
            }
            return n;
        }
        Matcher m = STEP.matcher(path);
        while (m.find()) {
            if (m.group(1) != null) {
                if (n.fields == null) {
                    n.fields = new HashMap<>();
                }
                n = n.fields.computeIfAbsent(m.group(1), x -> new Node());
            } else {
                if (n.items == null) {
                    n.items = new HashMap<>();
                }
                n = n.items.computeIfAbsent(Integer.parseInt(m.group(2)), x -> new Node());
            }
        }
        return n;
    }

    /**
     * Parses the line {@code a[off, off+len)}; null when it is a row (then {@link #record}, {@link #epochDay}, {@link #id} hold it),
     * else the reason it is rejected.
     */
    String parse(byte[] a, int off, int len) {
        if (wrapColumns != null) {
            return loaderRow(a, off, len);
        }
        source = a;
        sourceOff = off;
        sourceLen = len;
        String bad = document(a, off, len);
        return bad != null ? bad : row();
    }

    /**
     * A loader row ({@code {domain, kind, id, date, doc, columns}}): the document is {@code doc} (JSON text or an object), the id the
     * wrapper's {@code id}, the row's own date its {@code date} (only counted against its file's date, as a document's), and a promoted
     * value the document lacks is the wrapper's {@code columns} value (a scalar). A row of another table is rejected.
     */
    private String loaderRow(byte[] a, int off, int len) {
        com.fasterxml.jackson.databind.JsonNode w;
        try {
            w = TREE.readTree(a, off, len);
        } catch (IOException e) {
            String m = e.getMessage();
            int nl = m == null ? -1 : m.indexOf('\n');
            return "not JSON (" + (m == null ? e.getClass().getSimpleName() : nl < 0 ? m : m.substring(0, nl)) + ")";
        }
        if (w == null || !w.isObject()) {
            return "not a JSON object";
        }
        String table = w.path("domain").asText("") + "/" + w.path("kind").asText("");
        if (!table.equals(plan.loaderRowsOf)) {
            return "a loader row of " + table + ", not this load's " + plan.loaderRowsOf;
        }
        com.fasterxml.jackson.databind.JsonNode d = w.get("doc");
        byte[] doc;
        try {
            doc = d == null || d.isNull() ? null : d.isTextual() ? d.asText().getBytes(StandardCharsets.UTF_8) : TREE.writeValueAsBytes(d);
        } catch (IOException e) {
            return "not JSON (" + e.getMessage() + ")";
        }
        if (doc == null) {
            return "a loader row without its document (doc)";
        }
        source = doc;
        sourceOff = 0;
        sourceLen = doc.length;
        String bad = document(doc, 0, doc.length);
        if (bad != null) {
            return bad;
        }
        wrapped(caps[keySlot], w.get("id"));
        wrapped(caps[dateSlot], w.get("date"));
        com.fasterxml.jackson.databind.JsonNode cols = w.path("columns");
        for (int i = 0; i < wrapColumns.length; i++) {
            com.fasterxml.jackson.databind.JsonNode v = cols.get(plan.promoted.get(i).column());
            if (v == null) {
                v = cols.get(plan.promoted.get(i).path());
            }
            if (wrapColumns[i] == null) {
                wrapColumns[i] = new Cap();
            }
            wrapped(wrapColumns[i], v != null && v.isContainerNode() ? null : v);
        }
        for (int i = 0; i < vectors.length; i++) {
            if (vectorStored[i]) {
                RowPlan.Vector v = plan.vectors.get(i);
                com.fasterxml.jackson.databind.JsonNode c = cols.get(v.column());
                wrappedVector(i, v, c == null ? cols.get(v.path()) : c);
            }
        }
        return row();
    }

    /**
     * A vector the document holds in its stored form ({@code {"$vector": "<column>"}}, the row as a lake keeps it): its numbers are the
     * wrapper's {@code columns} value; null there is no vector, a missing or other value is not a list of numbers.
     */
    private void wrappedVector(int i, RowPlan.Vector v, com.fasterxml.jackson.databind.JsonNode c) {
        if (c != null && c.isNull()) {
            return;
        }
        if (c == null || !c.isArray()) {
            if (badVector == null) {
                badVector = v.path();
            }
            return;
        }
        DoubleList vec = vectors[i];
        vectorPresent[i] = true;
        Node node = vectorNodes[i];
        for (int j = 0; j < c.size(); j++) {
            com.fasterxml.jackson.databind.JsonNode e = c.get(j);
            Node child = node.items == null ? null : node.items.get(j);
            if (e.isNumber()) {
                vec.add(e.asDouble());
                if (child != null && child.slot >= 0) {
                    wrapped(caps[child.slot], e);
                }
            } else if (e.isNull()) {
                vec.add(Double.NaN);
                if (child != null && child.slot >= 0) {
                    caps[child.slot].kind = Cap.NULLV;
                }
            } else if (badVector == null) {
                badVector = v.path();
            }
        }
    }

    /** A wrapper's scalar value as a caught one (missing for none). */
    private static void wrapped(Cap c, com.fasterxml.jackson.databind.JsonNode v) {
        if (v == null || v.isMissingNode()) {
            c.kind = Cap.MISSING;
        } else if (v.isNull()) {
            c.kind = Cap.NULLV;
        } else if (v.isIntegralNumber()) {
            c.kind = Cap.INT;
            c.text = PyJson.intText(v.asText());
            c.num = v.asDouble();
        } else if (v.isNumber()) {
            c.kind = Cap.FLOAT;
            c.num = v.asDouble();
            c.text = PyJson.floatRepr(c.num);
        } else if (v.isBoolean()) {
            c.kind = Cap.BOOL;
            c.text = v.asText();
        } else {
            c.kind = Cap.STRING;
            c.text = v.asText();
        }
    }

    /** Parses one document into {@link #caps}, the vectors and the document written again; null when it reads, else the reason. */
    private String document(byte[] a, int off, int len) {
        for (Cap c : caps) {
            c.kind = Cap.MISSING;
        }
        for (int i = 0; i < vectors.length; i++) {
            vectors[i].n = 0;
            vectorPresent[i] = false;
            vectorStored[i] = false;
        }
        badVector = null;
        doc.clear();
        if (topNames != null) {
            topNames.clear();
        }
        try (JsonParser p = JSON.createParser(a, off, len)) {
            JsonToken t = p.nextToken();
            if (t != JsonToken.START_OBJECT) {
                p.skipChildren();
                if (p.nextToken() != null) {
                    return "not JSON (Extra data)";
                }
                return "not a JSON object";
            }
            object(p, root, 0);
            if (p.nextToken() != null) {
                return "not JSON (Extra data)";
            }
        } catch (JsonProcessingException e) {
            String m = e.getOriginalMessage();
            int nl = m == null ? -1 : m.indexOf('\n');
            return "not JSON (" + (m == null ? e.getClass().getSimpleName() : nl < 0 ? m : m.substring(0, nl)) + ")";
        } catch (IOException e) {
            return "not JSON (" + e.getMessage() + ")";
        }
        return null;
    }

    // ------------------------------------------------------------------------------------------------ the document, written again

    private void object(JsonParser p, Node node, int depth) throws IOException {
        int start = doc.n;
        doc.put('{');
        boolean first = true;
        JsonToken t;
        while ((t = p.nextToken()) == JsonToken.FIELD_NAME) {
            if (!first) {
                doc.put(',');
            }
            first = false;
            PyJson.string(doc, p.getTextCharacters(), p.getTextOffset(), p.getTextLength());
            doc.put(':');
            String name = p.currentName();
            Node child = node == null || node.fields == null ? null : node.fields.get(name);
            JsonToken v = p.nextToken();
            if (depth == 0) {
                if (topNames != null) {
                    topNames.add(name);
                }
                if (child != null && child.vector >= 0 && child.top) {
                    topVector(p, v, child);
                    continue;
                }
                if (plan.keyTop && (v == JsonToken.VALUE_NUMBER_INT || v == JsonToken.VALUE_NUMBER_FLOAT) && name.equals(plan.key)) {
                    Cap c = caps[keySlot];
                    number(p, v, c);
                    PyJson.string(doc, c.kind == Cap.INT ? c.text : PyJson.idOfFloat(c.num));   // the id as text, as lake build keeps it
                    continue;
                }
            }
            value(p, v, child, depth + 1);
        }
        if (t != JsonToken.END_OBJECT) {
            throw new IOException("an object ends early");
        }
        if (depth == 0 && setNames.length > 0) {
            for (int i = 0; i < setNames.length; i++) {
                if (!topNames.contains(setNames[i])) {          // a row that lacks the field takes the constant (stored: a shared table splits by it)
                    if (!first) {
                        doc.put(',');
                    }
                    first = false;
                    PyJson.string(doc, setNames[i]);
                    doc.put(':');
                    PyJson.string(doc, setValues[i]);
                    Cap c = caps[setSlots[i]];
                    c.kind = Cap.STRING;
                    c.text = setValues[i];
                }
            }
        }
        if (depth == 0 && flattenNames.length > 0) {
            for (int i = 0; i < flattenNames.length; i++) {
                Cap c = caps[flattenSlots[i]];
                if (c.kind != Cap.MISSING && !topNames.contains(flattenNames[i])) {
                    if (!first) {
                        doc.put(',');
                    }
                    first = false;
                    PyJson.string(doc, flattenNames[i]);
                    doc.put(':');
                    text(c, doc);
                }
            }
        }
        doc.put('}');
        if (node != null && node.slot >= 0) {
            Cap c = caps[node.slot];
            c.kind = Cap.CONTAINER;
            c.start = start;
            c.end = doc.n;
            c.list = 0;
        }
    }

    private void value(JsonParser p, JsonToken t, Node node, int depth) throws IOException {
        if (node != null && node.vector >= 0 && t != JsonToken.START_ARRAY && t != JsonToken.VALUE_NULL && badVector == null) {
            badVector = plan.vectors.get(node.vector).path();
        }
        switch (t) {
            case START_OBJECT -> object(p, node, depth);
            case START_ARRAY -> array(p, node, depth);
            case VALUE_STRING -> {
                PyJson.string(doc, p.getTextCharacters(), p.getTextOffset(), p.getTextLength());
                if (node != null && node.slot >= 0) {
                    Cap c = caps[node.slot];
                    c.kind = Cap.STRING;
                    c.text = p.getText();
                }
            }
            case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> {
                Cap c = node != null && node.slot >= 0 ? caps[node.slot] : scratch;
                number(p, t, c);
                doc.ascii(c.text);
            }
            case VALUE_TRUE, VALUE_FALSE -> {
                boolean b = t == JsonToken.VALUE_TRUE;
                doc.ascii(b ? "true" : "false");
                if (node != null && node.slot >= 0) {
                    Cap c = caps[node.slot];
                    c.kind = Cap.BOOL;
                    c.text = b ? "true" : "false";
                }
            }
            case VALUE_NULL -> {
                doc.ascii("null");
                if (node != null && node.slot >= 0) {
                    caps[node.slot].kind = Cap.NULLV;
                }
            }
            default -> throw new IOException("an unexpected token " + t);
        }
    }

    private final Cap scratch = new Cap();

    private void number(JsonParser p, JsonToken t, Cap c) throws IOException {
        if (t == JsonToken.VALUE_NUMBER_INT) {
            c.kind = Cap.INT;
            c.text = PyJson.intText(p.getText());
            c.num = p.getDoubleValue();
        } else {
            c.kind = Cap.FLOAT;
            c.num = p.getDoubleValue();
            c.text = PyJson.floatRepr(c.num);
        }
    }

    private void array(JsonParser p, Node node, int depth) throws IOException {
        int start = doc.n;
        doc.put('[');
        DoubleList vec = node != null && node.vector >= 0 ? vectors[node.vector] : null;
        if (vec != null) {
            vectorPresent[node.vector] = true;
        }
        int i = 0;
        JsonToken t;
        byte shape = 1;
        while ((t = p.nextToken()) != JsonToken.END_ARRAY) {
            if (t == null) {
                throw new IOException("an array ends early");
            }
            if (i > 0) {
                doc.put(',');
            }
            if (t == JsonToken.START_OBJECT || t == JsonToken.START_ARRAY) {
                shape = 2;
            }
            Node child = node == null || node.items == null ? null : node.items.get(i);
            if (vec != null) {
                if (t == JsonToken.VALUE_NUMBER_INT || t == JsonToken.VALUE_NUMBER_FLOAT) {
                    vec.add(p.getDoubleValue());
                } else if (t == JsonToken.VALUE_NULL) {
                    vec.add(Double.NaN);
                } else if (badVector == null) {
                    badVector = plan.vectors.get(node.vector).path();
                }
            }
            value(p, t, child, depth + 1);
            i++;
        }
        doc.put(']');
        if (node != null && node.slot >= 0) {
            Cap c = caps[node.slot];
            c.kind = Cap.CONTAINER;
            c.start = start;
            c.end = doc.n;
            c.list = shape;
        }
    }

    /** A top-level vector field: its numbers into the vector, the document keeping {@code {"$vector": "<column>"}} in its place. */
    private void topVector(JsonParser p, JsonToken t, Node node) throws IOException {
        RowPlan.Vector v = plan.vectors.get(node.vector);
        if (t == JsonToken.VALUE_NULL) {
            doc.ascii("null");
            return;
        }
        if (t == JsonToken.START_OBJECT && wrapColumns != null && storedForm(p, v)) {
            vectorStored[node.vector] = true;              // a loader row's stored form: the numbers are the wrapper's column (loaderRow)
            doc.ascii("{\"$vector\":");
            PyJson.string(doc, v.column());
            doc.put('}');
            return;
        }
        if (t != JsonToken.START_ARRAY) {
            p.skipChildren();                              // at the object's end already when storedForm read it
            doc.ascii("null");
            if (badVector == null) {
                badVector = v.path();
            }
            return;
        }
        DoubleList vec = vectors[node.vector];
        vectorPresent[node.vector] = true;
        int i = 0;
        JsonToken e;
        while ((e = p.nextToken()) != JsonToken.END_ARRAY) {
            if (e == null) {
                throw new IOException("an array ends early");
            }
            Node child = node.items == null ? null : node.items.get(i);
            if (e == JsonToken.VALUE_NUMBER_INT || e == JsonToken.VALUE_NUMBER_FLOAT) {
                double d = p.getDoubleValue();
                vec.add(d);
                if (child != null && child.slot >= 0) {
                    number(p, e, caps[child.slot]);
                }
            } else if (e == JsonToken.VALUE_NULL) {
                vec.add(Double.NaN);
                if (child != null && child.slot >= 0) {
                    caps[child.slot].kind = Cap.NULLV;
                }
            } else {
                p.skipChildren();
                if (badVector == null) {
                    badVector = v.path();
                }
            }
            i++;
        }
        doc.ascii("{\"$vector\":");
        PyJson.string(doc, v.column());
        doc.put('}');
    }

    /**
     * Reads the object the parser is at to its end: whether it is exactly {@code {"$vector": "<the vector's column>"}}. Leaves the parser
     * at the object's END_OBJECT either way.
     */
    private static boolean storedForm(JsonParser p, RowPlan.Vector v) throws IOException {
        int fields = 0;
        boolean named = false;
        while (p.nextToken() == JsonToken.FIELD_NAME) {
            String name = p.currentName();
            JsonToken val = p.nextToken();
            named = fields == 0 && "$vector".equals(name) && val == JsonToken.VALUE_STRING && v.column().equals(p.getText());
            p.skipChildren();
            fields++;
        }
        return fields == 1 && named;
    }

    /** A caught value as JSON text (a flattened field appended to the document). */
    private void text(Cap c, Bytes out) {
        switch (c.kind) {
            case Cap.STRING -> PyJson.string(out, c.text);
            case Cap.INT, Cap.FLOAT, Cap.BOOL -> out.ascii(c.text);
            case Cap.CONTAINER -> out.put(doc.a, c.start, c.end - c.start);
            default -> out.ascii("null");
        }
    }

    /** The first problem of the document under {@code target.contract} as a reject reason, null when it keeps the contract. */
    private String contractProblem() {
        com.fasterxml.jackson.databind.JsonNode d;
        try {
            d = CONTRACT_TREE.readTree(source, sourceOff, sourceLen);
        } catch (IOException e) {
            return "not JSON (" + e.getMessage() + ")";
        }
        List<String> problems = com.ash.drishtiplatform.lake.contract.ContractChecker.standard().problems(contract, d);
        return problems.isEmpty() ? null : com.ash.drishtiplatform.lake.contract.ContractChecker.reason(contract, problems);
    }

    // ------------------------------------------------------------------------------------------------ the row

    private String row() {
        Cap k = caps[keySlot];
        if (k.kind == Cap.MISSING || k.kind == Cap.NULLV || k.kind == Cap.STRING && k.text.isEmpty()) {
            return "no id (field '" + plan.key + "' is missing or empty)";
        }
        if (k.kind == Cap.CONTAINER) {
            return "the id field '" + plan.key + "' is not a single value";
        }
        id = switch (k.kind) {
            case Cap.FLOAT -> PyJson.idOfFloat(k.num);
            default -> k.text;
        };
        for (int i = 0; i < setNames.length; i++) {
            String own = setSlice[i] ? scalarText(caps[setSlots[i]]) : null;
            if (own != null && !own.equals(setValues[i])) {    // another slice's row: this load replaces only its own (DATA_LAKE_GUIDE.md section 5)
                return setNames[i] + " is " + own + ", not this load's " + setValues[i] + " (a load into a shared table writes and replaces only its own "
                        + setNames[i] + " slice)";
            }
        }
        otherDate = false;
        ownDay = NO_FILE_DAY;
        if (fileDay != NO_FILE_DAY) {                      // the file's business date (FileDates.decide): the row's own date is only counted
            epochDay = fileDay;
            LocalDate own = dateSlot < 0 ? null : day(caps[dateSlot]);
            otherDate = own != null && own.toEpochDay() != fileDay;
            ownDay = own == null ? NO_FILE_DAY : (int) own.toEpochDay();
        } else if (rowsOrToday) {                          // no date given or named: the row's own, else today (checked per file after the read)
            LocalDate own = dateSlot < 0 ? null : day(caps[dateSlot]);
            ownDay = own == null ? NO_FILE_DAY : (int) own.toEpochDay();
            epochDay = own == null ? todayDay : ownDay;
        } else if (plan.asOf != null) {
            epochDay = (int) plan.asOf.toEpochDay();
        } else if (dateSlot < 0) {
            return "no business date";
        } else {
            Cap d = caps[dateSlot];
            LocalDate day = day(d);
            if (day == null) {
                boolean missing = d.kind == Cap.MISSING || d.kind == Cap.NULLV || d.kind == Cap.STRING && d.text.isEmpty();
                return "no business date (field '" + plan.date + "' is " + (missing ? "missing or empty)" : "not a date)");
            }
            epochDay = (int) day.toEpochDay();
        }
        if (badVector != null) {
            otherDate = false;
            return "the vector field '" + badVector + "' is not a list of numbers";
        }
        if (contract != null) {
            String broken = contractProblem();
            if (broken != null) {
                otherDate = false;
                return broken;
            }
        }
        if (plan.noNul) {
            String nul = nulText();
            if (nul != null) {
                otherDate = false;
                return nul;
            }
        }
        byte[] idBytes = id.getBytes(StandardCharsets.UTF_8);
        idHash = hash(idBytes);
        idHash2 = hash2(idBytes);
        latest = latestSlot < 0 || caps[latestSlot].kind != Cap.STRING ? Latest.NONE : Latest.micros(caps[latestSlot].text);
        // the sort key: the partition values, the sort fields, the id
        key.clear();
        for (int slot : partitionSlots) {
            String v = scalarText(caps[slot]);
            if (v == null) {
                RowPlan.keyNull(key);
            } else {
                byte[] b = v.getBytes(StandardCharsets.UTF_8);
                RowPlan.keyText(key, b, 0, b.length);
            }
        }
        for (RowPlan.SortRef r : plan.sort) {
            switch (r.kind()) {
                case 'i' -> RowPlan.keyText(key, idBytes, 0, idBytes.length);
                case 'p' -> {
                    String v = scalarText(caps[partitionSlots[r.index()]]);
                    if (v == null) {
                        RowPlan.keyNull(key);
                    } else {
                        byte[] b = v.getBytes(StandardCharsets.UTF_8);
                        RowPlan.keyText(key, b, 0, b.length);
                    }
                }
                default -> sortComponent(promotedValue(r.index()), r.index());
            }
        }
        Bytes rec = record;
        rec.clear();
        rec.putInt(key.n);
        rec.put(key.a, 0, key.n);
        rec.putInt(idBytes.length);
        rec.put(idBytes);
        rec.putInt(doc.n);
        rec.put(doc.a, 0, doc.n);
        for (int i = 0; i < promotedSlots.length; i++) {
            Cap c = promotedValue(i);
            RowPlan.Promoted pr = plan.promoted.get(i);
            if (c == null || c.kind == Cap.MISSING || c.kind == Cap.NULLV) {
                rec.put(RowPlan.NULL);
                continue;
            }
            seen[i] = true;
            if (c.kind == Cap.CONTAINER && c.list == 1) {
                listSeen[i] = true;
            } else {
                notList[i] = true;
            }
            if (pr.idField() && (c.kind == Cap.INT || c.kind == Cap.FLOAT)) {
                putText(rec, RowPlan.STR, c.kind == Cap.INT ? c.text : PyJson.idOfFloat(c.num));     // an id is text: 1000008, never 1000008.0
                continue;
            }
            switch (c.kind) {
                case Cap.INT, Cap.FLOAT -> {
                    rec.put(RowPlan.NUM);
                    rec.putDouble(c.num);
                    rec.putInt(c.text.length());
                    rec.ascii(c.text);
                }
                case Cap.STRING -> {
                    notNumeric[i] = true;
                    putText(rec, RowPlan.STR, c.text);
                }
                case Cap.BOOL -> {
                    notNumeric[i] = true;
                    putText(rec, RowPlan.JSON, c.text);
                }
                default -> {
                    notNumeric[i] = true;
                    rec.put(RowPlan.JSON);
                    rec.putInt(c.end - c.start);
                    rec.put(doc.a, c.start, c.end - c.start);
                }
            }
        }
        for (int slot : partitionSlots) {
            String v = scalarText(caps[slot]);
            if (v == null) {
                rec.put(RowPlan.NULL);
            } else {
                putText(rec, RowPlan.STR, v);
            }
        }
        for (int i = 0; i < vectors.length; i++) {
            if (!vectorPresent[i]) {
                rec.putInt(-1);
                continue;
            }
            DoubleList v = vectors[i];
            rec.putInt(v.n);
            rec.ensure(v.n * 8);
            for (int j = 0; j < v.n; j++) {
                Bytes.DOUBLE.set(rec.a, rec.n, v.a[j]);
                rec.n += 8;
            }
        }
        return null;
    }

    /** The value of promoted field {@code i}: the document's, else a flattened field of that name added to the document. */
    /** The reject reason when a text of the row (its id, a partition or a promoted value) holds a 0x00 byte, which a PostgreSQL target cannot store; else null. */
    private String nulText() {
        if (id.indexOf('\0') >= 0) {
            return "the id holds a 0x00 byte, which the PostgreSQL target cannot store";
        }
        for (int slot : partitionSlots) {
            String v = scalarText(caps[slot]);
            if (v != null && v.indexOf('\0') >= 0) {
                return "a partition value holds a 0x00 byte, which the PostgreSQL target cannot store";
            }
        }
        for (int i = 0; i < promotedSlots.length; i++) {
            Cap c = promotedValue(i);
            if ((c.kind == Cap.STRING || c.kind == Cap.CONTAINER) && scalarText(c).indexOf('\0') >= 0) {
                return "field '" + plan.promoted.get(i).path() + "' holds a 0x00 byte, which the PostgreSQL target cannot store";
            }
        }
        return null;
    }

    private Cap promotedValue(int i) {
        Cap c = caps[promotedSlots[i]];
        if (c.kind != Cap.MISSING) {
            return c;
        }
        String path = plan.promoted.get(i).path();
        for (int f = 0; f < flattenNames.length; f++) {
            if (flattenNames[f].equals(path)) {
                return caps[flattenSlots[f]];
            }
        }
        return wrapColumns != null && wrapColumns[i] != null ? wrapColumns[i] : c;
    }

    private void sortComponent(Cap c, int promotedIndex) {
        if (c == null || c.kind == Cap.MISSING || c.kind == Cap.NULLV) {
            RowPlan.keyNull(key);
        } else if ((c.kind == Cap.INT || c.kind == Cap.FLOAT) && !plan.promoted.get(promotedIndex).idField()) {
            RowPlan.keyNumber(key, c.num);
        } else {
            String s = c.kind == Cap.CONTAINER ? new String(doc.a, c.start, c.end - c.start, StandardCharsets.UTF_8)
                    : c.kind == Cap.FLOAT ? PyJson.idOfFloat(c.num) : c.text;
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            RowPlan.keyText(key, b, 0, b.length);
        }
    }

    private static void putText(Bytes rec, byte tag, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        rec.put(tag);
        rec.putInt(b.length);
        rec.put(b);
    }

    /** A partition value as text ({@code stage.scalar_text}): null for none, a number as Python writes it. */
    private String scalarText(Cap c) {
        return switch (c.kind) {
            case Cap.STRING, Cap.INT, Cap.FLOAT, Cap.BOOL -> c.text;
            case Cap.CONTAINER -> new String(doc.a, c.start, c.end - c.start, StandardCharsets.UTF_8);
            default -> null;
        };
    }

    /** A business date ({@code stage.parse_day}): an ISO date or date-time, yyyymmdd as text or a number; null when it is none. */
    static LocalDate day(Cap c) {
        String s;
        if (c.kind == Cap.STRING) {
            s = c.text.strip();
        } else if (c.kind == Cap.INT) {
            s = c.text;
        } else {
            return null;
        }
        try {
            Matcher m = YMD.matcher(s);
            if (m.matches()) {
                return LocalDate.of(Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3)));
            }
            return s.length() >= 10 ? LocalDate.parse(s.substring(0, 10)) : null;
        } catch (DateTimeException | NumberFormatException e) {
            return null;
        }
    }

    /** A 64-bit hash of an id (FNV-1a, then mixed), to count ids seen twice in a date. */
    static long hash(byte[] b) {
        long h = 0xcbf29ce484222325L;
        for (byte x : b) {
            h ^= x & 0xff;
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        h *= 0xc4ceb9fe1a85ec53L;
        return h ^ h >>> 33;
    }

    /** A second hash of the id (another basis and mix), to tell two ids apart whose {@link #hash} agrees. */
    static long hash2(byte[] b) {
        long h = 0x84222325cbf29ce4L;
        for (byte x : b) {
            h = (h ^ (x & 0xff)) * 0x9e3779b97f4a7c15L;
            h = Long.rotateLeft(h, 29);
        }
        h ^= h >>> 31;
        h *= 0xbf58476d1ce4e5b9L;
        return h ^ h >>> 29;
    }

    /** A growable list of doubles (one vector's values, reused row after row). */
    static final class DoubleList {
        double[] a = new double[1024];
        int n;

        void add(double d) {
            if (n == a.length) {
                a = java.util.Arrays.copyOf(a, n * 2);
            }
            a[n++] = d;
        }
    }

    /** The promoted columns' names, for the report. */
    List<String> promotedColumns() {
        return plan.promoted.stream().map(RowPlan.Promoted::column).toList();
    }
}
