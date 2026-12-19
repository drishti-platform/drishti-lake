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

import com.ash.drishtiplatform.lake.files.JsonShapes;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.read.LooseParquet;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.iceberg.write.ParquetDataWriter;
import com.ash.drishtiplatform.lake.io.read.ShapeField;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.Storage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Standalone Parquet files (docs/GUIDE.md, "Parquet files"): a Parquet file read as JSON Lines by the lake's one rule
 * ({@link ParquetLines}), and JSON Lines written as a Parquet file by the lake's writer. An input and output format beside JSON Lines, never
 * a store: the loader reads a {@code .parquet} input through the same rule, and only {@code ParquetTool} and this class write one.
 */
public final class ParquetFiles {

    private static final ObjectMapper JSON = new ObjectMapper();

    private ParquetFiles() {}

    /**
     * How to write: {@code codec} ({@code zstd}, {@code snappy}, {@code gzip}, {@code uncompressed}), {@code rowGroupMb} (the size of a row
     * group, which a writer holds in memory), {@code sample} (the lines the schema is inferred from; 0: every line, the default, so a field first
     * seen late cannot refuse the file).
     */
    public record WriteOptions(String codec, int rowGroupMb, int sample) {
        public static WriteOptions defaults() {
            return new WriteOptions("zstd", 16, 0);
        }
    }

    /** The file's columns as the product's types. */
    public static Columns columns(FileAccess io, String path) throws IOException {
        try (LooseParquet.Rows r = LooseParquet.open(io, path, -1)) {
            return IcebergColumns.columns(r.schema());
        }
    }

    /** The rows the file's footer says it holds. */
    public static long rows(FileAccess io, String path) throws IOException {
        try (LooseParquet.Rows r = LooseParquet.open(io, path, -1)) {
            return r.rowCount();
        }
    }

    /** The file as UTF-8 JSON Lines (one row a line, by the rule of docs/GUIDE.md); closing the stream closes the file. */
    public static InputStream lines(FileAccess io, String path) throws IOException {
        return ParquetLines.open(io, path, -1, null);
    }

    /**
     * Writes {@code jsonl} (JSON Lines, plain, gzip or zstd) as the Parquet file {@code path}; returns the rows written. The schema is inferred
     * from the first {@code sample} lines (all of them when 0) by the files store's rule ({@link JsonShapes}: boolean, long, double, date,
     * instant with a zone, string, struct, list), a whole number widened to double where the lines also hold fractions; a line that does not
     * fit the schema refuses the file by line and field, and no partial file is left.
     */
    public static long write(FileAccess io, String path, Path jsonl, WriteOptions o) throws IOException {
        Map<String, ShapeField> seen = new LinkedHashMap<>();
        long line = 0;
        try (BufferedReader r = reader(io.runtime(), jsonl)) {
            for (String l = r.readLine(); l != null; l = r.readLine()) {
                line++;
                if (l.isBlank()) {
                    continue;
                }
                if (o.sample() > 0 && line > o.sample()) {
                    break;
                }
                JsonNode n = parse(l, jsonl, line);
                for (var e = n.fields(); e.hasNext(); ) {
                    var f = e.next();
                    merge(seen, f.getKey(), infer(f.getKey(), f.getValue(), jsonl, line, f.getKey()), jsonl, line, f.getValue().isNull());
                }
            }
        }
        if (seen.isEmpty()) {
            throw new IOException(jsonl.getFileName() + ": no JSON object to write (an empty file has no columns)");
        }
        int[] ids = {0};
        List<NestedField> cols = new ArrayList<>();
        for (ShapeField f : seen.values()) {
            cols.add(field(f, ids, f.name(), jsonl));
        }
        Schema schema = new Schema(0, cols);
        String target = path.startsWith("file:") || !com.ash.drishtiplatform.lake.io.LocalPaths.isLocal(path) ? path : Inputs.uri(path);
        String part = target + ".part-" + UUID.randomUUID();
        Storage storage = io.storage(io.resolve(target));
        Map<String, String> props = Map.of("write.parquet.compression-codec", o.codec().toLowerCase(Locale.ROOT),
                "write.parquet.row-group-size-bytes", String.valueOf((long) o.rowGroupMb() << 20));
        long written = 0;
        boolean done = false;
        try {
            try (ParquetDataWriter w = new ParquetDataWriter(io, part, schema, props, 0, new Object[0], null); BufferedReader r = reader(io.runtime(), jsonl)) {
                long at = 0;
                for (String l = r.readLine(); l != null; l = r.readLine()) {
                    at++;
                    if (l.isBlank()) {
                        continue;
                    }
                    JsonNode n = parse(l, jsonl, at);
                    Object[] row = new Object[cols.size()];
                    for (var e = n.fields(); e.hasNext(); ) {
                        var f = e.next();
                        int i = indexOf(cols, f.getKey());
                        if (i < 0) {
                            throw refuse(jsonl, at, f.getKey(), "a field the first " + o.sample() + " lines did not have");
                        }
                        row[i] = value(cols.get(i).type(), f.getValue(), jsonl, at, f.getKey());
                    }
                    w.write(row);
                    written++;
                }
            }
            String from = io.resolve(part);
            storage.publish(from, io.resolve(target));
            done = true;
        } finally {
            try {
                storage.delete(io.resolve(part));
            } catch (IOException | RuntimeException ignored) {
                // no part was made, or it is already gone
            }
            if (!done) {
                written = 0;
            }
        }
        return written;
    }

    private static int indexOf(List<NestedField> cols, String name) {
        for (int i = 0; i < cols.size(); i++) {
            if (cols.get(i).name().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    private static BufferedReader reader(com.ash.drishtiplatform.lake.LakeRuntime runtime, Path file) throws IOException {
        return new BufferedReader(new InputStreamReader(FileRows.plain(runtime, file), StandardCharsets.UTF_8), 1 << 20);
    }

    private static JsonNode parse(String l, Path file, long line) throws IOException {
        JsonNode n;
        try {
            n = JSON.readTree(l);
        } catch (IOException e) {
            throw new IOException(file.getFileName() + ":" + line + ": not JSON (" + e.getMessage() + ")");
        }
        if (n == null || !n.isObject()) {
            throw new IOException(file.getFileName() + ":" + line + ": not a JSON object");
        }
        return n;
    }

    private static IOException refuse(Path file, long line, String field, String why) {
        return new IOException(file.getFileName() + ":" + line + ": field " + field + ": " + why);
    }

    // ---- the schema: the kinds seen, merged -----------------------------------------------------------------------------------------

    /**
     * A value's field by {@link JsonShapes#infer}, except that an array's element kind is merged over every element (not the first non-null one
     * only), and an object's fields likewise: the schema of a list of structs is the union of its elements' fields.
     */
    private static ShapeField infer(String name, JsonNode v, Path file, long line, String path) throws IOException {
        if (v.isObject()) {
            Map<String, ShapeField> kids = new LinkedHashMap<>();
            for (var e = v.fields(); e.hasNext(); ) {
                var f = e.next();
                merge(kids, f.getKey(), infer(f.getKey(), f.getValue(), file, line, path + "." + f.getKey()), file, line, f.getValue().isNull());
            }
            return new ShapeField(name, ShapeField.Kind.STRUCT, 0, new ArrayList<>(kids.values()));
        }
        if (v.isArray()) {
            ShapeField element = null;
            for (JsonNode e : v) {
                if (!e.isNull()) {
                    ShapeField x = infer("element", e, file, line, path + ".element");
                    element = element == null ? x : combine(element, x, file, line, path + ".element");
                }
            }
            return new ShapeField(name, ShapeField.Kind.LIST, 0, List.of(element == null ? ShapeField.of("element", ShapeField.Kind.STRING) : element));
        }
        return JsonShapes.infer(name, v);
    }

    /** A field seen only as null so far is marked by scale -1 (as the files store marks it) until a value shows its kind. */
    private static void merge(Map<String, ShapeField> into, String name, ShapeField f, Path file, long line, boolean isNull) throws IOException {
        ShapeField had = into.get(name);
        ShapeField add = isNull ? new ShapeField(name, ShapeField.Kind.STRING, -1, List.of()) : f;
        into.put(name, had == null ? add : combine(had, add, file, line, name));
    }

    private static ShapeField combine(ShapeField a, ShapeField b, Path file, long line, String path) throws IOException {
        if (a.scale() == -1) {
            return b;
        }
        if (b.scale() == -1) {
            return a;
        }
        ShapeField.Kind x = a.kind();
        ShapeField.Kind y = b.kind();
        if (x == y) {
            if (x == ShapeField.Kind.STRUCT) {
                Map<String, ShapeField> kids = new LinkedHashMap<>();
                for (ShapeField c : a.children()) {
                    kids.put(c.name(), c);
                }
                for (ShapeField c : b.children()) {
                    kids.put(c.name(), kids.containsKey(c.name()) ? combine(kids.get(c.name()), c, file, line, path + "." + c.name()) : c);
                }
                return new ShapeField(a.name(), x, 0, new ArrayList<>(kids.values()));
            }
            if (x == ShapeField.Kind.LIST) {
                return new ShapeField(a.name(), x, 0, List.of(combine(a.children().get(0), b.children().get(0), file, line, path + ".element")));
            }
            return a;
        }
        if (x == ShapeField.Kind.LONG && y == ShapeField.Kind.DOUBLE || x == ShapeField.Kind.DOUBLE && y == ShapeField.Kind.LONG) {
            return ShapeField.of(a.name(), ShapeField.Kind.DOUBLE);                       // whole numbers and fractions: doubles
        }
        if (text(x) && text(y)) {
            return ShapeField.of(a.name(), ShapeField.Kind.STRING);                       // a date, an instant and other text: text
        }
        throw refuse(file, line, path, "a " + y.name().toLowerCase(Locale.ROOT) + " value where earlier lines had a " + x.name().toLowerCase(Locale.ROOT));
    }

    private static boolean text(ShapeField.Kind k) {
        return k == ShapeField.Kind.STRING || k == ShapeField.Kind.DATE || k == ShapeField.Kind.TIMESTAMPTZ;
    }

    // ---- the Iceberg schema and the writer's values ----------------------------------------------------------------------------------

    private static NestedField field(ShapeField f, int[] ids, String path, Path file) throws IOException {
        int id = ++ids[0];
        return NestedField.optional(id, f.name(), type(f, ids, path, file));
    }

    private static Type type(ShapeField f, int[] ids, String path, Path file) throws IOException {
        switch (f.kind()) {
            case BOOLEAN:
                return Type.Primitive.BOOLEAN;
            case LONG:
                return Type.Primitive.LONG;
            case DOUBLE:
                return Type.Primitive.DOUBLE;
            case DATE:
                return Type.Primitive.DATE;
            case TIMESTAMPTZ:
                return Type.Primitive.TIMESTAMPTZ;
            case STRUCT: {
                if (f.children().isEmpty()) {
                    throw new IOException(file.getFileName() + ": field " + path + " is an empty object in every line (a Parquet group needs a field)");
                }
                List<NestedField> kids = new ArrayList<>();
                for (ShapeField c : f.children()) {
                    kids.add(field(c, ids, path + "." + c.name(), file));
                }
                return new Type.Struct(kids);
            }
            case LIST: {
                int id = ++ids[0];
                return new Type.ListType(id, false, type(f.children().get(0), ids, path + ".element", file));
            }
            default:
                return Type.Primitive.STRING;
        }
    }

    private static Object value(Type t, JsonNode v, Path file, long line, String path) throws IOException {
        if (v == null || v.isNull()) {
            return null;
        }
        switch (t) {
            case Type.Primitive p -> {
                switch (p.id()) {
                    case BOOLEAN -> {
                        if (v.isBoolean()) {
                            return v.booleanValue();
                        }
                    }
                    case LONG -> {
                        if (v.isIntegralNumber() && v.canConvertToLong()) {
                            return v.longValue();
                        }
                    }
                    case DOUBLE -> {
                        if (v.isNumber()) {
                            return v.doubleValue();
                        }
                    }
                    case DATE -> {
                        Integer d = v.isTextual() && JsonShapes.DATE.matcher(v.asText()).matches() ? JsonShapes.date(v.asText()) : null;
                        if (d != null) {
                            return d;
                        }
                    }
                    case TIMESTAMPTZ -> {
                        Long m = v.isTextual() ? JsonShapes.instant(v.asText()) : null;
                        if (m != null) {
                            return m;
                        }
                    }
                    default -> {
                        if (v.isTextual()) {
                            return v.asText();
                        }
                    }
                }
                throw refuse(file, line, path, "the value " + brief(v) + " does not fit the " + p + " the lines before it gave (the schema is inferred from the first lines; "
                        + "--sample 0 reads them all)");
            }
            case Type.Struct s -> {
                if (!v.isObject()) {
                    throw refuse(file, line, path, "the value " + brief(v) + " is not an object");
                }
                Object[] out = new Object[s.fields().size()];
                for (var e = v.fields(); e.hasNext(); ) {
                    var f = e.next();
                    int i = indexOf(s.fields(), f.getKey());
                    if (i < 0) {
                        throw refuse(file, line, path + "." + f.getKey(), "a field the lines used to infer the schema did not have");
                    }
                    out[i] = value(s.fields().get(i).type(), f.getValue(), file, line, path + "." + f.getKey());
                }
                return out;
            }
            case Type.ListType l -> {
                if (!v.isArray()) {
                    throw refuse(file, line, path, "the value " + brief(v) + " is not an array");
                }
                List<Object> out = new ArrayList<>(v.size());
                for (JsonNode x : v) {
                    out.add(value(l.element(), x, file, line, path + ".element"));
                }
                return out;
            }
            default -> throw new IllegalStateException("no such type " + t);
        }
    }

    private static String brief(JsonNode v) {
        String s = v.toString();
        return s.length() > 40 ? s.substring(0, 37) + "..." : s;
    }
}
