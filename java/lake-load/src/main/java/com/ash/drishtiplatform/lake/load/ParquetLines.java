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

import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.read.LooseParquet;
import com.ash.drishtiplatform.lake.iceberg.table.IcebergColumns;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.io.read.ShapeField;
import com.ash.drishtiplatform.lake.io.read.ShapedDocument;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;

/**
 * A Parquet file as JSON Lines (docs/GUIDE.md, "Parquet files"): one row, one compact JSON object, UTF-8, {@code \n}. The values are
 * {@link ShapedDocument}'s, the one rule that turns a typed row into JSON for every store's foreign reads, over the fields the file's schema
 * gives ({@link LooseParquet}); keys keep the file's column order and a null column is kept as {@code null}. The rule defines what a
 * Parquet row means, not how it is carried: a faster reader may replace {@link LooseParquet.Rows} provided the twins of tck/cases stay equal.
 * One row's text is held at a time, never a row group's. Used by one thread.
 */
final class ParquetLines extends InputStream {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ShapedDocument.Options EXACT = new ShapedDocument.Options(false, false);

    private final LooseParquet.Rows rows;
    private final String name;
    private final List<NestedField> columns;
    private final ShapeField[] fields;
    private final boolean[] floating;
    private final Object[] row;
    private final ParquetStats stats;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream(1024);
    private byte[] bytes = new byte[0];
    private int at;
    private long n;
    private long cutBefore;

    private ParquetLines(LooseParquet.Rows rows, String name, ParquetStats stats) {
        this.rows = rows;
        this.name = name;
        this.stats = stats;
        Schema schema = rows.schema();
        this.columns = schema.columns();
        this.fields = new ShapeField[columns.size()];
        this.floating = new boolean[columns.size()];
        for (int i = 0; i < fields.length; i++) {
            fields[i] = IcebergColumns.shape(columns.get(i).name(), columns.get(i).type());
            floating[i] = hasFloating(columns.get(i).type());
        }
        this.row = new Object[fields.length];
    }

    /** Opens {@code path} (a file of {@code length} bytes) as JSON Lines; {@code stats} (may be null) is told what was read. */
    static ParquetLines open(FileAccess io, String path, long length, ParquetStats stats) throws IOException {
        LooseParquet.Rows rows;
        try {
            rows = LooseParquet.open(io, path, length);
        } catch (LooseParquet.Refused e) {
            throw new Loader.LoadException(e.getMessage());          // a refusal of the file's own: its words, as for any input the loader refuses
        }
        ParquetStats s = stats == null ? new ParquetStats() : stats;
        s.files.increment();
        s.wideDecimals.add(LooseParquet.wideDecimals(rows.schema()));
        s.largestGroupBytes.accumulateAndGet(rows.largestRowGroupBytes(), Math::max);
        return new ParquetLines(rows, Inputs.name(path), s);
    }

    /** The rows the footer says the file holds. */
    long rowCount() {
        return rows.rowCount();
    }

    private static boolean hasFloating(Type t) {
        return switch (t) {
            case Type.Primitive p -> p.id() == Type.Id.FLOAT || p.id() == Type.Id.DOUBLE;
            case Type.Struct s -> s.fields().stream().anyMatch(f -> hasFloating(f.type()));
            case Type.ListType l -> hasFloating(l.element());
            case Type.MapType m -> hasFloating(m.key()) || hasFloating(m.value());
        };
    }

    private static long nonFinite(Object v) {
        return switch (v) {
            case null -> 0;
            case Double d -> Double.isFinite(d) ? 0 : 1;
            case Float f -> Float.isFinite(f) ? 0 : 1;
            case Object[] a -> {
                long c = 0;
                for (Object x : a) {
                    c += nonFinite(x);
                }
                yield c;
            }
            case List<?> l -> {
                long c = 0;
                for (Object x : l) {
                    c += nonFinite(x);
                }
                yield c;
            }
            case Map<?, ?> m -> {
                long c = 0;
                for (Map.Entry<?, ?> e : m.entrySet()) {
                    c += nonFinite(e.getKey()) + nonFinite(e.getValue());
                }
                yield c;
            }
            default -> 0;
        };
    }

    /** The next row as a line in {@code bytes}; false at the end of the file. */
    private boolean fill() throws IOException {
        if (!rows.next(row)) {
            long cut = rows.nanosecondsCut();
            stats.nanosCut.add(cut - cutBefore);
            cutBefore = cut;
            return false;
        }
        n++;
        ObjectNode o = JsonNodeFactory.instance.objectNode();
        for (int i = 0; i < fields.length; i++) {
            try {
                if (floating[i]) {
                    stats.nonFinite.add(nonFinite(row[i]));
                }
                JsonNode v = ShapedDocument.value(fields[i], row[i], EXACT);
                o.set(columns.get(i).name(), v == null ? JsonNodeFactory.instance.nullNode() : v);
            } catch (IllegalArgumentException e) {
                throw new Loader.LoadException(name + ": column " + columns.get(i).name() + " row " + n + ": " + e.getMessage());
            }
        }
        line.reset();
        JSON.writeValue(line, o);
        line.write('\n');
        bytes = line.toByteArray();
        at = 0;
        stats.rows.increment();
        return true;
    }

    @Override
    public int read() throws IOException {
        while (at >= bytes.length) {
            if (!fill()) {
                return -1;
            }
        }
        return bytes[at++] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (len == 0) {
            return 0;
        }
        int done = 0;
        while (done < len) {
            if (at >= bytes.length && !fill()) {
                break;
            }
            int k = Math.min(len - done, bytes.length - at);
            System.arraycopy(bytes, at, b, off + done, k);
            at += k;
            done += k;
        }
        return done == 0 ? -1 : done;
    }

    @Override
    public void close() throws IOException {
        rows.close();
    }
}
