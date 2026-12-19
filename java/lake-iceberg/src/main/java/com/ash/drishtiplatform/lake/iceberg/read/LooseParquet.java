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
package com.ash.drishtiplatform.lake.iceberg.read;

import com.ash.drishtiplatform.lake.iceberg.expr.Expr;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.meta.NameMapping;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.io.ParquetFooters;
import com.ash.drishtiplatform.lake.io.ParquetInput;
import com.ash.drishtiplatform.lake.spi.Storage;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

/**
 * A Parquet file that belongs to no table (a vendor's drop, an export), read from its own footer: its schema as an Iceberg schema
 * ({@link #schema}, by the mapping of docs/GUIDE.md "Parquet files"), its rows as the Iceberg value forms through the lake's one
 * Parquet reader ({@link ParquetRowReader}: lists in every legacy layout, maps, INT96, millisecond and nanosecond timestamps cut to
 * microseconds, decimals, UUID). Only the file's columns are read; no filter; one row group of the file is decoded at a time. A file
 * with field ids is read by id, one without by name; a file with some ids is refused, and so is a type with no JSON form (UINT64, FLOAT16,
 * INTERVAL, VARIANT, geometry) or an encrypted file, by name, before a row is read.
 */
public final class LooseParquet {

    /** A file or column the reader does not read, named. */
    public static final class Refused extends UnsupportedOperationException {
        private static final long serialVersionUID = 1L;

        Refused(String message) {
            super(message);
        }
    }

    private LooseParquet() {}

    /** The file's schema; ids are the file's own when every field has one, else 1..n depth-first; mixed ids are refused. */
    public static Schema schema(MessageType file) {
        int[] seen = new int[2];                                   // fields with an id, fields without
        int[] counter = {0};
        List<NestedField> columns = columns(file, () -> ++counter[0], seen);
        if (seen[0] > 0 && seen[1] > 0) {
            throw new Refused("Parquet file with some field ids: " + seen[0] + " of its fields have one and " + seen[1] + " have none (mixed field ids)");
        }
        if (seen[0] > 0) {
            return new Schema(0, columns(file, null, new int[2]));
        }
        return new Schema(0, columns);
    }

    /** The name mapping a file without field ids is read through; null when the file carries ids. */
    public static NameMapping mapping(MessageType file, Schema schema) {
        return hasIds(file) ? null : NameMapping.of(schema);
    }

    private static boolean hasIds(GroupType g) {
        for (org.apache.parquet.schema.Type t : g.getFields()) {
            if (t.getId() != null || !t.isPrimitive() && hasIds(t.asGroupType())) {
                return true;
            }
        }
        return false;
    }

    /** {@code next} null: the file's own ids. */
    private static List<NestedField> columns(GroupType g, Supplier<Integer> next, int[] seen) {
        List<NestedField> out = new ArrayList<>();
        for (org.apache.parquet.schema.Type f : g.getFields()) {
            out.add(field(f, f.getName(), next, seen));
        }
        return out;
    }

    private static int id(org.apache.parquet.schema.Type t, Supplier<Integer> next, int[] seen) {
        seen[t.getId() != null ? 0 : 1]++;
        return next == null ? t.getId().intValue() : next.get();
    }

    private static NestedField field(org.apache.parquet.schema.Type f, String path, Supplier<Integer> next, int[] seen) {
        if (f.isRepetition(org.apache.parquet.schema.Type.Repetition.REPEATED)) {
            throw new Refused("Parquet column " + path + " is a repeated field that is not in a LIST or MAP");
        }
        int id = id(f, next, seen);
        return new NestedField(id, f.getName(), f.isRepetition(org.apache.parquet.schema.Type.Repetition.REQUIRED), type(f, path, next, seen), null);
    }

    private static Type type(org.apache.parquet.schema.Type f, String path, Supplier<Integer> next, int[] seen) {
        if (f.isPrimitive()) {
            return primitive(f.asPrimitiveType(), path);
        }
        GroupType g = f.asGroupType();
        LogicalTypeAnnotation a = g.getLogicalTypeAnnotation();
        if (a instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation) {
            if (g.getFieldCount() != 1 || !g.getType(0).isRepetition(org.apache.parquet.schema.Type.Repetition.REPEATED)) {
                throw new Refused("Parquet column " + path + " is a LIST without its one repeated field");
            }
            org.apache.parquet.schema.Type repeated = g.getType(0);
            boolean twoLevel = repeated.isPrimitive() || repeated.asGroupType().getFieldCount() > 1 || repeated.getName().equals("array")
                    || repeated.getName().equals(g.getName() + "_tuple");
            if (twoLevel) {                                         // the repeated field is the element (an id of its own, if any)
                int id = id(repeated, next, seen);
                return new Type.ListType(id, false, elementType(repeated, path + ".element", next, seen));
            }
            org.apache.parquet.schema.Type element = repeated.asGroupType().getType(0);
            int id = id(element, next, seen);
            return new Type.ListType(id, element.isRepetition(org.apache.parquet.schema.Type.Repetition.REQUIRED), type(element, path + ".element", next, seen));
        }
        if (a instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation || a instanceof LogicalTypeAnnotation.MapKeyValueTypeAnnotation) {
            if (g.getFieldCount() != 1 || g.getType(0).isPrimitive() || g.getType(0).asGroupType().getFieldCount() < 1) {
                throw new Refused("Parquet column " + path + " is a MAP without its key_value group");
            }
            GroupType kv = g.getType(0).asGroupType();
            int keyId = id(kv.getType(0), next, seen);
            Type key = type(kv.getType(0), path + ".key", next, seen);
            if (kv.getFieldCount() < 2) {
                throw new Refused("Parquet column " + path + " is a MAP with no value");
            }
            int valueId = id(kv.getType(1), next, seen);
            Type value = type(kv.getType(1), path + ".value", next, seen);
            return new Type.MapType(keyId, key, valueId, kv.getType(1).isRepetition(org.apache.parquet.schema.Type.Repetition.REQUIRED), value);
        }
        if (a != null) {
            throw new Refused("Parquet column " + path + " is " + a + " (not read)");
        }
        List<NestedField> children = new ArrayList<>();
        for (org.apache.parquet.schema.Type c : g.getFields()) {
            children.add(field(c, path + "." + c.getName(), next, seen));
        }
        return new Type.Struct(children);
    }

    /** The element of a two-level list: the repeated field itself (a primitive), or a group of fields, which is a struct. */
    private static Type elementType(org.apache.parquet.schema.Type repeated, String path, Supplier<Integer> next, int[] seen) {
        if (repeated.isPrimitive()) {
            return primitive(repeated.asPrimitiveType(), path);
        }
        GroupType g = repeated.asGroupType();
        List<NestedField> children = new ArrayList<>();
        for (org.apache.parquet.schema.Type c : g.getFields()) {
            children.add(field(c, path + "." + c.getName(), next, seen));
        }
        return new Type.Struct(children);
    }

    private static Type primitive(PrimitiveType p, String path) {
        LogicalTypeAnnotation a = p.getLogicalTypeAnnotation();
        PrimitiveType.PrimitiveTypeName n = p.getPrimitiveTypeName();
        if (a instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation d) {
            return Type.Primitive.decimal(d.getPrecision(), d.getScale());
        }
        switch (n) {
            case BOOLEAN -> {
                return Type.Primitive.BOOLEAN;
            }
            case INT32 -> {
                if (a == null) {
                    return Type.Primitive.INT;
                }
                if (a instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation i) {
                    return i.getBitWidth() == 32 && !i.isSigned() ? Type.Primitive.LONG : Type.Primitive.INT;
                }
                if (a instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                    return Type.Primitive.DATE;
                }
                if (a instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    return Type.Primitive.TIME;
                }
            }
            case INT64 -> {
                if (a == null) {
                    return Type.Primitive.LONG;
                }
                if (a instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation i) {
                    if (!i.isSigned()) {
                        throw new Refused("Parquet column " + path + " is UINT64 (not read: it does not fit a signed 64-bit number)");
                    }
                    return Type.Primitive.LONG;
                }
                if (a instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    return Type.Primitive.TIME;
                }
                if (a instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation t) {
                    return t.isAdjustedToUTC() ? Type.Primitive.TIMESTAMPTZ : Type.Primitive.TIMESTAMP;
                }
            }
            case INT96 -> {
                return Type.Primitive.TIMESTAMPTZ;
            }
            case FLOAT -> {
                if (a == null) {
                    return Type.Primitive.FLOAT;
                }
            }
            case DOUBLE -> {
                if (a == null) {
                    return Type.Primitive.DOUBLE;
                }
            }
            case BINARY -> {
                if (a == null || a instanceof LogicalTypeAnnotation.BsonLogicalTypeAnnotation) {
                    return Type.Primitive.BINARY;
                }
                if (a instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation || a instanceof LogicalTypeAnnotation.EnumLogicalTypeAnnotation
                        || a instanceof LogicalTypeAnnotation.JsonLogicalTypeAnnotation) {
                    return Type.Primitive.STRING;
                }
            }
            case FIXED_LEN_BYTE_ARRAY -> {
                if (a == null) {
                    return Type.Primitive.fixed(p.getTypeLength());
                }
                if (a instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation) {
                    return Type.Primitive.UUID;
                }
            }
        }
        String what = a == null ? n.name() : a instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation ? "FLOAT16"
                : a instanceof LogicalTypeAnnotation.IntervalLogicalTypeAnnotation ? "INTERVAL" : a.toString();
        throw new Refused("Parquet column " + path + " is " + what + " (not read)");
    }

    /** Decimal columns (at any depth) with more than 15 digits: their values are held as doubles in a document. */
    public static int wideDecimals(Schema schema) {
        return wide(schema.asStruct());
    }

    private static int wide(Type t) {
        return switch (t) {
            case Type.Primitive p -> p.id() == Type.Id.DECIMAL && p.precision() > 15 ? 1 : 0;
            case Type.Struct s -> s.fields().stream().mapToInt(f -> wide(f.type())).sum();
            case Type.ListType l -> wide(l.element());
            case Type.MapType m -> wide(m.key()) + wide(m.value());
        };
    }

    /** Opens {@code path} (a file of {@code length} bytes, or negative when unknown) for reading rows. */
    public static Rows open(FileAccess io, String path, long length) throws IOException {
        String resolved = io.resolve(path);
        Storage storage = io.storage(resolved);
        InputFile in = ParquetInput.of(storage, resolved, length);
        long len = in.getLength();
        ParquetFooters footers = ParquetFooters.of(io.runtime());
        ParquetMetadata footer;
        try (SeekableInputStream s = in.newStream()) {
            byte[] magic = new byte[4];
            s.readFully(magic);
            if (!(magic[0] == 'P' && magic[1] == 'A' && magic[2] == 'R' && magic[3] == '1')) {
                throw new Refused(path + ": " + (magic[0] == 'P' && magic[1] == 'A' && magic[2] == 'R' && magic[3] == 'E'
                        ? "an encrypted Parquet file (not read)" : "not a Parquet file (it does not start with PAR1)"));
            }
            footer = footers.footer(resolved, len, in, s, ParquetFooters.options(io.codecs()).build());
        }
        MessageType file = footer.getFileMetaData().getSchema();
        Schema schema = schema(file);
        return new Rows(new ParquetRowReader(in, resolved, len, schema.columns(), mapping(file, schema), Map.of(), Expr.TRUE, io.codecs(), footers, false),
                schema, footer);
    }

    /** The rows of one file, in order. Used by one thread. */
    public static final class Rows implements Closeable {
        private final ParquetRowReader reader;
        private final Schema schema;
        private final long rows;
        private final long largestGroupBytes;
        private final long[] nanosCut = new long[1];

        Rows(ParquetRowReader reader, Schema schema, ParquetMetadata footer) {
            this.reader = reader;
            this.schema = schema;
            long n = 0;
            long big = 0;
            for (BlockMetaData b : footer.getBlocks()) {
                n += b.getRowCount();
                big = Math.max(big, b.getTotalByteSize());
            }
            this.rows = n;
            this.largestGroupBytes = big;
        }

        public Schema schema() {
            return schema;
        }

        /** The rows the footer says the file holds. */
        public long rowCount() {
            return rows;
        }

        /** The uncompressed bytes of the file's largest row group (what a reader holds of it). */
        public long largestRowGroupBytes() {
            return largestGroupBytes;
        }

        /** Nanosecond values read so far that were cut to microseconds. */
        public long nanosecondsCut() {
            return nanosCut[0];
        }

        /** The next row's values (one per top-level column, the Iceberg value forms) into {@code into}; false at the end of the file. */
        public boolean next(Object[] into) {
            if (!reader.hasNext()) {
                return false;
            }
            Converters.NANOS_CUT.set(nanosCut);
            try {
                Object[] v = reader.next().values();
                System.arraycopy(v, 0, into, 0, Math.min(v.length, into.length));
            } finally {
                Converters.NANOS_CUT.remove();
            }
            return true;
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }
}
