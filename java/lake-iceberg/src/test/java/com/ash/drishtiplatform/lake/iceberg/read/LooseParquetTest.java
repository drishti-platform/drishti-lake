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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.meta.Bridge;
import com.ash.drishtiplatform.lake.iceberg.types.NestedField;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import com.ash.drishtiplatform.lake.iceberg.types.Type;
import com.ash.drishtiplatform.lake.io.ParquetFooters;
import com.ash.drishtiplatform.lake.io.ParquetInput;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.types.Types;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Loose Parquet files read from their own footers (tck/fixtures/parquet, written by pyarrow: tools/tck/make_parquet_fixtures.py): the schema
 * against Apache Iceberg's own conversion of the same footer, the value forms, field ids and name mapping, the files that are refused by name.
 */
class LooseParquetTest {

    static final Path FIX = Path.of(System.getProperty("user.dir")).resolve("../../tck/fixtures/parquet").normalize();
    static final Path ICEBERG = Path.of(System.getProperty("user.dir")).resolve("src/test/resources/iceberg-fixtures");
    /** The fields of the corpus (tck/fixtures/parquet + the Iceberg fixtures) whose Parquet type is TIMESTAMP(NANOS): Iceberg 1.12 gives them the v3 type. */
    static final int REWRITTEN_FIELDS = 1;   // types.parquet ts_ns

    private final LakeRuntime runtime = LakeRuntime.fromProcess();

    private MessageType footer(Path file) throws Exception {
        try (FileAccess io = FileAccess.local(runtime)) {
            String p = file.toUri().toString();
            var in = ParquetInput.of(io.storage(p), p, Files.size(file));
            try (ParquetFileReader r = ParquetFileReader.open(in, ParquetFooters.options(io.codecs()).build())) {
                return r.getFooter().getFileMetaData().getSchema();
            }
        }
    }

    private LooseParquet.Rows open(FileAccess io, Path file) throws Exception {
        return LooseParquet.open(io, file.toUri().toString(), Files.size(file));
    }

    private List<Object[]> read(Path file) throws Exception {
        try (FileAccess io = FileAccess.local(runtime); LooseParquet.Rows r = open(io, file)) {
            List<Object[]> out = new ArrayList<>();
            Object[] row = new Object[r.schema().columns().size()];
            while (r.next(row)) {
                out.add(row.clone());
            }
            assertThat((long) out.size()).isEqualTo(r.rowCount());
            return out;
        }
    }

    /** A schema's shape without ids: names, kinds, nesting (a list's element and a map's key and value as children). */
    private static String shape(Type t) {
        return switch (t) {
            case Type.Primitive p -> p.toString();
            case Type.Struct s -> "struct<" + String.join(",", s.fields().stream().map(f -> f.name() + ":" + shape(f.type())).toList()) + ">";
            case Type.ListType l -> "list<" + shape(l.element()) + ">";
            case Type.MapType m -> "map<" + shape(m.key()) + "," + shape(m.value()) + ">";
        };
    }

    private static String shape(Schema s) {
        return shape(s.asStruct());
    }

    /**
     * Iceberg's own conversion of a nanosecond Parquet timestamp: up to 1.10 the microsecond type, from 1.12 the format-version 3 type
     * ({@code timestamp_ns}, {@code timestamptz_ns}). The loose reader reads it as the microsecond type (its values cut, counted by
     * {@code nanosecondsCut}), so the comparison takes Iceberg's answer in microseconds; every other type is left as Iceberg gives it.
     * The leaf name of every field it rewrites is added to {@code rewritten} (the test checks each against the footer's annotation).
     */
    private static org.apache.iceberg.Schema micros(org.apache.iceberg.Schema s, List<String> rewritten) {
        return new org.apache.iceberg.Schema(s.schemaId(), micros(s.asStruct(), "", rewritten).asStructType().fields(), s.identifierFieldIds());
    }

    private static org.apache.iceberg.types.Type micros(org.apache.iceberg.types.Type t, String name, List<String> rewritten) {
        return switch (t.typeId()) {
            case TIMESTAMP_NANO -> {
                rewritten.add(name);
                yield ((Types.TimestampNanoType) t).shouldAdjustToUTC() ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone();
            }
            case STRUCT -> Types.StructType.of(t.asStructType().fields().stream()
                    .map(f -> Types.NestedField.of(f.fieldId(), f.isOptional(), f.name(), micros(f.type(), f.name(), rewritten), f.doc())).toList());
            case LIST -> {
                Types.ListType l = t.asListType();
                org.apache.iceberg.types.Type e = micros(l.elementType(), "element", rewritten);
                yield l.isElementOptional() ? Types.ListType.ofOptional(l.elementId(), e) : Types.ListType.ofRequired(l.elementId(), e);
            }
            case MAP -> {
                Types.MapType m = t.asMapType();
                org.apache.iceberg.types.Type k = micros(m.keyType(), "key", rewritten);
                org.apache.iceberg.types.Type v = micros(m.valueType(), "value", rewritten);
                yield m.isValueOptional() ? Types.MapType.ofOptional(m.keyId(), m.valueId(), k, v) : Types.MapType.ofRequired(m.keyId(), m.valueId(), k, v);
            }
            default -> t;
        };
    }

    /** The leaf names of the footer's columns annotated TIMESTAMP(NANOS), adjusted to UTC or not. */
    private static List<String> nanosLeaves(MessageType m) {
        List<String> out = new ArrayList<>();
        for (org.apache.parquet.column.ColumnDescriptor c : m.getColumns()) {
            if (c.getPrimitiveType().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation ts
                    && ts.getUnit() == LogicalTypeAnnotation.TimeUnit.NANOS) {
                String[] path = c.getPath();
                out.add(path[path.length - 1]);
            }
        }
        return out;
    }

    @Test
    void theSchemaIsWhatIcebergsOwnConversionGivesOfTheSameFooter() throws Exception {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> s = Files.list(FIX)) {
            s.filter(p -> p.toString().endsWith(".parquet")).forEach(files::add);
        }
        try (Stream<Path> s = Files.walk(ICEBERG)) {
            s.filter(p -> p.toString().endsWith(".parquet")).forEach(files::add);
        }
        assertThat(files.size()).isGreaterThan(100);
        List<String> refused = new ArrayList<>();
        int compared = 0;
        int rewrittenFields = 0;
        for (Path f : files) {
            MessageType m = footer(f);
            Schema mine;
            try {
                mine = LooseParquet.schema(m);
            } catch (LooseParquet.Refused e) {
                refused.add(f.getFileName() + ": " + e.getMessage());
                continue;
            }
            List<String> rewritten = new ArrayList<>();
            org.apache.iceberg.Schema theirs = micros(org.apache.iceberg.parquet.ParquetSchemaUtil.convert(m), rewritten);
            // every field micros rewrote is a TIMESTAMP(NANOS) column of this footer, and every such column was rewritten (leaf names, as multisets)
            assertThat(rewritten).as(f + ": the fields micros rewrote").containsExactlyInAnyOrderElementsOf(nanosLeaves(m));
            rewrittenFields += rewritten.size();
            // the two deliberate differences: a FIXED(16) annotated UUID is a uuid here (the JSON rule writes it as text), Iceberg's conversion keeps
            // fixed[16]; a nanosecond timestamp is cut to microseconds here (micros below)
            assertThat(shape(mine).replaceAll("(?<=[:<,])uuid(?=[>,])", "fixed[16]")).as(f.toString()).isEqualTo(shape(Bridge.schema(theirs)));
            compared++;
        }
        assertThat(compared).isGreaterThan(100);
        // Iceberg 1.12 maps a nanosecond timestamp to its format-version 3 type: exactly this many fields over the corpus are taken back to microseconds
        assertThat(rewrittenFields).as("fields micros rewrote over the corpus").isEqualTo(REWRITTEN_FIELDS);
        assertThat(refused).as("the files refused by design").hasSize(2);       // uint64.parquet and mixed-ids.parquet
        assertThat(refused.toString()).contains("uint64.parquet: Parquet column big is UINT64").contains("mixed-ids.parquet");
    }

    @Test
    void valuesAreIcebergsInternalForms() throws Exception {
        List<Object[]> rows = read(FIX.resolve("types.parquet"));
        assertThat(rows).hasSize(50);
        Schema schema;
        try (FileAccess io = FileAccess.local(runtime); LooseParquet.Rows r = open(io, FIX.resolve("types.parquet"))) {
            schema = r.schema();
        }
        List<String> names = schema.columns().stream().map(NestedField::name).toList();
        Object[] r1 = rows.get(1);
        assertThat(r1[names.indexOf("u32")]).isEqualTo(4_000_000_001L);                        // UINT32 is a long, not a negative int
        assertThat(r1[names.indexOf("d12")]).isEqualTo(new BigDecimal("-2876.5433"));
        assertThat(r1[names.indexOf("d38")]).isEqualTo(new BigDecimal("1234567890123457.1234567891"));
        assertThat(r1[names.indexOf("dt")]).isEqualTo(20_461);                                 // days from the epoch: 2026-01-08
        assertThat(r1[names.indexOf("ts_ms")]).isEqualTo(1_700_086_400_123_000L);              // micros
        assertThat(r1[names.indexOf("ts_ns")]).isEqualTo(-2L);                                 // -1,500 ns: floor to microseconds
        assertThat(r1[names.indexOf("uid")]).isEqualTo(new UUID(0x0123456789ABCDEFL, 0x1000001L));
        assertThat((Object[]) rows.get(3)[names.indexOf("st")]).isNull();                      // the all-null row
        assertThat(rows.get(3)[names.indexOf("id")]).isNull();
        assertThat(rows.get(2)[names.indexOf("li")]).isEqualTo(java.util.Arrays.asList(2L, null));
    }

    @Test
    void nanosecondsCutToMicrosecondsAreCounted() throws Exception {
        try (FileAccess io = FileAccess.local(runtime); LooseParquet.Rows r = open(io, FIX.resolve("types.parquet"))) {
            Object[] row = new Object[r.schema().columns().size()];
            while (r.next(row)) {
                // read to the end
            }
            assertThat(r.nanosecondsCut()).isEqualTo(39);          // 4 of every 5 rows hold a value that is not a whole microsecond; one of them is the null row
            assertThat(r.rowCount()).isEqualTo(50);
            assertThat(r.largestRowGroupBytes()).isGreaterThan(0);
            assertThat(LooseParquet.wideDecimals(r.schema())).isEqualTo(1);                      // decimal(38,10); decimal(12,4) is exact in a double
        }
    }

    @Test
    void aFileWithFieldIdsIsReadByThemAndOneWithoutByName() throws Exception {
        try (FileAccess io = FileAccess.local(runtime); LooseParquet.Rows r = open(io, FIX.resolve("with-ids.parquet"))) {
            assertThat(r.schema().columns().stream().map(NestedField::id).toList()).containsExactly(7, 9);
        }
        try (FileAccess io = FileAccess.local(runtime); LooseParquet.Rows r = open(io, FIX.resolve("types.parquet"))) {
            assertThat(r.schema().columns().get(0).id()).isEqualTo(1);                            // none: 1..n depth-first
            assertThat(r.schema().field("lst.element.b").id()).isEqualTo(r.schema().field("lst.element.a").id() + 1);
        }
        assertThat(read(FIX.resolve("with-ids.parquet")).get(2)).containsExactly(3L, null);
        Path plain = ICEBERG.resolve("fx.db/name_mapping/data/plain-no-ids.parquet");
        assertThat(read(plain)).isNotEmpty();
    }

    @Test
    void whatHasNoJsonFormIsRefusedByNameBeforeARowIsRead() throws Exception {
        assertThatThrownBy(() -> read(FIX.resolve("uint64.parquet"))).isInstanceOf(LooseParquet.Refused.class).hasMessage(
                "Parquet column big is UINT64 (not read: it does not fit a signed 64-bit number)");
        assertThatThrownBy(() -> read(FIX.resolve("mixed-ids.parquet"))).isInstanceOf(LooseParquet.Refused.class).hasMessageContaining("mixed field ids");
        Path junk = Files.createTempFile("loose", ".parquet");
        try {
            Files.writeString(junk, "{\"a\":1}\n");
            assertThatThrownBy(() -> read(junk)).isInstanceOf(LooseParquet.Refused.class).hasMessageContaining("not a Parquet file");
            Files.writeString(junk, "PARE....");
            assertThatThrownBy(() -> read(junk)).isInstanceOf(LooseParquet.Refused.class).hasMessageContaining("encrypted");
        } finally {
            Files.deleteIfExists(junk);
        }
        MessageType m = MessageTypeParser.parseMessageType("message m { optional fixed_len_byte_array(2) h (FLOAT16); optional int64 ok; }");
        assertThatThrownBy(() -> LooseParquet.schema(m)).isInstanceOf(LooseParquet.Refused.class).hasMessageContaining("column h is FLOAT16");
    }

    @Test
    void theOlderTwoLevelListLayoutIsRead(@TempDir Path dir) throws Exception {
        MessageType m = MessageTypeParser.parseMessageType(
                "message m { optional int64 id; optional group tags (LIST) { repeated binary array (UTF8); } "
                        + "optional group pairs (LIST) { repeated group pairs_tuple { optional int32 a; optional binary b (UTF8); } } }");
        Path file = dir.resolve("old-lists.parquet");
        try (FileAccess io = FileAccess.local(runtime)) {
            String p = file.toUri().toString();
            var out = ParquetInput.output(io.storage(p), p);
            try (var w = ExampleParquetWriter.builder(out).withConf(new PlainParquetConfiguration()).withType(m)
                    .withCompressionCodec(CompressionCodecName.UNCOMPRESSED).build()) {
                SimpleGroupFactory f = new SimpleGroupFactory(m);
                Group g = f.newGroup().append("id", 1L);
                g.addGroup("tags").append("array", "a");
                g.getGroup("tags", 0).append("array", "b");
                Group t = g.addGroup("pairs").addGroup("pairs_tuple");
                t.append("a", 5).append("b", "x");
                w.write(g);
                w.write(f.newGroup().append("id", 2L));
            }
        }
        LooseParquet.schema(m);
        List<Object[]> rows = read(file);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0)[1]).isEqualTo(List.of("a", "b"));
        assertThat((Object[]) ((List<?>) rows.get(0)[2]).get(0)).containsExactly(5, "x");
        assertThat(rows.get(1)[1]).isNull();
        assertThat(Map.of()).isEmpty();
    }
}
