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
package com.ash.drishtiplatform.lake.io;

import static org.assertj.core.api.Assertions.assertThat;

import com.ash.drishtiplatform.lake.LakeRuntime;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The footer cache is keyed on the file's write too: a file rewritten in place with the same length is read again. */
class ParquetFootersStampTest {

    private static final MessageType SCHEMA = Types.buildMessage().required(PrimitiveTypeName.INT64).named("alpha").named("t");

    private static void write(LocalStorage storage, Path file, String column) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveTypeName.INT64).named(column).named("t");
        Files.deleteIfExists(file);
        try (ParquetWriter<Group> w = ExampleParquetWriter.builder(ParquetInput.output(storage, file.toString())).withType(schema).build()) {
            w.write(new SimpleGroupFactory(schema).newGroup().append(column, 7L));
        }
    }

    private static String firstColumn(ParquetFooters cache, LocalStorage storage, Path file) throws IOException {
        InputFile in = ParquetInput.of(storage, file.toString(), -1);
        try (SeekableInputStream s = in.newStream()) {
            ParquetMetadata m = cache.footer(file.toString(), in.getLength(), in, s, ParquetFooters.options(null).build());
            return m.getFileMetaData().getSchema().getFields().get(0).getName();
        }
    }

    @Test
    void aSameLengthRewriteIsReadAgain(@TempDir Path dir) throws IOException {
        LocalStorage storage = new LocalStorage();
        ParquetFooters cache = ParquetFooters.of(LakeRuntime.builder().build());
        Path file = dir.resolve("t.parquet");
        write(storage, file, "alpha");
        long length = Files.size(file);
        FileTime then = Files.getLastModifiedTime(file);
        assertThat(firstColumn(cache, storage, file)).isEqualTo("alpha");
        write(storage, file, "bravo");                                       // the same length, other content
        Files.setLastModifiedTime(file, FileTime.fromMillis(then.toMillis() + 5_000));
        assertThat(Files.size(file)).as("the rewrite keeps the length").isEqualTo(length);
        assertThat(firstColumn(cache, storage, file)).as("the new footer, not the cached one").isEqualTo("bravo");
    }
}
