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
package com.ash.drishtiplatform.lake.delta;

import com.ash.drishtiplatform.lake.io.NativeCodecs;
import com.ash.drishtiplatform.lake.io.ParquetFooters;
import com.ash.drishtiplatform.lake.io.S3Settings;
import com.ash.drishtiplatform.lake.spi.Storage;
import io.delta.kernel.defaults.engine.DefaultExpressionHandler;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ExpressionHandler;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.utils.FileStatus;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;

/**
 * A Delta Kernel {@link Engine} that never touches Hadoop's file systems: local disk through {@code java.nio}
 * (Windows drive letters, backslashes and UNC shares included, so no {@code winutils.exe}), S3 through the AWS SDK v2,
 * Parquet through parquet-java over the engine's own input files with its own page decompression, commit JSON and
 * expressions through Kernel's Hadoop-free handlers. It only reads: the server never writes a Delta table (the loaders
 * do: {@code lake build} through {@link com.ash.drishtiplatform.lake.delta.write.LakeWriter}, a separate process, or delta-rs).
 *
 * <p>One engine serves every read of a connector, from any number of threads: its handlers are stateless, each read
 * opens its own streams, and the S3 client is shared. {@link #close()} releases the S3 client.
 *
 * <p>Settings (the Delta connector's): {@code s3.endpoint}, {@code s3.access-key}, {@code s3.secret-key},
 * {@code s3.region}, {@code s3.path-style}, {@code s3.read-block-kb} (1024: the smallest ranged GET); Kernel's tuning
 * keys as {@code kernel.<key>} or, as for the Hadoop engine, {@code hadoop.<key>} (e.g.
 * {@code kernel.delta.kernel.default.parquet.reader.batch-size}).
 */
public final class NativeEngine implements Engine, AutoCloseable {

    /** Forgets the parsed Parquet footers {@code runtime} keeps across reads (a purge of a connector's caches). */
    public static void purgeFooterCache(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        ParquetFooters.of(runtime).purge();
    }


    private static final int LZ4_FILES_REMEMBERED = 20_000;

    private final NativeFileIO io;
    private final Map<String, Boolean> lz4Files = new ConcurrentHashMap<>();
    private final FileSystemClient fileSystem;
    private final JsonHandler json;
    private final ParquetHandler parquet;
    private final ExpressionHandler expressions;

    private NativeEngine(NativeFileIO io) {
        this.io = io;
        this.fileSystem = new NativeFileSystemClient(io);
        this.json = new NativeJsonHandler(io);
        this.parquet = new NativeParquetHandler(io);
        this.expressions = new DefaultExpressionHandler();
    }

    /** An engine for the connector settings {@code settings} (see the class comment). */
    public static NativeEngine create(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> settings) {
        Map<String, String> conf = new HashMap<>();
        settings.forEach((k, v) -> {
            if (k.startsWith("hadoop.")) {
                conf.put(k.substring(7), v);
            }
        });
        settings.forEach((k, v) -> {
            if (k.startsWith("kernel.")) {
                conf.put(k.substring(7), v);                     // kernel.* wins over hadoop.* for the same key
            }
        });
        String lz4 = settings.get("lz4-decoder");               // safe (pure Java, the default) or fast (JNI when present)
        if (lz4 != null) {
            conf.put(NativeCodecs.LZ4_DECODER, lz4);
        }
        return new NativeEngine(new NativeFileIO(runtime, S3Settings.from(runtime, settings), conf));
    }

    /** The TLS material of the S3 endpoint ({@code tls.*}), or null. */
    public com.ash.drishtiplatform.tools.net.TlsMaterial tls() {
        return io.tls();
    }

    /** The outbound proxy of the S3 endpoint, {@code none} when it is reached directly. */
    public com.ash.drishtiplatform.tools.net.ProxySettings proxy() {
        return io.proxy();
    }

    /** An engine with default settings: local disk, and S3 with the AWS credential and region chains. */
    public static NativeEngine create(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        return create(runtime, Map.of());
    }

    /** Whether an engine reads {@code path} with no provider registered: local paths and {@code file:}, {@code s3:}, {@code s3a:}, {@code s3n:} URIs. */
    public static boolean supports(String path) {
        return NativeFileIO.supports(path);
    }

    /** Whether this engine reads {@code path}: the built-in schemes and its runtime's providers'. */
    public boolean reads(String path) {
        return io.reads(path);
    }

    /**
     * Whether any column chunk of the Parquet file is compressed with the deprecated {@code LZ4} codec (read from its
     * footer, remembered per file: Parquet files are immutable). False when the footer cannot be read: the caller's own
     * read then reports the real problem.
     */
    public boolean usesLz4(FileStatus file) {
        String key = file.getPath() + "@" + file.getSize();
        Boolean known = lz4Files.get(key);
        if (known != null) {
            return known;
        }
        boolean uses;
        try {
            uses = ParquetBatches.codecs(io, file).contains(CompressionCodecName.LZ4);
        } catch (IOException | RuntimeException e) {
            return false;                                          // not remembered: the next read tries again
        }
        if (lz4Files.size() >= LZ4_FILES_REMEMBERED) {
            lz4Files.clear();                                      // bounded: forget everything, footers are cheap to read again
        }
        lz4Files.put(key, uses);
        return uses;
    }

    /** The uncompressed bytes of each row group of a Parquet data file, in file order (from its footer, which is cached). */
    public long[] rowGroups(FileStatus file) throws IOException {
        return ParquetBatches.rowGroups(io, file);
    }

    /**
     * The row groups {@code [from, to)} of a Parquet data file as column batches of {@code schema}'s columns only, in file order, as
     * {@link #getParquetHandler()} reads the whole file: parts of one file may be read on several threads at once and put back in order
     * (VAR_GUIDE.md section 27a.6).
     */
    public io.delta.kernel.utils.CloseableIterator<io.delta.kernel.data.ColumnarBatch> readRowGroups(FileStatus file,
            io.delta.kernel.types.StructType schema, int from, int to) {
        return new ParquetBatches(io, file, schema, java.util.Optional.empty(),
                io.getConf(NativeParquetHandler.BATCH_SIZE).map(Integer::valueOf).orElse(1024), from, to);
    }

    /** Listing and reading for {@code path} (the connector lists a lake's tables with it). */
    public Storage storage(String path) {
        return io.storage(path);
    }

    @Override
    public ExpressionHandler getExpressionHandler() {
        return expressions;
    }

    @Override
    public JsonHandler getJsonHandler() {
        return json;
    }

    @Override
    public FileSystemClient getFileSystemClient() {
        return fileSystem;
    }

    @Override
    public ParquetHandler getParquetHandler() {
        return parquet;
    }

    @Override
    public void close() {
        io.close();
    }

    @Override
    public String toString() {
        return "NativeEngine";
    }
}
