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
package com.ash.drishtiplatform.lake.iceberg.io;

import com.ash.drishtiplatform.lake.io.LocalPaths;
import com.ash.drishtiplatform.lake.io.LocalStorage;
import com.ash.drishtiplatform.lake.io.NativeCodecs;
import com.ash.drishtiplatform.lake.io.S3Settings;
import com.ash.drishtiplatform.lake.io.StorageRoutes;
import com.ash.drishtiplatform.lake.spi.Storage;
import java.io.IOException;
import java.util.Map;

/**
 * The engine's files: local paths and {@code file:} URIs through {@code java.nio} (Windows drive letters, backslashes
 * and UNC shares included, no {@code winutils.exe}), {@code s3://}, {@code s3a://} and {@code s3n://} through the AWS
 * SDK; nothing else ({@code abfs://}, {@code gs://}, {@code hdfs://} are refused).
 *
 * <p>Paths in a table's metadata and manifests are absolute. A table copied elsewhere (an S3 table synced to a laptop,
 * a test fixture) is read through {@code relocate}: each {@code from} prefix of a path is replaced by its {@code to}
 * before the file is opened. Thread-safe; the S3 client is made on first use and shared.
 */
public final class FileAccess implements AutoCloseable {

    private final StorageRoutes routes;
    private final Relocation relocate;
    private final NativeCodecs codecs;

    /**
     * @param runtime the runtime whose storages ({@code mem://}), options and caches this reads with
     * @param s3Settings how to reach S3 when a path asks for it
     * @param relocate path prefixes to replace ({@code s3://prod/warehouse} to {@code file:/C:/copy}), in order
     * @param lz4Decoder {@code safe} or {@code fast} (null: safe)
     */
    public FileAccess(com.ash.drishtiplatform.lake.LakeRuntime runtime, S3Settings s3Settings, Map<String, String> relocate, String lz4Decoder) {
        this(runtime, new LocalStorage(), s3Settings, Relocation.of(relocate), lz4Decoder);
    }

    /** As above, with the {@code relocate} setting already read ({@link Relocation#parse}). */
    public FileAccess(com.ash.drishtiplatform.lake.LakeRuntime runtime, S3Settings s3Settings, Relocation relocate, String lz4Decoder) {
        this(runtime, new LocalStorage(), s3Settings, relocate, lz4Decoder);
    }

    FileAccess(com.ash.drishtiplatform.lake.LakeRuntime runtime, LocalStorage local, S3Settings s3Settings, Map<String, String> relocate, String lz4Decoder) {
        this(runtime, local, s3Settings, Relocation.of(relocate), lz4Decoder);
    }

    FileAccess(com.ash.drishtiplatform.lake.LakeRuntime runtime, LocalStorage local, S3Settings s3Settings, Relocation relocate, String lz4Decoder) {
        this.routes = new StorageRoutes(runtime, local, s3Settings, "the Iceberg engine");
        this.relocate = relocate == null ? Relocation.none() : relocate;
        this.codecs = NativeCodecs.of(lz4Decoder, "drishti-iceberg", "rewrite the day with ZSTD or Snappy (IcebergMaintenance --relayout --force)");
    }

    /** Local disk only, with no relocation (tests, tools). */
    public static FileAccess local(com.ash.drishtiplatform.lake.LakeRuntime runtime) {
        return new FileAccess(runtime, S3Settings.from(runtime, Map.of()), Relocation.none(), null);
    }

    /** The runtime this reads with. */
    public com.ash.drishtiplatform.lake.LakeRuntime runtime() {
        return routes.runtime();
    }

    /** The same local disk and relocation, with other S3 credentials (a REST catalog's vended credentials). */
    public FileAccess withS3(S3Settings settings) {
        return new FileAccess(routes.runtime(), routes.local(), settings, relocate, null);
    }

    public S3Settings s3Settings() {
        return routes.s3Settings();
    }

    /** The page codecs reads and writes use. */
    public NativeCodecs codecs() {
        return codecs;
    }

    /** Whether {@code path} is read with no provider registered: local paths and {@code file:}, {@code s3:}, {@code s3a:}, {@code s3n:} URIs. */
    public static boolean supports(String path) {
        return StorageRoutes.supports(path);
    }

    /** Whether this reads {@code path}: the built-in schemes and those of the runtime's providers ({@code mem}). */
    public boolean reads(String path) {
        return routes.reads(path);
    }

    /**
     * {@code path} with the first matching {@code relocate} folder replaced (both in one form: {@link Relocation}), in the form
     * storage opens <em>literally</em>. Iceberg's file paths are opaque strings, never percent-decoded (the Apache library's
     * {@code HadoopFileIO} and {@code S3FileIO} and pyiceberg's {@code PyArrowFileIO} take them as they are): a partition folder
     * such as {@code g=a%2Fb} or {@code g=100%25}, as those writers name a value {@code a/b} or {@code 100%}, is that folder on disk.
     */
    public String resolve(String path) {
        return literal(relocate.apply(path));
    }

    /**
     * A local {@code file:} URI holding a {@code %} as the plain path it names, so local storage (which decodes a percent-encoded
     * {@code file:} URI, the form {@code java.nio} writes) opens the folder the path spells; anything else as it is.
     */
    static String literal(String path) {
        if (path != null && path.indexOf('%') >= 0 && path.regionMatches(true, 0, "file:", 0, 5)) {
            return LocalPaths.toLocal(path, false);
        }
        return path;
    }

    /** The {@code relocate} pairs this reads through (none when not set). */
    public Relocation relocation() {
        return relocate;
    }

    /** The storage serving {@code path} (after relocation: call with {@link #resolve(String)}'s result). */
    public Storage storage(String path) {
        return routes.storage(path);
    }

    /** The whole file at {@code path} (relocated). */
    public byte[] readAll(String path) throws IOException {
        String p = resolve(path);
        return storage(p).readAll(p);
    }

    /** Releases the S3 client, if one was made. */
    @Override
    public void close() {
        routes.close();
    }
}
