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
package com.ash.drishtiplatform.lake.delta.write;

import com.ash.drishtiplatform.lake.delta.NativeFileIO;
import com.ash.drishtiplatform.lake.io.LocalPaths;
import com.ash.drishtiplatform.lake.io.S3Settings;
import com.ash.drishtiplatform.lake.spi.Storage;
import io.delta.kernel.defaults.engine.fileio.OutputFile;
import io.delta.kernel.defaults.engine.fileio.PositionOutputStream;
import io.delta.kernel.utils.CloseableIterator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.Map;

/**
 * The lake writer's file access for object storage (2.9.5: official results to {@code s3://}), through drishti-lakeio's {@link Storage}:
 * reads as the native engine reads ({@link NativeFileIO}, no Hadoop), data files streamed with a multipart upload, and a Delta commit
 * ({@code _delta_log/<version>.json}) written with an <b>exclusive create</b> (S3's conditional PUT, {@code If-None-Match: *}): of two
 * writers of the same version exactly one wins and the other gets {@link FileAlreadyExistsException}, which Kernel reads as a conflict
 * and retries on the newer version. Credentials come from {@link S3Settings} (the settings given, else the AWS default chain). Local
 * paths work too, through the same exclusive create.
 */
final class StorageWriteFileIO extends ReadingFileIO {

    StorageWriteFileIO(com.ash.drishtiplatform.lake.LakeRuntime runtime, S3Settings s3, Map<String, String> conf) {
        super(new NativeFileIO(runtime, s3, conf), conf);
    }

    private Storage storage(String path) {
        return reads.storage(path);
    }

    @Override
    public boolean mkdirs(String path) throws IOException {
        if (LocalPaths.isLocal(path)) {
            java.nio.file.Files.createDirectories(java.nio.file.Path.of(LocalPaths.toLocal(LocalPaths.decodeUri(path), LocalPaths.WINDOWS)));
        }
        return true;                                             // an object store has no folders
    }

    @Override
    public boolean delete(String path) throws IOException {
        return storage(path).delete(path);
    }

    @Override
    public void copyFileAtomically(String srcPath, String destPath, boolean overwrite) throws IOException {
        put(destPath, storage(srcPath).readAll(srcPath), overwrite);
    }

    /** Writes whole: replacing, or only when nothing is there (an exclusive create: the loser of a race is told). */
    private void put(String path, byte[] content, boolean overwrite) throws IOException {
        if (overwrite) {
            storage(path).put(path, content);
        } else if (!storage(path).createIfAbsent(path, content)) {
            throw new FileAlreadyExistsException(path);
        }
    }

    @Override
    public OutputFile newOutputFile(String path) {
        return new OutputFile() {
            @Override
            public String path() {
                return path;
            }

            @Override
            public PositionOutputStream create(boolean putIfAbsent) throws IOException {
                if (putIfAbsent) {                               // held, then created exclusively when closed
                    ByteArrayOutputStream buf = new ByteArrayOutputStream();
                    return new CountingOutput(buf, () -> put(path, buf.toByteArray(), false));
                }
                return new CountingOutput(storage(path).create(path), null);
            }

            @Override
            public void writeAtomically(CloseableIterator<String> data, boolean overwrite) throws IOException {
                StringBuilder b = new StringBuilder();
                try (data) {
                    while (data.hasNext()) {
                        b.append(data.next()).append('\n');
                    }
                }
                put(path, b.toString().getBytes(StandardCharsets.UTF_8), overwrite);
            }
        };
    }
}
