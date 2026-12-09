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

import com.ash.drishtiplatform.lake.io.LocalPaths;
import com.ash.drishtiplatform.lake.delta.NativeFileIO;
import com.ash.drishtiplatform.lake.io.S3Settings;
import io.delta.kernel.defaults.engine.fileio.OutputFile;
import io.delta.kernel.defaults.engine.fileio.PositionOutputStream;
import io.delta.kernel.utils.CloseableIterator;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.UUID;

/**
 * The native engine's file access with writing added, for local disk only: reads go to {@link NativeFileIO} (no Hadoop file
 * system, no {@code winutils.exe}), writes through {@code java.nio}. A commit file is written beside its target and moved into
 * place; when the target must not exist yet (a Delta commit), it is linked rather than moved, so of two writers of the same
 * version exactly one wins and the other gets {@link FileAlreadyExistsException}, which Kernel reads as a conflict.
 */
final class LocalWriteFileIO extends ReadingFileIO {

    LocalWriteFileIO(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> conf) {
        super(new NativeFileIO(runtime, S3Settings.from(runtime, Map.of()), conf), conf);
    }

    /** The operating-system path of a path or {@code file:} URI, read as the reads read it ({@code LocalStorage#path}): Kernel's
     *  paths are unencoded, so a Hive-escaped partition folder ({@code PRODUCT_GROUP=100%25}, Spark's name) is written literally;
     *  only a {@code file://} URI (java.nio's) is decoded ({@link LocalPaths#decodeUri}). */
    static Path local(String path) {
        if (!LocalPaths.isLocal(path)) {
            throw new UnsupportedOperationException("the lake writer writes local tables only, not " + path
                    + " (use --engine deltalake for object storage)");
        }
        return Path.of(LocalPaths.toLocal(LocalPaths.decodeUri(path), LocalPaths.WINDOWS));
    }

    @Override
    public boolean mkdirs(String path) throws IOException {
        Files.createDirectories(local(path));
        return true;
    }

    @Override
    public boolean delete(String path) throws IOException {
        return Files.deleteIfExists(local(path));
    }

    @Override
    public void copyFileAtomically(String srcPath, String destPath, boolean overwrite) throws IOException {
        Path dest = local(destPath);
        Path tmp = dest.resolveSibling("tmp-" + dest.getFileName() + "." + UUID.randomUUID() + ".tmp");
        Files.copy(local(srcPath), tmp);
        place(tmp, dest, overwrite);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        Path target = local(path);
        return new OutputFile() {
            @Override
            public String path() {
                return path;
            }

            @Override
            public PositionOutputStream create(boolean putIfAbsent) throws IOException {
                Files.createDirectories(target.getParent());
                OutputStream out = putIfAbsent
                        ? com.ash.drishtiplatform.lake.common.ChannelIo.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
                        : com.ash.drishtiplatform.lake.common.ChannelIo.newOutputStream(target, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
                return new CountingOutput(new java.io.BufferedOutputStream(out, 1 << 16), null);
            }

            @Override
            public void writeAtomically(CloseableIterator<String> data, boolean overwrite) throws IOException {
                Files.createDirectories(target.getParent());
                Path tmp = target.resolveSibling("tmp-" + target.getFileName() + "." + UUID.randomUUID() + ".tmp");
                try (data; BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                    while (data.hasNext()) {
                        w.write(data.next());
                        w.write('\n');
                    }
                }
                place(tmp, target, overwrite);
            }
        };
    }

    private static void place(Path tmp, Path target, boolean overwrite) throws IOException {
        try {
            if (overwrite) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                return;
            }
            try {
                Files.createLink(target, tmp);                   // fails when the target exists: exactly one writer wins
            } catch (UnsupportedOperationException e) {
                Files.move(tmp, target);                         // no hard links here: a plain move refuses an existing target too
                return;
            }
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}
