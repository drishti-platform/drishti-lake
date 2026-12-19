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
package com.ash.drishtiplatform.lake.io.bench;

import com.ash.drishtiplatform.lake.io.NativeCodecs;
import com.ash.drishtiplatform.lake.io.ParquetFooters;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.ByteBufferAllocator;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.io.SeekableInputStream;

/**
 * The read paths the study compares (D9): the plain local file Parquet reads through today, a memory-mapped file, and a file whose
 * stream answers Parquet's vectored reads with positional reads of every range at once. Test support only.
 */
final class StudyInputs {

    private StudyInputs() {}

    /** The options every study read uses: the lake's own (no Hadoop, native codecs), plus what a variant turns on. */
    static ParquetReadOptions.Builder options() {
        return ParquetFooters.options(NativeCodecs.INSTANCE);
    }

    /** The file as Parquet reads it today (a stream over a random-access file). */
    static InputFile plain(Path file) {
        return new org.apache.parquet.io.LocalInputFile(file);
    }

    /** The file mapped into memory once; every stream is a cursor over the mapping. */
    static InputFile mapped(Path file) throws IOException {
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ)) {
            ByteBuffer map = ch.map(FileChannel.MapMode.READ_ONLY, 0, ch.size());
            return new InputFile() {
                @Override
                public long getLength() {
                    return map.capacity();
                }

                @Override
                public SeekableInputStream newStream() {
                    return new Cursor(map.duplicate());
                }
            };
        }
    }

    /** The file whose streams answer vectored reads: one positional read per range, all started together. */
    static InputFile vectored(Path file) {
        return new InputFile() {
            @Override
            public long getLength() throws IOException {
                try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ)) {
                    return ch.size();
                }
            }

            @Override
            public SeekableInputStream newStream() throws IOException {
                return new Channelled(FileChannel.open(file, StandardOpenOption.READ));
            }
        };
    }

    /** A cursor over a (mapped) buffer. */
    private static class Cursor extends SeekableInputStream {
        final ByteBuffer buf;

        Cursor(ByteBuffer buf) {
            this.buf = buf;
        }

        @Override
        public long getPos() {
            return buf.position();
        }

        @Override
        public void seek(long newPos) {
            buf.position((int) newPos);
        }

        @Override
        public int read() {
            return buf.hasRemaining() ? buf.get() & 0xff : -1;
        }

        @Override
        public void readFully(byte[] bytes) {
            buf.get(bytes);
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) {
            buf.get(bytes, start, len);
        }

        @Override
        public int read(ByteBuffer out) {
            int n = Math.min(out.remaining(), buf.remaining());
            if (n == 0) {
                return buf.hasRemaining() ? 0 : -1;
            }
            ByteBuffer slice = buf.slice();
            slice.limit(n);
            out.put(slice);
            buf.position(buf.position() + n);
            return n;
        }

        @Override
        public void readFully(ByteBuffer out) {
            int n = out.remaining();
            ByteBuffer slice = buf.slice();
            slice.limit(n);
            out.put(slice);
            buf.position(buf.position() + n);
        }
    }

    /** A cursor over a file channel with vectored reads. */
    private static final class Channelled extends SeekableInputStream {
        private final FileChannel ch;
        private long pos;

        Channelled(FileChannel ch) {
            this.ch = ch;
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void seek(long newPos) {
            pos = newPos;
        }

        @Override
        public int read() throws IOException {
            ByteBuffer one = ByteBuffer.allocate(1);
            int n = ch.read(one, pos);
            if (n <= 0) {
                return -1;
            }
            pos++;
            return one.get(0) & 0xff;
        }

        @Override
        public void readFully(byte[] bytes) throws IOException {
            readFully(ByteBuffer.wrap(bytes));
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) throws IOException {
            readFully(ByteBuffer.wrap(bytes, start, len));
        }

        @Override
        public int read(ByteBuffer out) throws IOException {
            int n = ch.read(out, pos);
            if (n > 0) {
                pos += n;
            }
            return n;
        }

        @Override
        public void readFully(ByteBuffer out) throws IOException {
            while (out.hasRemaining()) {
                if (read(out) < 0) {
                    throw new java.io.EOFException("end of file at " + pos);
                }
            }
        }

        @Override
        public boolean readVectoredAvailable(ByteBufferAllocator allocator) {
            return true;
        }

        @Override
        public void readVectored(List<ParquetFileRange> ranges, ByteBufferAllocator allocator) throws IOException {
            List<CompletableFuture<Void>> started = new ArrayList<>();
            for (ParquetFileRange r : ranges) {
                CompletableFuture<ByteBuffer> data = new CompletableFuture<>();
                r.setDataReadFuture(data);
                started.add(CompletableFuture.runAsync(() -> {
                    try {
                        ByteBuffer b = allocator.allocate(r.getLength());
                        long at = r.getOffset();
                        while (b.hasRemaining()) {
                            int n = ch.read(b, at);
                            if (n < 0) {
                                throw new java.io.EOFException("end of file at " + at);
                            }
                            at += n;
                        }
                        b.flip();
                        data.complete(b);
                    } catch (IOException | RuntimeException e) {
                        data.completeExceptionally(e);
                    }
                }));
            }
        }

        @Override
        public void close() throws IOException {
            ch.close();
        }
    }
}
