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
package com.ash.drishtiplatform.lake.memory.store;

import com.sun.management.HotSpotDiagnosticMXBean;
import java.lang.foreign.Arena;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.ref.Cleaner;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A memory store's chunks, off the Java heap: direct {@link ByteBuffer}s of one size, each the view of a native segment in its own
 * shared {@link Arena}, allocated on demand up to a hard cap and <b>reused</b>. A file's chunks come back to the free list the moment the
 * file is deleted or evicted, so the cap is exact and never waits for a garbage collection; chunks beyond what is needed (the cap lowered,
 * or {@link #trim(long)} after an idle spell) are released at once by closing their arena, not left to the collector. A chunk that is
 * never given back (a pool dropped while files still hold it) is freed by the collector, as a direct buffer would be.
 *
 * <p>The chunks count against the JVM's direct-memory limit ({@code -XX:MaxDirectMemorySize}, else the heap's maximum) beside the JVM's
 * own direct buffers, as {@code ByteBuffer.allocateDirect} chunks did: a chunk that would pass the limit is refused and
 * {@link #directLimitProblem()} says why (native segments are not counted by the JVM itself, so the pools count them here).
 *
 * <p>Thread-safe; every method is short and holds one lock.
 */
public final class ChunkPool {

    /** Frees a chunk the pool never released once its buffer is unreachable (the collector's way, as for a direct buffer). */
    private static final Cleaner COLLECTOR = Cleaner.create();

    /** The chunks of every pool in this JVM, in bytes: what they take of the direct-memory limit. */
    private static final AtomicLong ALL_CHUNK_BYTES = new AtomicLong();

    /** The JVM's direct buffers (its own count; the chunks are not in it). */
    private static final BufferPoolMXBean DIRECT = directPool();

    private final String name;
    private final int chunkBytes;
    private final ReentrantLock lock = new ReentrantLock();
    private final ArrayDeque<ByteBuffer> free = new ArrayDeque<>();
    /** Each allocated chunk's release: closes its arena once (by the pool, or by the collector when the pool never does). */
    private final Map<ByteBuffer, Cleaner.Cleanable> releases = new IdentityHashMap<>();
    private final long directLimitBytes;
    private long capBytes;
    private long allocatedBytes;
    private long inUseBytes;
    private long releasedBytes;
    private volatile String directLimit;

    /**
     * @param name the store's name, for messages
     * @param capBytes the hard cap: no chunk is allocated past it
     * @param chunkBytes the size of every chunk (1 MB by default)
     */
    public ChunkPool(String name, long capBytes, int chunkBytes) {
        this(name, capBytes, chunkBytes, directLimit());
    }

    /** As above, with the direct-memory limit given (tests). */
    ChunkPool(String name, long capBytes, int chunkBytes, long directLimitBytes) {
        if (chunkBytes < 4096) {
            throw new IllegalArgumentException("memory store " + name + ": chunk-kb must be at least 4");
        }
        this.name = name;
        this.chunkBytes = chunkBytes;
        this.capBytes = Math.max(0, capBytes);
        this.directLimitBytes = directLimitBytes;
    }

    /** The size of a chunk in bytes. */
    public int chunkBytes() {
        return chunkBytes;
    }

    /** A chunk, cleared, or null when the cap (or the JVM's direct-memory limit) leaves no room for one. */
    public ByteBuffer take() {
        lock.lock();
        try {
            ByteBuffer b = free.pollFirst();
            if (b == null) {
                if (allocatedBytes + chunkBytes > capBytes) {
                    return null;
                }
                b = allocate();
                if (b == null) {
                    // -XX:MaxDirectMemorySize below the stores' caps: Health turns red on this (the launchers add the caps to it)
                    directLimit = "the JVM's direct-memory limit was reached at " + (allocatedBytes >> 20) + " MB of memory store " + name
                            + " (raise -XX:MaxDirectMemorySize by the stores' max-mb)";
                    return null;
                }
                allocatedBytes += chunkBytes;
            }
            b.clear();
            inUseBytes += chunkBytes;
            return b;
        } finally {
            lock.unlock();
        }
    }

    /** Gives a chunk back: to the free list, or released at once when the pool is over its cap. */
    public void give(ByteBuffer b) {
        if (b == null) {
            return;
        }
        lock.lock();
        try {
            inUseBytes -= chunkBytes;
            if (allocatedBytes > capBytes) {
                release(b);
            } else {
                free.addFirst(b);
            }
        } finally {
            lock.unlock();
        }
    }

    /** A new cap: lowered, the free chunks above it are released at once (chunks in use are released as their files go). */
    public void cap(long bytes) {
        lock.lock();
        try {
            capBytes = Math.max(0, bytes);
            while (allocatedBytes > capBytes && !free.isEmpty()) {
                release(free.pollFirst());
            }
        } finally {
            lock.unlock();
        }
    }

    /** Releases free chunks until at most {@code keepFreeBytes} of them stay allocated; the bytes released. */
    public long trim(long keepFreeBytes) {
        lock.lock();
        try {
            long before = releasedBytes;
            while ((long) free.size() * chunkBytes > Math.max(0, keepFreeBytes)) {
                release(free.pollFirst());
            }
            return releasedBytes - before;
        } finally {
            lock.unlock();
        }
    }

    /**
     * A new chunk in its own shared arena (zeroed, big-endian, as {@code ByteBuffer.allocateDirect} gives), or null when it would pass the
     * JVM's direct-memory limit. Must hold the lock.
     */
    private ByteBuffer allocate() {
        long used = ALL_CHUNK_BYTES.addAndGet(chunkBytes);
        if (used + jvmDirectBytes() > directLimitBytes) {
            ALL_CHUNK_BYTES.addAndGet(-chunkBytes);
            return null;
        }
        Arena arena = Arena.ofShared();
        ByteBuffer b;
        try {
            b = arena.allocate(chunkBytes).asByteBuffer();
        } catch (OutOfMemoryError e) {
            arena.close();
            ALL_CHUNK_BYTES.addAndGet(-chunkBytes);
            return null;
        }
        releases.put(b, COLLECTOR.register(b, new Free(arena, chunkBytes)));
        return b;
    }

    /** Closes a chunk's arena (its memory goes back at once) and uncounts it; runs once, by the pool or by the collector. */
    private record Free(Arena arena, long bytes) implements Runnable {
        @Override
        public void run() {
            arena.close();
            ALL_CHUNK_BYTES.addAndGet(-bytes);
        }
    }

    /** Must hold the lock. */
    private void release(ByteBuffer b) {
        allocatedBytes -= chunkBytes;
        releasedBytes += chunkBytes;
        Cleaner.Cleanable c = releases.remove(b);
        if (c != null) {
            c.clean();
        }
    }

    /** Whether chunks are freed explicitly here, not left to the collector: always (their arenas are closed). */
    public static boolean explicitRelease() {
        return true;
    }

    /** The JVM's direct buffers in use, in bytes (0 when the JVM does not say). */
    private static long jvmDirectBytes() {
        return DIRECT == null ? 0 : Math.max(0, DIRECT.getMemoryUsed());
    }

    private static BufferPoolMXBean directPool() {
        try {
            for (BufferPoolMXBean p : ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)) {
                if ("direct".equals(p.getName())) {
                    return p;
                }
            }
        } catch (RuntimeException e) {
            // no management: only the chunks count
        }
        return null;
    }

    /** The JVM's direct-memory limit in bytes ({@code -XX:MaxDirectMemorySize}; when unset, Java's default: the heap's maximum). */
    static long directLimit() {
        long n = 0;
        try {
            HotSpotDiagnosticMXBean d = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
            n = d == null ? 0 : parseSize(d.getVMOption("MaxDirectMemorySize").getValue());
        } catch (RuntimeException e) {
            // not a HotSpot JVM: Java's default
        }
        return n > 0 ? n : Runtime.getRuntime().maxMemory();
    }

    /** A JVM size option's value ({@code 1024}, {@code 64m} ...) in bytes; 0 when it is not one. */
    static long parseSize(String v) {
        String s = v == null ? "" : v.trim().toLowerCase(Locale.ROOT);
        long mult = 1;
        if (s.endsWith("k")) {
            mult = 1L << 10;
        } else if (s.endsWith("m")) {
            mult = 1L << 20;
        } else if (s.endsWith("g")) {
            mult = 1L << 30;
        }
        String digits = mult == 1 ? s : s.substring(0, s.length() - 1);
        try {
            return Long.parseLong(digits) * mult;
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /** The hard cap. */
    public long capBytes() {
        lock.lock();
        try {
            return capBytes;
        } finally {
            lock.unlock();
        }
    }

    /** Chunks held by files (and by writes in progress), in bytes. */
    public long inUseBytes() {
        lock.lock();
        try {
            return inUseBytes;
        } finally {
            lock.unlock();
        }
    }

    /** Chunks allocated off the heap: in use plus the free list, in bytes. What Native Memory Tracking shows for the store. */
    public long allocatedBytes() {
        lock.lock();
        try {
            return allocatedBytes;
        } finally {
            lock.unlock();
        }
    }

    /** Bytes given back to the operating system so far. */
    public long releasedBytes() {
        lock.lock();
        try {
            return releasedBytes;
        } finally {
            lock.unlock();
        }
    }

    /** Why the last allocation failed below the cap (the JVM's direct-memory limit), or null. */
    public String directLimitProblem() {
        return directLimit;
    }
}
