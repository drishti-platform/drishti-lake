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
package com.ash.drishtiplatform.lake.rows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

/**
 * The one way a store reads the files of a date at once (Delta and Iceberg alike): a column read or an id index reads each file on a
 * thread of its own, at most {@link #THREADS} at once, and the parts come back in file order, so the rows and their order are those of a
 * read one file after the other. The first failure in file order is the one thrown; the reads still running are stopped.
 */
public final class FileReads {

    /** Most files of a date read at once: the machine's cores, at most 8. */
    public static final int THREADS = Math.max(1, Math.min(8, Runtime.getRuntime().availableProcessors()));

    /** Most equal text values a column shares as one string ({@link #shared}); past that each row keeps its own. */
    static final int SHARED_MAX = 200_000;

    private static final AtomicInteger POOLS = new AtomicInteger();

    private FileReads() {
    }

    /**
     * The parts {@code read} gives for files {@code 0..n-1}, in file order: one after the other on this thread when there is one file or
     * one core, else at most {@link #THREADS} at once.
     */
    public static <T> List<T> perFile(int n, IntFunction<T> read) {
        Object[] parts = new Object[n];
        int threads = Math.min(THREADS, n);
        if (threads <= 1) {
            for (int i = 0; i < n; i++) {
                parts[i] = read.apply(i);
            }
        } else {
            int pool = POOLS.incrementAndGet();
            AtomicInteger t = new AtomicInteger();
            ExecutorService ex = Executors.newFixedThreadPool(threads, r -> {
                Thread th = new Thread(r, "drishti-file-read-" + pool + "-" + t.incrementAndGet());
                th.setDaemon(true);
                return th;
            });
            try {
                List<Future<?>> done = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    int file = i;
                    done.add(ex.submit(() -> parts[file] = read.apply(file)));
                }
                for (Future<?> f : done) {
                    f.get();
                }
            } catch (ExecutionException e) {
                Throwable c = e.getCause();
                if (c instanceof RuntimeException re) {
                    throw re;
                }
                if (c instanceof Error er) {
                    throw er;
                }
                throw new IllegalStateException(c.getMessage(), c);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("the read was interrupted", e);
            } finally {
                ex.shutdownNow();
            }
        }
        @SuppressWarnings("unchecked")
        List<T> out = (List<T>) Arrays.asList(parts);
        return out;
    }

    /** {@code s}, or the equal string the column's {@code pool} already holds (shared by the files' threads; at most {@link #SHARED_MAX}). */
    public static String shared(ConcurrentHashMap<String, String> pool, String s) {
        if (s == null) {
            return null;
        }
        String had = pool.get(s);
        if (had != null || pool.size() > SHARED_MAX) {
            return had == null ? s : had;
        }
        had = pool.putIfAbsent(s, s);
        return had == null ? s : had;
    }
}
