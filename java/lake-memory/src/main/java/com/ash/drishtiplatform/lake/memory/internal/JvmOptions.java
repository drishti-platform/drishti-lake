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
package com.ash.drishtiplatform.lake.memory.internal;

import com.sun.management.HotSpotDiagnosticMXBean;
import java.lang.management.ManagementFactory;
import java.util.Locale;

/** The JVM's options as the memory lake reads them: one reader and one size parser for the host checks and the chunk pools. */
public final class JvmOptions {

    private JvmOptions() {}

    /** A HotSpot option's value ({@code MaxDirectMemorySize}, {@code HeapDumpPath} ...), or null when this JVM does not say. */
    public static String option(String name) {
        try {
            HotSpotDiagnosticMXBean b = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
            return b == null ? null : b.getVMOption(name).getValue();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The JVM's direct-memory limit in bytes ({@code -XX:MaxDirectMemorySize}; when unset, Java's default: the heap's maximum). */
    public static long directLimitBytes() {
        String v = option("MaxDirectMemorySize");
        long n = v == null ? 0 : parseSize(v);
        return n > 0 ? n : Runtime.getRuntime().maxMemory();
    }

    /** A JVM size option's value ({@code 1024}, {@code 64m}, {@code 2g} ...) in bytes; 0 when it is not one. */
    public static long parseSize(String v) {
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
}
