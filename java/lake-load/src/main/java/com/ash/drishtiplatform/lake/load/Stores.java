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
package com.ash.drishtiplatform.lake.load;

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.files.FilesStore;
import com.ash.drishtiplatform.lake.aerospike.AerospikeLakes;
import com.ash.drishtiplatform.lake.postgres.PgLakes;
import com.ash.drishtiplatform.lake.spi.TableStore;
import java.util.Locale;

/**
 * The table store of a format: the one the runtime registers for it ({@link LakeRuntime.Builder#store}), else the product's own Delta,
 * Iceberg, files, PostgreSQL or Aerospike store. Nothing is found on the class path.
 */
public final class Stores {

    private static final DeltaStore DELTA = DeltaStore.create();
    private static final IcebergStore ICEBERG = IcebergStore.create();
    private static final FilesStore FILES = FilesStore.create();
    private static final PgLakes POSTGRES = PgLakes.create();
    private static final AerospikeLakes AEROSPIKE = AerospikeLakes.create();

    /** The format of a table that names none. */
    public static final String DEFAULT_FORMAT = DeltaStore.FORMAT;

    private static final java.util.List<StoreUpkeep> UPKEEPS = java.util.List.of(new PostgresStoreUpkeep(), new AerospikeStoreUpkeep(), new DeltaStoreUpkeep(),
            new IcebergStoreUpkeep(), new FilesStoreUpkeep());

    private Stores() {
    }

    /** The upkeep of a format (retention, dropped dates, maintenance, undo): one seam, one class per store. */
    static StoreUpkeep upkeep(String format) {
        String f = format.toLowerCase(Locale.ROOT);
        return UPKEEPS.stream().filter(u -> u.format().equals(f)).findFirst().orElseThrow(() -> new IllegalArgumentException("format " + format
                + " is " + UPKEEPS.stream().map(StoreUpkeep::format).sorted().collect(java.util.stream.Collectors.joining(", ")) + " (no upkeep for it)"));
    }

    /** The upkeeps in the order a lake root is looked at: database lakes first (they own their root), then the file-based stores. */
    static java.util.List<StoreUpkeep> upkeeps() {
        return UPKEEPS;
    }

    /** The loader options of a format's store (B2): its block and flags; unknown formats: none. */
    static com.ash.drishtiplatform.lake.spi.StoreOptions options(LakeRuntime runtime, String format) {
        return runtime == null || runtime.store(format).isEmpty() && !isBuiltIn(format) ? com.ash.drishtiplatform.lake.spi.StoreOptions.none() : of(runtime, format).options();
    }

    /** The capabilities of a format's store; an unknown format partitions by the date alone and holds a NUL (what it had before the flags moved here). */
    static com.ash.drishtiplatform.lake.spi.Capabilities capabilities(LakeRuntime runtime, String format) {
        return runtime == null || runtime.store(format).isEmpty() && !isBuiltIn(format)
                ? com.ash.drishtiplatform.lake.spi.Capabilities.allBut(com.ash.drishtiplatform.lake.spi.Capability.PARTITION_BY_COLUMNS, "the date alone")
                : of(runtime, format).capabilities();
    }

    /** Every {@code target.<block>} key of the built-in stores and the runtime's. */
    static java.util.Set<String> blocks(LakeRuntime runtime) {
        java.util.Set<String> out = new java.util.TreeSet<>();
        for (String f : new String[] {DeltaStore.FORMAT, IcebergStore.FORMAT, FilesStore.FORMAT, com.ash.drishtiplatform.lake.postgres.PostgresStore.FORMAT,
                com.ash.drishtiplatform.lake.aerospike.AerospikeStore.FORMAT}) {
            out.add(builtIn(f).options().block());
        }
        out.remove("");
        return out;
    }

    /** The built-in store of {@code format} ({@code delta}, {@code iceberg}, {@code files}, {@code postgres} or {@code aerospike}). */
    public static TableStore builtIn(String format) {
        return switch (format.toLowerCase(Locale.ROOT)) {
            case DeltaStore.FORMAT -> DELTA;
            case IcebergStore.FORMAT -> ICEBERG;
            case FilesStore.FORMAT -> FILES;
            case com.ash.drishtiplatform.lake.postgres.PostgresStore.FORMAT -> POSTGRES;
            case com.ash.drishtiplatform.lake.aerospike.AerospikeStore.FORMAT -> AEROSPIKE;
            default -> throw new IllegalArgumentException("no built-in store for format " + format + " (delta, iceberg, files, postgres or aerospike; register a store "
                    + "for another format when the runtime is built)");
        };
    }

    /** Whether {@code format} names a built-in store. */
    public static boolean isBuiltIn(String format) {
        return format != null && java.util.Set.of(DeltaStore.FORMAT, IcebergStore.FORMAT, FilesStore.FORMAT, com.ash.drishtiplatform.lake.postgres.PostgresStore.FORMAT,
                com.ash.drishtiplatform.lake.aerospike.AerospikeStore.FORMAT).contains(format.toLowerCase(Locale.ROOT));
    }

    /** Every format the registry knows: the built-in stores and the runtime's, sorted. */
    public static java.util.List<String> names(LakeRuntime runtime) {
        java.util.Set<String> out = new java.util.TreeSet<>(java.util.List.of(DeltaStore.FORMAT, IcebergStore.FORMAT, FilesStore.FORMAT,
                com.ash.drishtiplatform.lake.postgres.PostgresStore.FORMAT, com.ash.drishtiplatform.lake.aerospike.AerospikeStore.FORMAT));
        if (runtime != null) {
            out.addAll(runtime.stores().keySet());
        }
        return java.util.List.copyOf(out);
    }

    /** Whether the registry knows {@code format}. */
    public static boolean knows(LakeRuntime runtime, String format) {
        return format != null && names(runtime).contains(format.toLowerCase(Locale.ROOT));
    }

    /** The runtime's store of {@code format}, else the built-in one. */
    public static TableStore of(LakeRuntime runtime, String format) {
        return runtime.store(format).orElseGet(() -> builtIn(format));
    }
}
