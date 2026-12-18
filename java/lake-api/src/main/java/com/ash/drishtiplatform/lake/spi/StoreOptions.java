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
package com.ash.drishtiplatform.lake.spi;

import java.util.Set;

/**
 * What a store says about its loader file (B2): {@code block} is the store's own map under {@code target} ({@code iceberg}, {@code database}; empty: none), {@code secrets}
 * its keys that may never be written in a file (beside the common ones). What a store can do (partition by columns, hold a NUL)
 * is {@link TableStore#capabilities()}, not here. No YAML key is renamed.
 */
public record StoreOptions(String block, Set<String> secrets) {

    public StoreOptions {
        block = block == null ? "" : block;
        secrets = secrets == null ? Set.of() : Set.copyOf(secrets);
    }

    /** No block, no secrets. */
    public static StoreOptions none() {
        return new StoreOptions("", Set.of());
    }
}
