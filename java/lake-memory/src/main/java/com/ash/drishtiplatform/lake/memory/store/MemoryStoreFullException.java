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

import java.io.IOException;

/** A write to a memory store refused because the store is full, even after its eviction ladder ran: nothing of the write is kept. */
public final class MemoryStoreFullException extends IOException {

    private static final long serialVersionUID = 1L;

    public MemoryStoreFullException(String message) {
        super(message);
    }
}
