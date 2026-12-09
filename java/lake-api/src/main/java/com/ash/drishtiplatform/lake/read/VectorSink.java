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
package com.ash.drishtiplatform.lake.read;

/** Receives a vector read's rows. */
@FunctionalInterface
public interface VectorSink {

    /** {@code values[0..length)} is the row's vector ({@code length} -1: null). {@code values} and {@code texts} are reused for the next row: copy what is kept. */
    void row(String id, double[] values, int length, String[] texts);
}
