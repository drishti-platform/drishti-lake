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

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The one reader of the JVM's options for the host checks and the chunk pools. */
class JvmOptionsTest {

    @Test
    void aSizeOptionIsReadInBytes() {
        assertThat(JvmOptions.parseSize("64m")).isEqualTo(64L << 20);
        assertThat(JvmOptions.parseSize("2G")).isEqualTo(2L << 30);
        assertThat(JvmOptions.parseSize("8k")).isEqualTo(8L << 10);
        assertThat(JvmOptions.parseSize("1024")).isEqualTo(1024);
        assertThat(JvmOptions.parseSize("x")).isZero();
        assertThat(JvmOptions.parseSize(null)).isZero();
    }

    @Test
    void theDirectMemoryLimitIsTheOptionElseTheHeapMaximum() {
        long n = JvmOptions.parseSize(JvmOptions.option("MaxDirectMemorySize"));
        assertThat(JvmOptions.directLimitBytes()).isEqualTo(n > 0 ? n : Runtime.getRuntime().maxMemory());
        assertThat(JvmOptions.option("no-such-option")).isNull();
    }
}
