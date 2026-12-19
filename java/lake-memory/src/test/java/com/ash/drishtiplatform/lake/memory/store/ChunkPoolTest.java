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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.junit.jupiter.api.Test;

/** The chunk pool's own contract: chunks as direct buffers, freed at once when released, counted against the direct-memory limit. */
class ChunkPoolTest {

    private static final int CHUNK = 8192;

    @Test
    void aChunkIsAClearedZeroedBigEndianDirectBufferOfTheChunkSize() {
        ChunkPool p = new ChunkPool("t", 4L * CHUNK, CHUNK, Long.MAX_VALUE);
        ByteBuffer b = p.take();
        assertThat(b.isDirect()).isTrue();
        assertThat(b.capacity()).isEqualTo(CHUNK);
        assertThat(b.position()).isZero();
        assertThat(b.limit()).isEqualTo(CHUNK);
        assertThat(b.order()).isEqualTo(ByteOrder.BIG_ENDIAN);
        for (int i = 0; i < CHUNK; i++) {
            assertThat(b.get(i)).isZero();
        }
        p.give(b);
        p.cap(0);
    }

    @Test
    void aGivenChunkIsReusedAndAReleasedChunkIsFreedAtOnce() {
        ChunkPool p = new ChunkPool("t", 4L * CHUNK, CHUNK, Long.MAX_VALUE);
        ByteBuffer a = p.take();
        a.putLong(0, 42L).position(100);
        p.give(a);
        ByteBuffer again = p.take();
        assertThat(again).isSameAs(a);
        assertThat(again.position()).isZero();              // cleared on take, as before
        p.give(again);
        assertThat(p.trim(0)).isEqualTo(CHUNK);
        assertThat(p.allocatedBytes()).isZero();
        assertThat(p.releasedBytes()).isEqualTo(CHUNK);
        assertThatThrownBy(() -> a.getLong(0)).isInstanceOf(IllegalStateException.class);   // its memory is gone, not left to the collector
        assertThat(ChunkPool.explicitRelease()).isTrue();
    }

    @Test
    void theCapIsExact() {
        ChunkPool p = new ChunkPool("t", 2L * CHUNK, CHUNK, Long.MAX_VALUE);
        ByteBuffer a = p.take();
        ByteBuffer b = p.take();
        assertThat(p.take()).isNull();
        assertThat(p.directLimitProblem()).isNull();
        p.give(a);
        p.give(b);
        p.cap(0);
        assertThat(p.allocatedBytes()).isZero();
    }

    @Test
    void aChunkPastTheDirectMemoryLimitIsRefusedAndSaysWhy() {
        ChunkPool p = new ChunkPool("t", 4L * CHUNK, CHUNK, 0);
        assertThat(p.take()).isNull();
        assertThat(p.allocatedBytes()).isZero();
        assertThat(p.directLimitProblem()).contains("direct-memory limit was reached").contains("memory store t").contains("-XX:MaxDirectMemorySize");
    }

    @Test
    void theDirectMemoryLimitIsTheJvmOption() {
        assertThat(ChunkPool.parseSize("64m")).isEqualTo(64L << 20);
        assertThat(ChunkPool.parseSize("2G")).isEqualTo(2L << 30);
        assertThat(ChunkPool.parseSize("1024")).isEqualTo(1024);
        assertThat(ChunkPool.parseSize("x")).isZero();
        assertThat(ChunkPool.directLimit()).isPositive();
    }
}
