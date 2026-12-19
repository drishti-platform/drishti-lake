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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.config.Lake;
import com.ash.drishtiplatform.lake.config.LakeTable;
import com.ash.drishtiplatform.lake.config.Lakes;
import org.junit.jupiter.api.Test;

/** Ruling A5: the lake file decides the format. A table that states its own format refuses a load that says otherwise; a table that inherits the
 *  lake's one format variable ({@code format: ${lake.format:delta}}) follows the variable, and the load that names the same store agrees. */
class LoadConfigFormatAgreeTest {
    private static final String FILE = "lake: x\nformat: ${lake.format:delta}\nroot: /r\ntables:\n  a.inherits: {}\n  a.pinned: {format: delta}\n";

    private static Lake lake(String format) {
        return Lakes.parse(FILE, "x", k -> "lake.format".equals(k) ? format : null);
    }

    @Test
    void anExplicitPinIsStillRefusedWhateverTheVariableIs() {
        LakeTable pinned = lake("iceberg").tables().get("a.pinned");
        assertThatThrownBy(() -> LoadConfig.agree(pinned, "format", "iceberg", pinned.format()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("the lake file decides");
    }

    @Test
    void anInheritedFormatFollowsTheVariable() {
        LakeTable t = lake("iceberg").tables().get("a.inherits");
        assertThat(LoadConfig.agree(t, "format", "iceberg", t.format())).isEqualTo("iceberg");
        LakeTable d = lake(null).tables().get("a.inherits");
        assertThatThrownBy(() -> LoadConfig.agree(d, "format", "iceberg", d.format())).hasMessageContaining("differs from delta");
        assertThat(LoadConfig.agree(d, "format", "delta", d.format())).isEqualTo("delta");
    }
}
