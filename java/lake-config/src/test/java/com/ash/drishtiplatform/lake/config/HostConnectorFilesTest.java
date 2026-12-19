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
package com.ash.drishtiplatform.lake.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A connector file is the host's, not a lake file: the files {@code lake demo} writes name the demo lake's root through the host's own setting
 * ({@code ${DRISHTI_DELTA_ROOT:${lake.data.dir:${drishti.data.dir}}/delta/demo}}), and {@code lake check} reads them to see which lake a connector names.
 * Reading them must not refuse the host's names (a lake file's rule), so a fresh demo lake checks with no errors.
 */
class HostConnectorFilesTest {

    @TempDir
    Path tmp;

    @Test
    void aConnectorNamingTheHostsSettingIsRead() throws Exception {
        Files.writeString(tmp.resolve("trade-endur.yaml"), "plugin: delta\nsettings:\n  root: ${DRISHTI_DELTA_ROOT:${lake.data.dir:${drishti.data.dir}}/delta/demo}\n"
                + "  lake: demo\n");
        var c = LakesCli.connectors(tmp);
        assertThat(c).containsKey("trade-endur");
        assertThat(c.get("trade-endur").getKey()).isEqualTo("delta");
        assertThat(c.get("trade-endur").getValue()).containsEntry("lake", "demo").containsKey("root");
    }

    @Test
    void aLakeFileStillRefusesTheHostsName() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> Lakes.parse("lake: x\nroot: '${drishti.data.dir}/x'\ntables: {}\n", "x", k -> null))
                .hasMessageContaining("is a host's setting");
    }
}
