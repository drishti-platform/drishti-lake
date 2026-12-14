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
package com.ash.drishtiplatform.lake.guards;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

/** A container test never skips for want of Docker: the containers part fails in words instead (the switch is not used in any test). */
class NoSilentDockerSkipTest {

    @Test
    void noTestSkipsWithoutDocker() {
        String switchName = "disabled" + "WithoutDocker";
        List<String> hits = Sources.files(Sources.JAVA, ".java").stream()
                .filter(f -> Sources.JAVA.relativize(f).toString().replace('\\', '/').contains("/src/test/")
                        || Sources.JAVA.relativize(f).toString().replace('\\', '/').contains("/lake-tck/src/main/"))
                .filter(f -> Sources.read(f).contains(switchName))
                .map(Path::toString).toList();
        assertTrue(hits.isEmpty(), "a test that skips without Docker (a container test fails in words instead): " + hits);
    }
}
