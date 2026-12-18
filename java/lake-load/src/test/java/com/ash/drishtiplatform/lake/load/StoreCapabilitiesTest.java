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

import com.ash.drishtiplatform.lake.spi.Capability;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * {@code tck/capabilities.yaml} is what the built-in stores declare (design section 4): the same capabilities with the same reasons, and
 * each named case is in the parity kit. A store that loses or gains a gap fails here until the list says so. Per capability of a release the
 * list only shrinks: {@code tck/capabilities-released.txt} (written by the release step alone) names the capabilities and the rows of the last
 * tag, and a row for a listed capability that is not listed as a row fails; a new capability may arrive with rows once, in its own commit.
 * Each row says {@code rows: same} (the same rows, another layout) or {@code rows: differ} (other rows; then {@code closes:} or {@code nature: true}).
 */
class StoreCapabilitiesTest {

    private static final Path REPO = Path.of(System.getProperty("lake.repo.root")).toAbsolutePath().normalize();

    /** The capabilities and the rows of the last tag. */
    private record Released(java.util.Set<String> capabilities, java.util.Set<String> rows) {
    }

    private static Released released() throws java.io.IOException {
        java.util.Set<String> caps = new java.util.TreeSet<>();
        java.util.Set<String> rows = new java.util.TreeSet<>();
        for (String line : Files.readAllLines(REPO.resolve("tck/capabilities-released.txt"))) {
            if (line.startsWith("capability ")) {
                caps.add(line.substring("capability ".length()).trim());
            } else if (line.startsWith("row ")) {
                rows.add(line.substring("row ".length()).trim());
            }
        }
        return new Released(caps, rows);
    }

    @Test
    void theListIsWhatTheStoresDeclare() throws Exception {
        Released released = released();
        assertThat(released.capabilities()).as("capabilities-released.txt names the last release's capabilities").isNotEmpty();
        JsonNode list = new ObjectMapper(new YAMLFactory()).readTree(REPO.resolve("tck/capabilities.yaml").toFile());
        for (String format : new String[] {"delta", "iceberg", "files", "postgres", "aerospike"}) {
            Map<String, String> declared = new TreeMap<>();
            Stores.builtIn(format).capabilities().missing().forEach((c, why) -> declared.put(c.name(), why));
            Map<String, String> listed = new TreeMap<>();
            list.path(format).fields().forEachRemaining(e -> {
                listed.put(e.getKey(), e.getValue().path("reason").asText());
                String c = e.getValue().path("case").asText();
                assertThat(c.equals("none") || Files.isRegularFile(REPO.resolve("tck/cases/" + c + ".yaml"))).as(format + " " + e.getKey() + ": " + c)
                        .isTrue();
                Capability.valueOf(e.getKey());
                String rows = e.getValue().path("rows").asText();
                assertThat(rows).as(format + " " + e.getKey() + ": rows is same or differ").isIn("same", "differ");
                if (rows.equals("differ")) {
                    assertThat(!e.getValue().path("closes").asText().isBlank() || e.getValue().path("nature").asBoolean())
                            .as(format + " " + e.getKey() + ": a differ row says what closes it (closes:) or that it is nature (nature: true)").isTrue();
                }
                if (released.capabilities().contains(e.getKey())) {
                    assertThat(released.rows()).as(format + " " + e.getKey() + ": a capability of the last release never gains a row").contains(format + " " + e.getKey());
                }
            });
            assertThat(listed).as(format).isEqualTo(declared);
        }
    }
}
