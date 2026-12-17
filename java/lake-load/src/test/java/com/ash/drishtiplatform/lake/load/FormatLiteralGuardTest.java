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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * One way per job (i12 W4): a format name belongs to its own store classes ({@code <Format>Store}, {@code <Format>Target},
 * {@code <Format>StoreUpkeep}, {@code <Format>Upkeep}) and to {@link Stores}. Maintenance, retention and undo ask {@link Stores#upkeep}; no other class of
 * the load package may name Delta, Iceberg, PostgreSQL or Aerospike as a string literal. The classes in {@link #LEGACY} still do (the loader's per-format
 * option sets wait for a store seam); the list may only shrink, so a new literal anywhere fails here.
 */
class FormatLiteralGuardTest {

    private static final Pattern LITERAL = Pattern.compile("\"(delta|iceberg|postgres|aerospike)\"");
    private static final Pattern OWN = Pattern.compile("(Delta|Iceberg|Postgres|Aerospike|Files)(Store|Target|StoreUpkeep|Upkeep)\\.java|Stores\\.java");
    private static final Set<String> LEGACY = Set.of("LakeCheck.java", "LoadConfig.java", "Loader.java");

    @Test
    void noFormatLiteralOutsideTheStoreClasses() throws IOException {
        Path dir = Path.of("src/main/java/com/ash/drishtiplatform/lake/load");
        List<String> found;
        try (Stream<Path> files = Files.list(dir)) {
            found = files.filter(f -> f.toString().endsWith(".java")).filter(f -> !OWN.matcher(f.getFileName().toString()).matches())
                    .filter(f -> !LEGACY.contains(f.getFileName().toString())).filter(f -> {
                        try {
                            return LITERAL.matcher(Files.readString(f)).find();
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    }).map(f -> f.getFileName().toString()).sorted().collect(Collectors.toList());
        }
        assertThat(found).as("classes that name a store format (use Stores.upkeep / the store's own class)").isEmpty();
    }

    @Test
    void theLegacyListHoldsOnlyClassesThatStillNameAFormat() throws IOException {
        Path dir = Path.of("src/main/java/com/ash/drishtiplatform/lake/load");
        for (String name : LEGACY) {
            assertThat(LITERAL.matcher(Files.readString(dir.resolve(name))).find()).as(name + " no longer names a format: take it off LEGACY").isTrue();
        }
    }
}
