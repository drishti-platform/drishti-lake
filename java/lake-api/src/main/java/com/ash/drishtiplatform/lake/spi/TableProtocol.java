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

import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * What a reader must support to read a table ({@link TableStore#protocol}): Delta's protocol (its minimum reader and writer versions and
 * their table features), Iceberg's format version (reader and writer alike, no features), and, for a store that has none (the files
 * store's plain JSON Lines), {@code applicable} false with the reason. {@code words} says it in one line for a page or a report. Feature
 * lists are sorted; versions are 0 when not applicable.
 */
public record TableProtocol(boolean applicable, int readerVersion, int writerVersion, List<String> readerFeatures, List<String> writerFeatures,
        String words) {

    public TableProtocol {
        readerFeatures = readerFeatures == null ? List.of() : List.copyOf(readerFeatures);
        writerFeatures = writerFeatures == null ? List.of() : List.copyOf(writerFeatures);
        Objects.requireNonNull(words, "words");
    }

    /** Delta's protocol: {@code Delta reader version R, writer version W} and the features of each, when it has them. */
    public static TableProtocol delta(int reader, int writer, Collection<String> readerFeatures, Collection<String> writerFeatures) {
        List<String> r = readerFeatures == null ? List.of() : readerFeatures.stream().sorted().toList();
        List<String> w = writerFeatures == null ? List.of() : writerFeatures.stream().sorted().toList();
        StringBuilder b = new StringBuilder("Delta reader version ").append(reader).append(", writer version ").append(writer);
        if (!r.isEmpty()) {
            b.append("; reader features: ").append(String.join(", ", r));
        }
        if (!w.isEmpty()) {
            b.append("; writer features: ").append(String.join(", ", w));
        }
        return new TableProtocol(true, reader, writer, r, w, b.toString());
    }

    /** Iceberg's format version, for readers and writers alike: {@code Iceberg format version V}. */
    public static TableProtocol iceberg(int formatVersion) {
        return new TableProtocol(true, formatVersion, formatVersion, List.of(), List.of(), "Iceberg format version " + formatVersion);
    }

    /** A store without a protocol: {@code not applicable: <why>}. */
    public static TableProtocol notApplicable(String why) {
        return new TableProtocol(false, 0, 0, List.of(), List.of(), "not applicable: " + why);
    }
}
