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

import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The load mode words, resolved in ONE place. The three modes are {@code append}, {@code replace-date} (each business date of the
 * input replaced by one commit) and {@code overwrite-partitions}. {@code replace} and {@code overwrite-dates} are old words for
 * {@code replace-date}: accepted with one WARN line per word met (a caller normalises a mode once, where it enters), and refused
 * from i14. Whole-table replace is not a load mode on any store.
 */
public final class LoadModes {

    public static final String APPEND = "append";
    public static final String REPLACE_DATE = "replace-date";
    public static final String OVERWRITE_PARTITIONS = "overwrite-partitions";

    private static final Logger LOG = LoggerFactory.getLogger(LoadModes.class);

    private LoadModes() {
    }

    /** The mode's canonical word; an old word warns once here. Null stays null; an unknown word is refused naming the three modes. */
    public static String canonical(String word) {
        return canonical(word, true);
    }

    /** As {@link #canonical(String)}; {@code warn=false} for a word the loader itself wrote (a summary's label), never for a user's. */
    public static String canonical(String word, boolean warn) {
        if (word == null) {
            return null;
        }
        String w = word.trim().toLowerCase(Locale.ROOT);
        switch (w) {
            case APPEND, REPLACE_DATE, OVERWRITE_PARTITIONS:
                return w;
            case "replace", "overwrite-dates":
                if (warn) {
                    LOG.warn("load mode '{}': old word for replace-date; refused from i14", w);
                }
                return REPLACE_DATE;
            default:
                throw new IllegalArgumentException("load mode " + word + ": " + valid());
        }
    }

    /** The three modes, in words. */
    public static String valid() {
        return "append (each business date's rows are added), replace-date (each business date of the input replaced by one commit) or "
                + "overwrite-partitions (of each date, only the partitions the input brings replaced)";
    }
}
