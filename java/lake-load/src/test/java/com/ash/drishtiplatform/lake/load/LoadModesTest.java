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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class LoadModesTest {

    @Test
    void theThreeModesStandAsTheyAre() {
        assertThat(LoadModes.canonical("append")).isEqualTo("append");
        assertThat(LoadModes.canonical("Replace-Date")).isEqualTo("replace-date");
        assertThat(LoadModes.canonical("overwrite-partitions")).isEqualTo("overwrite-partitions");
        assertThat(LoadModes.canonical(null)).isNull();
    }

    @Test
    void anOldWordResolvesAndWarnsOnceTheCurrentWordNever() {
        Logger log = (Logger) LoggerFactory.getLogger(LoadModes.class);
        ListAppender<ILoggingEvent> seen = new ListAppender<>();
        seen.start();
        log.addAppender(seen);
        try {
            assertThat(LoadModes.canonical("replace-date")).isEqualTo("replace-date");
            assertThat(seen.list).isEmpty();
            assertThat(LoadModes.canonical("replace")).isEqualTo("replace-date");
            assertThat(seen.list).hasSize(1);
            assertThat(seen.list.get(0).getFormattedMessage()).contains("old word for replace-date; refused from i14");
            assertThat(LoadModes.canonical("overwrite-dates")).isEqualTo("replace-date");
            assertThat(seen.list).hasSize(2);
            assertThat(LoadModes.canonical("overwrite-dates", false)).isEqualTo("replace-date");
            assertThat(seen.list).as("a quiet read (the loader's own label) says nothing").hasSize(2);
        } finally {
            log.detachAppender(seen);
        }
    }

    @Test
    void anUnknownWordIsRefusedNamingTheThreeModes() {
        assertThatThrownBy(() -> LoadModes.canonical("merge")).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("merge").hasMessageContaining("append").hasMessageContaining("replace-date").hasMessageContaining("overwrite-partitions");
    }
}
