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
package com.ash.drishtiplatform.lake.common;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The one warning a process gives when {@code lake.business.today} is set: a loader, the data inbox's desk or an in-memory lake that
 * starts with a fixed business today says so once, so a variable left in an environment is never silent.
 */
public final class FixedToday {

    private static final Logger LOG = LoggerFactory.getLogger(FixedToday.class);
    private static final AtomicBoolean SAID = new AtomicBoolean();

    private FixedToday() {}

    /** Logs the warning (WARN) the first time {@code options} has a fixed business today; true when it was logged now. */
    public static boolean warnOnce(com.ash.drishtiplatform.lake.LakeOptions options) {
        if (!options.fixedToday() || !SAID.compareAndSet(false, true)) {
            return false;
        }
        LOG.warn("business today is fixed to {} by {} (LAKE_BUSINESS_TODAY): a test and operations pin; files without a date are loaded under it. "
                + "Never set it in production; a load file's guard.zone overrides it", options.today(), com.ash.drishtiplatform.lake.LakeOptions.BUSINESS_TODAY);
        return true;
    }

    /** Forgets that the warning was given (tests). */
    public static void reset() {
        SAID.set(false);
    }
}
