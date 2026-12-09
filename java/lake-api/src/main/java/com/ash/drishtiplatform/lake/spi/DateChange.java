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

import java.time.LocalDate;

/**
 * What a delete or an undo did to one business date: rows removed, rows restored (an undone replace brings the date's rows from before
 * back), and the commit's version ({@code -1} on a dry run or when the store has none).
 */
public record DateChange(LocalDate date, long removed, long restored, long version) {}
