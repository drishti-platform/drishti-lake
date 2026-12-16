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
package com.ash.drishtiplatform.lake.io.read;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The one rule that turns a typed row into JSON (foreign reads of every store, and a loose Parquet file's JSON Lines): the cases it holds beyond the shaped reads. */
class ShapedDocumentTest {

    private static final ShapedDocument.Options EXACT = new ShapedDocument.Options(false, false);

    @Test
    void notANumberAndTheInfinitiesAreNull() {
        assertThat(ShapedDocument.value(ShapeField.of("d", ShapeField.Kind.DOUBLE), Double.NaN, EXACT).isNull()).isTrue();
        assertThat(ShapedDocument.value(ShapeField.of("d", ShapeField.Kind.DOUBLE), Double.NEGATIVE_INFINITY, EXACT).isNull()).isTrue();
        assertThat(ShapedDocument.value(ShapeField.of("f", ShapeField.Kind.FLOAT), Float.POSITIVE_INFINITY, EXACT).isNull()).isTrue();
        assertThat(ShapedDocument.value(ShapeField.of("f", ShapeField.Kind.FLOAT), Float.NaN, EXACT).isNull()).isTrue();
        ShapeField list = new ShapeField("l", ShapeField.Kind.LIST, 0, List.of(ShapeField.of("element", ShapeField.Kind.DOUBLE)));
        assertThat(ShapedDocument.value(list, List.of(1.5, Double.NaN), EXACT).toString()).isEqualTo("[1.5,null]");
        assertThat(ShapedDocument.value(ShapeField.of("d", ShapeField.Kind.DOUBLE), 2.5, EXACT).toString()).isEqualTo("2.5");
    }

    @Test
    void aYearOutsideOneToNineNineNineNineIsRefused() {
        assertThat(ShapedDocument.timestamp(0)).isEqualTo("1970-01-01T00:00:00");
        assertThat(ShapedDocument.timestamp(-1_500_001)).isEqualTo("1969-12-31T23:59:58.499999");
        assertThatThrownBy(() -> ShapedDocument.timestamp(253_402_300_800_000_000L)).hasMessage("year beyond 9999");
        assertThatThrownBy(() -> ShapedDocument.timestamp(-62_135_769_600_000_001L)).hasMessage("year beyond 9999");
        assertThat(ShapedDocument.timestamp(253_402_300_799_999_999L)).isEqualTo("9999-12-31T23:59:59.999999");
    }

    @Test
    void aDecimalKeepsItsExactDigits() {
        ShapeField dec = new ShapeField("d", ShapeField.Kind.DECIMAL, 10, List.of());
        assertThat(ShapedDocument.value(dec, new BigDecimal("1234567890123456.1234567891"), EXACT).toString()).isEqualTo("1234567890123456.1234567891");
        assertThat(ShapedDocument.value(dec, new BigDecimal("0.1000000000"), EXACT).toString()).isEqualTo("0.1000000000");
    }
}
