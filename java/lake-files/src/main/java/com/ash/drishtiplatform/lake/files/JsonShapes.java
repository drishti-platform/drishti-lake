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
package com.ash.drishtiplatform.lake.files;

import com.ash.drishtiplatform.lake.io.read.ShapeField;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * The files store's rule for the kind of a JSON value (docs/DESIGN.md, shaped reads): a boolean, a whole number (long), a fractional number
 * (double), text that is a {@code YYYY-MM-DD} date (a date), text that is an ISO instant with a zone (a timestamp with zone), other text
 * (string), an object (struct), an array (a list of its first non-null element's kind). One rule for reading a folder of JSON Lines and for
 * writing a Parquet file from them.
 */
public final class JsonShapes {

    /** {@code YYYY-MM-DD}. */
    public static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");

    private JsonShapes() {}

    /** A value's field: its kind from the value (text that is a date or an instant with a zone is one). */
    public static ShapeField infer(String name, JsonNode v) {
        if (v.isObject()) {
            List<ShapeField> children = new ArrayList<>();
            v.fields().forEachRemaining(e -> children.add(infer(e.getKey(), e.getValue())));
            return new ShapeField(name, ShapeField.Kind.STRUCT, 0, children);
        }
        if (v.isArray()) {
            for (JsonNode e : v) {
                if (!e.isNull()) {
                    return new ShapeField(name, ShapeField.Kind.LIST, 0, List.of(infer("element", e)));
                }
            }
            return new ShapeField(name, ShapeField.Kind.LIST, 0, List.of(ShapeField.of("element", ShapeField.Kind.STRING)));
        }
        if (v.isBoolean()) {
            return ShapeField.of(name, ShapeField.Kind.BOOLEAN);
        }
        if (v.isIntegralNumber()) {
            return ShapeField.of(name, ShapeField.Kind.LONG);
        }
        if (v.isNumber()) {
            return ShapeField.of(name, ShapeField.Kind.DOUBLE);
        }
        String t = v.asText();
        if (DATE.matcher(t).matches() && date(t) != null) {
            return ShapeField.of(name, ShapeField.Kind.DATE);
        }
        if (t.length() > 10 && t.charAt(10) == 'T' && instant(t) != null) {
            return ShapeField.of(name, ShapeField.Kind.TIMESTAMPTZ);
        }
        return ShapeField.of(name, ShapeField.Kind.STRING);
    }

    public static Integer date(String t) {
        try {
            return (int) LocalDate.parse(t).toEpochDay();
        } catch (RuntimeException e) {
            return null;
        }
    }

    public static Long instant(String t) {
        try {
            Instant i = OffsetDateTime.parse(t).toInstant();
            return Math.multiplyExact(i.getEpochSecond(), 1_000_000L) + i.getNano() / 1000;
        } catch (RuntimeException e) {
            return null;
        }
    }
}
