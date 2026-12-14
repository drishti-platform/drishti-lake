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
package com.ash.drishtiplatform.lake.postgres;

import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import com.ash.drishtiplatform.lake.spi.Expr;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * A row filter's part PostgreSQL can answer with the same result as the client's test, so fewer rows cross the wire. Only exact matches
 * of text columns are translated ({@code =}, {@code IN}, {@code IS NULL}, joined by AND, or OR when every branch translates): a text
 * compares equal in PostgreSQL exactly when it does in {@link Expr#compare}. Anything else (numbers, ranges, NOT, a column the table does not
 * have) is left to the client, which tests every row it receives either way, so the translation can only remove rows the filter rejects.
 */
final class PgFilter {

    private PgFilter() {
    }

    /** The SQL condition (with {@code ?} for each value added to {@code params}), or null when nothing of the filter translates. */
    static String sql(Expr e, Columns columns, List<Object> params) {
        return switch (e) {
            case Expr.Eq q when text(columns, q.column()) && q.value() instanceof String v && v.indexOf('\0') < 0 -> {
                params.add(v);
                yield col(q.column()) + " COLLATE \"C\" = ?";
            }
            case Expr.In in when text(columns, in.column()) && in.values().stream().allMatch(String.class::isInstance) && !in.values().isEmpty() -> {
                // one array parameter, however many values; a value with a 0x00 byte matches no stored text (PostgreSQL cannot hold one), so it is left out
                String[] values = in.values().stream().map(String.class::cast).filter(v -> v.indexOf('\0') < 0).toArray(String[]::new);
                params.add(values);
                yield col(in.column()) + " COLLATE \"C\" = ANY(?)";
            }
            case Expr.IsNull n when columns.indexOf(n.column()) >= 0 -> col(n.column()) + " IS NULL";
            case Expr.And a -> {
                List<String> parts = new ArrayList<>();
                for (Expr x : a.all()) {
                    String p = sql(x, columns, params);
                    if (p != null) {
                        parts.add(p);
                    }
                }
                yield parts.isEmpty() ? null : "(" + String.join(" AND ", parts) + ")";
            }
            case Expr.Or o -> {
                List<Object> mine = new ArrayList<>();
                List<String> parts = new ArrayList<>();
                for (Expr x : o.any()) {
                    String p = sql(x, columns, mine);
                    if (p == null) {
                        yield null;                            // one branch the client must judge: the whole OR is
                    }
                    parts.add(p);
                }
                params.addAll(mine);
                yield parts.isEmpty() ? null : "(" + String.join(" OR ", parts) + ")";
            }
            default -> null;
        };
    }

    private static boolean text(Columns columns, String name) {
        int i = columns.indexOf(name);
        return i >= 0 && columns.get(i).type() == ColumnType.STRING;
    }

    private static String col(String name) {
        return PgNames.q(name);
    }

    /** Every column the filter names (what a row must carry for the client's test). */
    static Set<String> columns(Expr e) {
        Set<String> out = new LinkedHashSet<>();
        collect(e, out);
        return out;
    }

    private static void collect(Expr e, Set<String> out) {
        switch (e) {
            case Expr.Eq q -> out.add(q.column());
            case Expr.In in -> out.add(in.column());
            case Expr.Between b -> out.add(b.column());
            case Expr.IsNull n -> out.add(n.column());
            case Expr.And a -> a.all().forEach(x -> collect(x, out));
            case Expr.Or o -> o.any().forEach(x -> collect(x, out));
            case Expr.Not n -> collect(n.e(), out);
            case Expr.All x -> { }
        }
    }
}
