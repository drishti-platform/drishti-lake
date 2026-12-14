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

import com.ash.drishtiplatform.lake.read.TableSnapshot;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.Snapshot;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import com.ash.drishtiplatform.lake.spi.Columns;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * A table version as one SQL relation, so an analytic engine can run a compiled SELECT in PostgreSQL over exactly the rows a reader of the
 * version sees (the aggregate pushdown): the rows of the version's live segments, and where a date's segments come from more than one load,
 * only the newest copy of each id (the segment last in the log's order, in it the load of the id's last row, every row of that load), as
 * {@link PgSnapshot} reads them. The text columns (the id and every promoted text column) leave the relation in {@code COLLATE "C"}, so every
 * comparison, grouping and ordering above it is by bytes, as the reader's. Names are quoted; the segment ids, the only values in the text of
 * the relation, are checked to be plain identifiers (they are the log's own) and quoted as literals, because a table expression takes no
 * parameter. The caller binds its own values.
 */
public final class PgPushdown {

    /** What a segment id looks like: the writer makes them of letters, digits, hyphens, dots and underscores. */
    private static final Pattern SAFE = Pattern.compile("[A-Za-z0-9._-]{1,128}");

    /** Work on one connection of the lake's read pool. */
    @FunctionalInterface
    public interface Work<T> {
        T run(Connection connection) throws Exception;
    }

    /** The most shadowed rows listed in the relation's text; beyond it the newest copies are found by a window. */
    static final long MAX_LISTED = 20_000;

    private final PgConnect connect;
    private final String from;
    private final Map<String, String> columns;

    PgPushdown(PgConnect connect, String table, Snapshot snap, Columns all, Map<String, String> promoted, Map<String, java.util.Set<Long>> dead) {
        this.connect = connect;
        Map<String, String> byPath = new LinkedHashMap<>();
        List<String> select = new ArrayList<>();
        select.add(PgNames.q("business_date"));
        select.add(PgNames.q("id") + " COLLATE \"C\" AS " + PgNames.q("id"));
        for (Map.Entry<String, String> e : promoted.entrySet()) {
            String q = PgNames.q(e.getValue());
            byPath.put(e.getKey(), q);
            ColumnType type = all.types().get(e.getValue());
            select.add(type == ColumnType.STRING ? q + " COLLATE \"C\" AS " + q : q);
        }
        this.columns = java.util.Collections.unmodifiableMap(byPath);
        String seg = PgNames.q(PgNames.SEGMENT);
        String cols = String.join(", ", select);
        StringBuilder sql = new StringBuilder("(SELECT ").append(cols).append(" FROM ").append(table).append(" WHERE ");
        if (dead != null) {
            // the rows the reader does not see are known (a date written by one load has none): the live segments, less those rows, by an anti-join on a short list
            List<String> live = new ArrayList<>();
            for (LocalDate d : new TreeSet<>(snap.dates())) {
                snap.segments(d).forEach(sg -> live.add(literal(sg.id())));
            }
            sql.append(live.isEmpty() ? "false" : seg + " = ANY(ARRAY[" + String.join(", ", live) + "]::text[])");
            if (!dead.isEmpty()) {
                List<String> pairs = new ArrayList<>();
                dead.forEach((id, rows) -> rows.forEach(r -> pairs.add("(" + literal(id) + "::text, " + r + "::bigint)")));
                sql.append(" AND NOT EXISTS (SELECT 1 FROM (VALUES ").append(String.join(", ", pairs)).append(") dead(s, r) WHERE dead.s = ").append(seg)
                        .append(" AND dead.r = ").append(PgNames.q(PgNames.ROW)).append(")");
            }
        } else {
            List<String> single = new ArrayList<>();
            List<String> several = new ArrayList<>();
            for (LocalDate d : new TreeSet<>(snap.dates())) {
                List<Segment> segs = snap.segments(d);
                (PgSnapshot.severalLoads(segs) ? several : single).addAll(segs.stream().map(sg -> literal(sg.id())).toList());
            }
            sql.append(single.isEmpty() ? "false" : seg + " = ANY(ARRAY[" + String.join(", ", single) + "]::text[])");
            if (!several.isEmpty()) {
                // too many shadowed rows to list: the newest copy of each id is found by a window over the segments of the dates written by more than one load
                String live = "ARRAY[" + String.join(", ", several) + "]::text[]";
                String pos = "array_position(" + live + ", " + seg + ")";
                sql.append(" UNION ALL SELECT ").append(cols).append(" FROM (SELECT t.*, ").append(pos).append(" AS _pos, first_value(").append(pos)
                        .append(") OVER w AS _wpos, first_value(_load_id) OVER w AS _wload FROM ").append(table).append(" t WHERE ").append(seg).append(" = ANY(")
                        .append(live).append(") WINDOW w AS (PARTITION BY business_date, id COLLATE \"C\" ORDER BY ").append(pos).append(" DESC, ")
                        .append(PgNames.q(PgNames.ROW)).append(" DESC)) x WHERE _pos = _wpos AND _load_id IS NOT DISTINCT FROM _wload");
            }
        }
        this.from = sql.append(") AS lake_rows").toString();
    }

    private static String literal(String id) {
        if (!SAFE.matcher(id).matches()) {
            throw new IllegalStateException("segment id '" + id + "' is not a plain identifier: not pushed down");
        }
        return "'" + id + "'";
    }

    /** The table expression, quoted, to put after {@code FROM}. */
    public String from() {
        return from;
    }

    /** The id column of the relation. */
    public String idColumn() {
        return PgNames.q("id");
    }

    /** The business-date column of the relation. */
    public String dateColumn() {
        return PgNames.q("business_date");
    }

    /** The quoted column of a document path, or null when the path is not a promoted column of the table. */
    public String columnOf(String path) {
        return columns.get(path);
    }

    /** Runs {@code work} on a connection of the lake's read pool and gives it back. */
    public <T> T with(Work<T> work) throws Exception {
        try (PgConnect.Lease l = connect.lease()) {
            return work.run(noNul(l.get()));
        }
    }

    /**
     * What a bound text with a 0x00 byte becomes: PostgreSQL cannot hold such a text, so the value equals no stored text (as in the reader, where
     * it is never pushed). It cannot be bound as it is (the server refuses it), and a null would turn a {@code NOT IN} into "no rows"; this
     * stand-in, made of two noncharacters around a random run, is a text no row holds, so every comparison answers as it would for the value.
     */
    static final String NO_SUCH_TEXT = "\uFFFF" + java.util.UUID.randomUUID().toString().replace("-", "") + "\uFFFE";

    /** The connection, whose prepared statements bind a text with a 0x00 byte as {@link #NO_SUCH_TEXT}. */
    static Connection noNul(Connection c) {
        return (Connection) java.lang.reflect.Proxy.newProxyInstance(PgPushdown.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, m, args) -> {
            try {
                Object r = m.invoke(c, args);
                if (r instanceof java.sql.PreparedStatement ps && m.getName().equals("prepareStatement")) {
                    return java.lang.reflect.Proxy.newProxyInstance(PgPushdown.class.getClassLoader(), new Class<?>[] {java.sql.PreparedStatement.class},
                            (p, pm, pargs) -> {
                                if (pargs != null && pargs.length == 2 && (pm.getName().equals("setObject") || pm.getName().equals("setString"))
                                        && pargs[1] instanceof String t && t.indexOf('\0') >= 0) {
                                    pargs = new Object[] {pargs[0], NO_SUCH_TEXT};
                                }
                                try {
                                    return pm.invoke(ps, pargs);
                                } catch (java.lang.reflect.InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
                }
                return r;
            } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    /** The pushdown of a snapshot of a PostgreSQL lake; empty for any other. */
    public static Optional<PgPushdown> of(TableSnapshot snapshot) {
        return snapshot instanceof PgSnapshot s ? Optional.of(s.pushdown()) : Optional.empty();
    }
}
