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

import com.ash.drishtiplatform.lake.spi.Column;
import com.ash.drishtiplatform.lake.spi.ColumnType;
import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The table's physical shape: one table per lake table, partitioned by {@code business_date} (one LIST partition per day, created when a
 * load begins the date), typed columns ({@code text}, {@code double precision}, {@code date}, {@code text[]}, {@code double precision[]},
 * {@code real[]}), the {@code _segment} column and an index on {@code (business_date, _segment, id)}. Columns a later load brings are added
 * ({@code ALTER TABLE ADD COLUMN}); a column that exists with another type is refused in words. All DDL runs under one advisory lock per
 * table, so writers starting together never collide. Nothing is migrated.
 */
final class PgTables {

    private PgTables() {
    }

    /** The PostgreSQL type of a column. */
    static String sqlType(ColumnType t) {
        return switch (t) {
            case STRING -> "text";
            case DOUBLE -> "double precision";
            case DATE -> "date";
            case STRING_LIST -> "text[]";
            case DOUBLE_LIST -> "double precision[]";
            case FLOAT_LIST -> "real[]";
            default -> throw new IllegalArgumentException("a PostgreSQL lake table has no column type " + t);
        };
    }

    /** The {@code udt_name} {@code information_schema} reports for a column of that type. */
    static String udt(ColumnType t) {
        return switch (t) {
            case STRING -> "text";
            case DOUBLE -> "float8";
            case DATE -> "date";
            case STRING_LIST -> "_text";
            case DOUBLE_LIST -> "_float8";
            case FLOAT_LIST -> "_float4";
            default -> throw new IllegalArgumentException("a PostgreSQL lake table has no column type " + t);
        };
    }

    /** The table's columns as the database holds them ({@code _segment} left out), in order: name to {@code udt_name}. */
    static Map<String, String> physical(PgConnect connect, String relation) throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        try (PgConnect.Lease l = connect.lease(); PreparedStatement s = l.get().prepareStatement(
                "SELECT column_name, udt_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position")) {
            s.setString(1, connect.schema());
            s.setString(2, relation);
            try (ResultSet r = s.executeQuery()) {
                while (r.next()) {
                    if (!r.getString(1).equals(PgNames.SEGMENT) && !r.getString(1).equals(PgNames.ROW)) {
                        out.put(r.getString(1), r.getString(2));
                    }
                }
            }
        } catch (SQLException e) {
            throw new IOException(relation + ": its columns are not readable: " + e.getMessage(), e);
        }
        return out;
    }

    /**
     * Creates the table with {@code wanted} (which begins with {@code id}, {@code business_date}, {@code doc}), or adds the columns it
     * lacks; a column present with another type is refused.
     */
    static void ensureTable(PgConnect connect, String relation, List<Column> wanted) throws IOException {
        for (Column c : wanted) {
            if (c.name().getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 63 || PgNames.RESERVED.contains(c.name())) {
                throw new IllegalArgumentException("column " + c.name() + " cannot be a PostgreSQL column of " + relation
                        + (PgNames.RESERVED.contains(c.name()) ? ": " + c.name() + " is the store's own name" : ": its name is longer than 63 bytes in UTF-8 (PostgreSQL would cut it silently)"));
            }
        }
        try (PgConnect.Lease l = connect.lease(); Statement s = l.get().createStatement()) {
            l.get().setAutoCommit(false);
            s.execute("SELECT pg_advisory_xact_lock(hashtext('drishti-lake-ddl:" + connect.schema() + "." + relation + "'))");
            if (regclass(l.get(), PgNames.q(connect.schema(), relation))) {
                l.get().commit();                                 // there already: nothing to create (and no privilege to create is needed)
            } else {
            StringBuilder sql = new StringBuilder("CREATE TABLE " + PgNames.q(connect.schema(), relation) + " (");
            for (int i = 0; i < wanted.size(); i++) {
                Column c = wanted.get(i);
                sql.append(i == 0 ? "" : ", ").append(PgNames.q(c.name())).append(' ').append(sqlType(c.type()));
                if (i < 2) {
                    sql.append(" NOT NULL");                    // id, business_date
                }
                if (i == 2) {
                    sql.append(", ").append(PgNames.q(PgNames.SEGMENT)).append(" text NOT NULL, ").append(PgNames.q(PgNames.ROW)).append(" bigint NOT NULL");
                }
            }
            sql.append(") PARTITION BY LIST (business_date)");
            s.execute(sql.toString());
            s.execute("CREATE INDEX " + PgNames.q(relation + "_idx") + " ON " + PgNames.q(connect.schema(), relation)
                    + " (business_date, " + PgNames.q(PgNames.SEGMENT) + ", " + PgNames.q(PgNames.ROW) + ")");
            s.execute("CREATE INDEX " + PgNames.q(relation + "_id_idx") + " ON " + PgNames.q(connect.schema(), relation)      // a document or a vector by (segment, id)
                    + " (business_date, " + PgNames.q(PgNames.SEGMENT) + ", id COLLATE \"C\")");
            l.get().commit();
            }
        } catch (SQLException e) {
            throw new IOException("the table " + relation + " could not be created: " + e.getMessage(), e);
        }
        Map<String, String> have = physical(connect, relation);
        List<Column> add = new ArrayList<>();
        for (Column c : wanted) {
            String type = have.get(c.name());
            if (type == null) {
                add.add(c);
            } else if (!type.equals(udt(c.type()))) {
                throw new IllegalStateException(relation + " has column " + c.name() + " as " + type + " and this load brings it as " + sqlType(c.type())
                        + ": a column keeps its type (load into a new table, or rename the column in the load)");
            }
        }
        if (add.isEmpty()) {
            return;
        }
        try (PgConnect.Lease l = connect.lease(); Statement s = l.get().createStatement()) {
            l.get().setAutoCommit(false);
            s.execute("SELECT pg_advisory_xact_lock(hashtext('drishti-lake-ddl:" + connect.schema() + "." + relation + "'))");
            for (Column c : add) {
                s.execute("ALTER TABLE " + PgNames.q(connect.schema(), relation) + " ADD COLUMN IF NOT EXISTS " + PgNames.q(c.name()) + " " + sqlType(c.type()));
            }
            l.get().commit();
        } catch (SQLException e) {
            throw new IOException("the table " + relation + " could not gain its new columns: " + e.getMessage(), e);
        }
    }

    /** Whether {@code quoted} names a relation (a table or index) in the database. */
    static boolean regclass(java.sql.Connection c, String quoted) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            s.setString(1, quoted);
            try (ResultSet r = s.executeQuery()) {
                return r.next() && r.getBoolean(1);
            }
        }
    }

    /**
     * Makes the day's partition when it is not there: a table of the parent's shape made on its own, then attached, so the parent is never
     * locked against the reads and copies that are running (a {@code CREATE TABLE ... PARTITION OF} would queue behind them and stall every
     * later one).
     */
    static void ensurePartition(PgConnect connect, String relation, LocalDate date) throws IOException {
        String part = PgNames.q(connect.schema(), PgNames.partition(relation, date));
        try (PgConnect.Lease l = connect.lease(); Statement s = l.get().createStatement()) {
            if (regclass(l.get(), part)) {
                return;
            }
            l.get().setAutoCommit(false);
            s.execute("SELECT pg_advisory_xact_lock(hashtext('drishti-lake-ddl:" + connect.schema() + "." + relation + "'))");
            if (!regclass(l.get(), part)) {
                s.execute("CREATE TABLE " + part + " (LIKE " + PgNames.q(connect.schema(), relation) + ")");
                s.execute("ALTER TABLE " + PgNames.q(connect.schema(), relation) + " ATTACH PARTITION " + part + " FOR VALUES IN ('" + date + "')");
            }
            l.get().commit();
        } catch (SQLException e) {
            throw new IOException("the partition of " + date + " of " + relation + " could not be created: " + e.getMessage(), e);
        }
    }
}
