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

import com.ash.drishtiplatform.lake.rowstore.LogBackend;
import com.ash.drishtiplatform.lake.rowstore.LogEntry;
import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * A table's log in PostgreSQL: the rows of {@code <schema>._lake_log} ({@code tbl}, {@code version}, {@code entry} as JSON text) with the
 * primary key {@code (tbl, version)}. The append is the compare-and-set: it inserts version {@code expectedHead + 1} only when the log's
 * newest entry is {@code expectedHead} (checked in the same transaction, the table's head row locked), and the primary key refuses a
 * second entry of one version, so two writers racing for it cannot both win. Entries are never updated or deleted.
 */
public final class PgLogBackend implements LogBackend {

    private final PgConnect connect;
    private final String tbl;
    private final String log;

    PgLogBackend(PgConnect connect, String tbl) {
        this.connect = connect;
        this.tbl = tbl;
        this.log = PgNames.q(connect.schema(), PgNames.LOG);
    }

    @Override
    public boolean append(long expectedHead, LogEntry entry) throws IOException {
        if (entry.version() != expectedHead + 1) {
            return false;
        }
        try (PgConnect.Lease lease = connect.lease()) {
            Connection c = lease.get();
            c.setAutoCommit(false);
            try {
                long head = -1;
                try (PreparedStatement s = c.prepareStatement("SELECT version FROM " + log + " WHERE tbl = ? ORDER BY version DESC LIMIT 1 FOR UPDATE")) {
                    s.setString(1, tbl);
                    try (ResultSet r = s.executeQuery()) {
                        if (r.next()) {
                            head = r.getLong(1);
                        }
                    }
                }
                if (head != expectedHead) {
                    c.rollback();
                    return false;
                }
                try (PreparedStatement s = c.prepareStatement("INSERT INTO " + log + " (tbl, version, entry) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")) {
                    s.setString(1, tbl);
                    s.setLong(2, entry.version());
                    s.setString(3, entry.toJson());
                    if (s.executeUpdate() != 1) {
                        c.rollback();
                        return false;
                    }
                }
                c.commit();
                return true;
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        } catch (SQLException e) {
            throw new IOException(tbl + ": the log entry was not written: " + e.getMessage(), e);
        }
    }

    @Override
    public List<LogEntry> entries(long from) throws IOException {
        List<LogEntry> out = new ArrayList<>();
        try (PgConnect.Lease lease = connect.lease()) {
            if (!exists(lease.get())) {
                return out;
            }
            try (PreparedStatement s = lease.get().prepareStatement("SELECT entry FROM " + log + " WHERE tbl = ? AND version >= ? ORDER BY version")) {
                s.setString(1, tbl);
                s.setLong(2, from);
                try (ResultSet r = s.executeQuery()) {
                    while (r.next()) {
                        out.add(LogEntry.fromJson(r.getString(1)));
                    }
                }
            }
        } catch (SQLException e) {
            throw new IOException(tbl + ": the log is not readable: " + e.getMessage(), e);
        }
        return out;
    }

    @Override
    public long checkpoint() throws IOException {
        String pointers = PgNames.q(connect.schema(), PgNames.CHECKPOINTS);
        try (PgConnect.Lease lease = connect.lease()) {
            if (!PgTables.regclass(lease.get(), pointers)) {
                return -1;
            }
            try (PreparedStatement s = lease.get().prepareStatement("SELECT version FROM " + pointers + " WHERE tbl = ?")) {
                s.setString(1, tbl);
                try (ResultSet r = s.executeQuery()) {
                    return r.next() ? r.getLong(1) : -1;
                }
            }
        } catch (SQLException e) {
            throw new IOException(tbl + ": the checkpoint pointer is not readable: " + e.getMessage(), e);
        }
    }

    @Override
    public void checkpointed(long version) throws IOException {
        String pointers = PgNames.q(connect.schema(), PgNames.CHECKPOINTS);
        try (PgConnect.Lease lease = connect.lease()) {
            Connection c = lease.get();
            c.setAutoCommit(true);
            if (!PgTables.regclass(c, pointers)) {
                ensureInfrastructure(connect);
            }
            try (PreparedStatement s = c.prepareStatement("INSERT INTO " + pointers + " (tbl, version) VALUES (?, ?) ON CONFLICT (tbl) DO UPDATE SET version = GREATEST("
                    + pointers + ".version, EXCLUDED.version)")) {
                s.setString(1, tbl);
                s.setLong(2, version);
                s.executeUpdate();
            }
        } catch (SQLException e) {
            throw new IOException(tbl + ": the checkpoint pointer was not written: " + e.getMessage(), e);
        }
    }

    private boolean exists(Connection c) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            s.setString(1, log);
            try (ResultSet r = s.executeQuery()) {
                return r.next() && r.getBoolean(1);
            }
        }
    }

    /** Every table of the schema that has a log, as {@code <domain>/<table>}, sorted. */
    static List<String> allTables(PgConnect connect) throws IOException {
        List<String> out = new ArrayList<>();
        try (PgConnect.Lease lease = connect.lease()) {
            if (!PgTables.regclass(lease.get(), PgNames.q(connect.schema(), PgNames.LOG))) {
                return out;
            }
            try (java.sql.Statement s = lease.get().createStatement(); ResultSet r = s.executeQuery("SELECT DISTINCT tbl FROM " + PgNames.q(connect.schema(), PgNames.LOG)
                    + " ORDER BY tbl")) {
                while (r.next()) {
                    out.add(r.getString(1));
                }
            }
        } catch (SQLException e) {
            throw new IOException("the tables of the schema are not listed: " + e.getMessage(), e);
        }
        return out;
    }

    /** The tables of {@code domain} that have a log in the schema: the part of each key after {@code <domain>/}, sorted (none when the log table is not there). */
    static List<String> tables(PgConnect connect, String domain) throws IOException {
        List<String> out = new ArrayList<>();
        try (PgConnect.Lease lease = connect.lease()) {
            if (!PgTables.regclass(lease.get(), PgNames.q(connect.schema(), PgNames.LOG))) {
                return out;
            }
            try (PreparedStatement s = lease.get().prepareStatement("SELECT DISTINCT tbl FROM " + PgNames.q(connect.schema(), PgNames.LOG)
                    + " WHERE left(tbl, ?) = ? ORDER BY tbl")) {
                String prefix = domain + "/";
                s.setInt(1, prefix.length());
                s.setString(2, prefix);
                try (ResultSet r = s.executeQuery()) {
                    while (r.next()) {
                        out.add(r.getString(1).substring(prefix.length()));
                    }
                }
            }
        } catch (SQLException e) {
            throw new IOException("the tables of " + domain + " are not listed: " + e.getMessage(), e);
        }
        return out;
    }

    /** Creates the schema, the log and the segment registry when they are not there (safe from several writers at once; what exists is left alone). */
    static void ensureInfrastructure(PgConnect connect) throws IOException {
        try (PgConnect.Lease lease = connect.lease(); Statement s = lease.get().createStatement()) {
            lease.get().setAutoCommit(false);
            s.execute("SELECT pg_advisory_xact_lock(hashtext('drishti-lake-ddl:" + connect.schema() + "'))");
            if (!exists(lease.get(), "SELECT to_regnamespace(?) IS NOT NULL", PgNames.q(connect.schema()))) {
                s.execute("CREATE SCHEMA " + PgNames.q(connect.schema()));
            }
            if (!PgTables.regclass(lease.get(), PgNames.q(connect.schema(), PgNames.LOG))) {
                s.execute("CREATE TABLE " + PgNames.q(connect.schema(), PgNames.LOG)
                        + " (tbl text NOT NULL, version bigint NOT NULL, entry text NOT NULL, PRIMARY KEY (tbl, version))");
            }
            if (!PgTables.regclass(lease.get(), PgNames.q(connect.schema(), PgNames.SEGMENTS))) {
                s.execute("CREATE TABLE " + PgNames.q(connect.schema(), PgNames.SEGMENTS)
                        + " (tbl text NOT NULL, id text NOT NULL, written_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (tbl, id))");
            }
            if (!PgTables.regclass(lease.get(), PgNames.q(connect.schema(), PgNames.CHECKPOINTS))) {
                s.execute("CREATE TABLE " + PgNames.q(connect.schema(), PgNames.CHECKPOINTS) + " (tbl text NOT NULL PRIMARY KEY, version bigint NOT NULL)");
            }
            lease.get().commit();
        } catch (SQLException e) {
            throw new IOException("the schema " + connect.schema() + " could not be prepared: " + e.getMessage(), e);
        }
    }

    private static boolean exists(Connection c, String sql, String arg) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(sql)) {
            s.setString(1, arg);
            try (ResultSet r = s.executeQuery()) {
                return r.next() && r.getBoolean(1);
            }
        }
    }
}
