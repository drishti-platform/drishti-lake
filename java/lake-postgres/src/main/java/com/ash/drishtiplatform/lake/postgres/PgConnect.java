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

import com.ash.drishtiplatform.tools.net.TlsContexts;
import com.ash.drishtiplatform.tools.net.TlsException;
import com.ash.drishtiplatform.tools.net.TlsMaterial;
import com.ash.drishtiplatform.tools.net.TlsSettings;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * How the lake reaches its PostgreSQL database: the one place that turns a lake's {@code database:} settings into connections. The keys are
 * {@code url} ({@code jdbc:postgresql://host:port/db}), {@code user}, the password (only {@code password-env}, the NAME of an environment
 * variable, or {@code password} as the {@code ${VARIABLE}} or {@code file:} reference the lake file resolved; a literal never reaches here),
 * {@code schema} (explicit: the schema holds the lake's tables, its log and its segment registry), {@code tls.*} (the shared TLS settings;
 * the module's trust and client certificate are handed to the driver) and {@code pool.size} / {@code pool.timeout-seconds}: at most that
 * many connections are open at once; one that waits longer fails in words. Connections are made when first needed: a lake that names no
 * database in use never connects.
 */
public final class PgConnect implements AutoCloseable {

    /** A schema or table name the lake creates: lower-case letters, digits and underscores, from a letter or underscore, at most 63 bytes. */
    static final Pattern NAME = Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** The settings, validated. {@code password} is the resolved secret (never printed by {@link #toString}). */
    public record Settings(String url, String user, String password, String schema, Map<String, String> tls, int poolSize, int poolTimeoutSeconds) {

        public Settings {
            tls = Map.copyOf(tls);
        }

        @Override
        public String toString() {
            return "Settings[url=" + url + ", user=" + user + ", schema=" + schema + ", password=" + (password.isEmpty() ? "none" : "set") + "]";
        }
    }

    private final Settings settings;
    private final Function<String, String> env;
    private final Properties properties = new Properties();
    private final String factoryId;
    private final TlsMaterial tlsMaterial;
    private final Semaphore permits;
    private final Deque<Connection> idle = new ArrayDeque<>();
    private boolean closed;

    private PgConnect(Settings s, Function<String, String> env) {
        this.settings = s;
        this.env = env;
        properties.setProperty("ApplicationName", "drishti-lake");
        if (!s.user().isEmpty()) {
            properties.setProperty("user", s.user());
        }
        if (!s.password().isEmpty()) {
            properties.setProperty("password", s.password());
        }
        String id = null;
        TlsMaterial material = null;
        if (TlsSettings.anyGiven(s.tls(), "tls.")) {
            String lower = s.url().toLowerCase(Locale.ROOT);
            if (lower.contains("sslmode=") || lower.contains("sslrootcert=") || lower.contains("sslfactory=") || lower.contains("ssl=true")) {
                throw new TlsException("database: tls.* is set and the url also carries driver TLS options (sslmode, sslrootcert, ...): give TLS one way");
            }
            TlsSettings ts = TlsSettings.parse(s.tls(), "tls.", env);
            if (!ts.enabled()) {
                throw new TlsException("database: tls.* is set but tls.enabled is not true: set tls.enabled: true to connect over TLS");
            }
            TlsMaterial m = TlsContexts.build(ts, env, java.time.Clock.systemUTC(), com.ash.drishtiplatform.lake.LakeOptions.ALLOW_INSECURE_TLS);
            material = m;
            id = PgSslFactory.register(m);
            properties.setProperty("ssl", "true");
            properties.setProperty("sslmode", ts.verifyHostname() && !ts.insecureTrustAll() ? "verify-full" : "require");
            properties.setProperty("sslfactory", PgSslFactory.class.getName());
            properties.setProperty("sslfactoryarg", id);
        }
        this.factoryId = id;
        this.tlsMaterial = material;
        this.permits = new Semaphore(s.poolSize(), true);
    }

    /** The settings of a lake's {@code database:} block (flat keys, {@code tls.enabled}), refused in words when one is missing or wrong. */
    public static Settings settings(Map<String, String> given, Function<String, String> env) {
        return settings(given, env, true);
    }

    /**
     * The settings of a database a query connector reads ({@code url}, {@code user}, {@code password} or {@code password-env}, {@code tls.*}): the
     * same rules as a lake's, with no schema required (a lake keeps its tables, log and registry in one; a connector's own queries name theirs).
     */
    public static Settings connectorSettings(Map<String, String> given, Function<String, String> env) {
        return settings(given, env, false);
    }

    private static Settings settings(Map<String, String> given, Function<String, String> env, boolean schemaRequired) {
        String url = text(given, "url");
        if (hasPassword(url)) {
            throw new IllegalArgumentException("database.url holds a password: a secret is never written in a url; give password-env (the NAME of an environment variable)");
        }
        if (url.isEmpty() || !url.startsWith("jdbc:postgresql:")) {
            throw new IllegalArgumentException("database.url: a jdbc:postgresql://host:port/database url (got " + (url.isEmpty() ? "nothing" : url) + ")");
        }
        String schema = text(given, "schema");
        if (schema.isEmpty() && schemaRequired) {
            throw new IllegalArgumentException("database.schema: name the schema that holds the lake's tables (it is never guessed)");
        }
        if (!schema.isEmpty() && !NAME.matcher(schema).matches()) {
            throw new IllegalArgumentException("database.schema " + schema + ": lower-case letters, digits and underscores, from a letter or underscore, up to 63 characters");
        }
        String password = text(given, "password");
        String passwordEnv = text(given, "password-env");
        if (!password.isEmpty() && !passwordEnv.isEmpty()) {
            throw new IllegalArgumentException("database: give password-env or password, not both");
        }
        if (!passwordEnv.isEmpty()) {
            String v = env.apply(passwordEnv);
            if (v == null || v.isEmpty()) {
                throw new IllegalArgumentException("database.password-env " + passwordEnv + ": the environment variable is not set");
            }
            password = v;
        }
        Map<String, String> tls = new LinkedHashMap<>();
        given.forEach((k, v) -> {
            if (k.startsWith("tls.")) {
                tls.put(k, v);
            }
        });
        int size = number(given, "pool.size", 16);
        int timeout = number(given, "pool.timeout-seconds", 60);
        return new Settings(url, text(given, "user"), password, schema, tls, size, timeout);
    }

    /** A connector to the database the settings name (no connection is made yet). */
    public static PgConnect of(Settings s, Function<String, String> env) {
        return new PgConnect(s, env);
    }

    /**
     * A new connection to the database, made and closed by the caller (for a user that pools its own connections, as the query connector does): the
     * same url, user, password and TLS as the lake's, nothing else set.
     */
    public Connection open() throws SQLException {
        synchronized (this) {
            if (closed) {
                throw new SQLException("the connection to " + settings.url() + " is closed");
            }
        }
        return DriverManager.getConnection(settings.url(), properties);
    }

    /** The TLS material this connector hands the driver (null when it does not use TLS), for a health note of the certificate. */
    public TlsMaterial tls() {
        return tlsMaterial;
    }

    /** A connector to the same database with a pool of its own (readers and writers never wait for each other's connections). */
    public PgConnect sibling() {
        return new PgConnect(settings, env);
    }

    /** Where this connector goes, with no secret: the url, the schema and the user. */
    public String describe() {
        return settings.url() + " schema " + settings.schema() + (settings.user().isEmpty() ? "" : " as " + settings.user());
    }

    public Settings settings() {
        return settings;
    }

    /** The schema, quoted for SQL. */
    public String schema() {
        return settings.schema();
    }

    /** Whether a url carries a password ({@code ?password=...} or {@code user:password@host}): refused, so no url ever printed holds one. */
    public static boolean hasPassword(String url) {
        if (url.isEmpty()) {
            return false;
        }
        String lower = url.toLowerCase(Locale.ROOT);
        int q = lower.indexOf('?');
        int slash = lower.indexOf('/', lower.indexOf("//") + 2);
        String authority = lower.substring(Math.max(0, lower.indexOf("//") + 2), slash < 0 ? lower.length() : q >= 0 && q < slash ? q : slash);
        return lower.matches("(?s).*[?&;]password=.*") || authority.contains("@");
    }

    private static String text(Map<String, String> m, String k) {
        String v = m.get(k);
        return v == null ? "" : v.strip();
    }

    private static int number(Map<String, String> m, String k, int fallback) {
        String v = text(m, k);
        if (v.isEmpty()) {
            return fallback;
        }
        try {
            int n = Integer.parseInt(v);
            if (n >= 1) {
                return n;
            }
        } catch (NumberFormatException e) {
            // below
        }
        throw new IllegalArgumentException("database." + k + ": a whole number of 1 or more, not " + v);
    }

    /** A connection from the pool, auto-commit on; closing it gives it back. Waits up to {@code pool.timeout-seconds} for a free one. */
    public Lease lease() throws IOException {
        try {
            if (!permits.tryAcquire(settings.poolTimeoutSeconds(), TimeUnit.SECONDS)) {
                throw new IOException("database " + settings.url() + ": all " + settings.poolSize() + " connections stayed busy for " + settings.poolTimeoutSeconds()
                        + " s (database.pool.size, database.pool.timeout-seconds)");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting for a database connection", e);
        }
        try {
            Connection c;
            synchronized (this) {
                if (closed) {
                    throw new IOException("the connection to " + settings.url() + " is closed");
                }
                c = idle.poll();
            }
            if (c != null && !c.isValid(2)) {                  // the database restarted, or dropped the connection while it idled
                try {
                    c.close();
                } catch (SQLException ignored) {
                    // gone already
                }
                c = null;
            }
            if (c == null) {
                c = DriverManager.getConnection(settings.url(), properties);
            }
            c.setAutoCommit(true);
            return new Lease(c);
        } catch (SQLException | RuntimeException | IOException e) {
            permits.release();
            if (e instanceof IOException io) {
                throw io;
            }
            throw new IOException("cannot connect to " + settings.url() + ": " + e.getMessage(), e);
        }
    }

    /** One pooled connection; {@link #close()} rolls back anything open and gives it back. */
    public final class Lease implements AutoCloseable {
        private final Connection connection;
        private boolean done;

        Lease(Connection c) {
            this.connection = c;
        }

        public Connection get() {
            return connection;
        }

        @Override
        public void close() {
            if (done) {
                return;
            }
            done = true;
            boolean keep = false;
            try {
                if (!connection.isClosed()) {
                    if (!connection.getAutoCommit()) {
                        connection.rollback();
                    }
                    connection.setAutoCommit(true);
                    keep = true;
                }
            } catch (SQLException e) {
                keep = false;
            }
            synchronized (PgConnect.this) {
                if (keep && !closed) {
                    idle.push(connection);
                } else {
                    try {
                        connection.close();
                    } catch (SQLException ignored) {
                        // gone already
                    }
                }
            }
            permits.release();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        for (Connection c : idle) {
            try {
                c.close();
            } catch (SQLException ignored) {
                // gone already
            }
        }
        idle.clear();
        PgSslFactory.unregister(factoryId);
    }
}
