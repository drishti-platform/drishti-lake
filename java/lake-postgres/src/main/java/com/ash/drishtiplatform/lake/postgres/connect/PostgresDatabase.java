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
package com.ash.drishtiplatform.lake.postgres.connect;

import com.ash.drishtiplatform.lake.postgres.PgConnect;
import com.ash.drishtiplatform.tools.net.TlsMaterial;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.Function;

/**
 * The one way into a PostgreSQL database for a host's own SQL (a connector that runs the site's queries): the url, the login and the
 * {@code tls.*} keys of its settings, with the product's TLS rules (a private CA, client certificates, the opt-in for an untrusted
 * certificate). It is the connection the lake's own reader and writer use, so a host and the lake never differ in how they connect.
 */
public final class PostgresDatabase implements AutoCloseable {

    private final PgConnect connect;

    private PostgresDatabase(PgConnect connect) {
        this.connect = connect;
    }

    /**
     * The database a connector's settings name ({@code url}, {@code user}, {@code password} or {@code password-env}, {@code tls.*}, {@code pool.*}).
     *
     * @param connectorSettings the connector's settings
     * @param env               how a named environment variable is read (a password's {@code password-env}, the TLS opt-in)
     * @return the database, not yet connected
     * @throws IllegalArgumentException when the settings are incomplete or inconsistent, in words naming the key
     */
    public static PostgresDatabase of(Map<String, String> connectorSettings, Function<String, String> env) {
        return new PostgresDatabase(PgConnect.of(PgConnect.connectorSettings(connectorSettings, env), env));
    }

    /** A new connection to the database; the caller closes it. */
    public Connection open() throws SQLException {
        return connect.open();
    }

    /** The TLS material of the connection, or null when it is not encrypted. */
    public TlsMaterial tls() {
        return connect.tls();
    }

    @Override
    public void close() {
        connect.close();
    }
}
