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
package com.ash.drishtiplatform.lake.iceberg.catalog;

import com.ash.drishtiplatform.lake.iceberg.Table;
import com.ash.drishtiplatform.lake.iceberg.io.FileAccess;
import com.ash.drishtiplatform.lake.iceberg.meta.Bridge;
import com.ash.drishtiplatform.lake.iceberg.meta.PartitionSpec;
import com.ash.drishtiplatform.lake.iceberg.meta.SortOrder;
import com.ash.drishtiplatform.lake.iceberg.types.Schema;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;

/**
 * A namespace of an Iceberg JDBC catalog (the standard {@code iceberg_tables} and {@code iceberg_namespace_properties} tables of
 * iceberg-core's own {@code org.apache.iceberg.jdbc.JdbcCatalog}: a table is a row naming its current metadata file, and a commit is a
 * compare-and-swap of that row, so any engine that speaks the same schema reads and writes the same tables). Settings: {@code url} (a JDBC
 * URL; PostgreSQL's driver is on the class path with the PostgreSQL lake), {@code user}, {@code password-env} (the NAME of an environment
 * variable, never the password), {@code catalog-name} (default {@code drishti}: rows of other names are other catalogs), {@code warehouse} (else
 * {@code root}: where new tables' files go), {@code namespace} (else the domain; dots separate levels), {@code catalog.<key>} (iceberg-core
 * catalog properties such as {@code catalog.jdbc.schema-version}). Files are read and written through this runtime's file access, as for the REST catalog. Thread-safe.
 */
public final class JdbcCatalog implements Catalog {

    private final org.apache.iceberg.jdbc.JdbcCatalog catalog;
    private final Namespace namespace;
    private final FileAccess io;
    private final String url;

    private JdbcCatalog(org.apache.iceberg.jdbc.JdbcCatalog catalog, Namespace namespace, FileAccess io, String url) {
        this.catalog = catalog;
        this.namespace = namespace;
        this.io = io;
        this.url = url;
    }

    /** Whether the settings name this catalog ({@code catalog: jdbc}). */
    static boolean named(Map<String, String> settings) {
        return "jdbc".equalsIgnoreCase(settings.getOrDefault("catalog", "").trim());
    }

    static JdbcCatalog open(Map<String, String> s, String domain, String warehouse, FileAccess io) {
        String url = s.getOrDefault("url", "").trim();
        if (!url.startsWith("jdbc:")) {
            io.close();
            throw new IllegalArgumentException("a JDBC catalog needs url (jdbc:postgresql://host:port/database)" + (url.isEmpty() ? "" : ", not " + url));
        }
        Map<String, String> props = new HashMap<>();
        s.forEach((k, v) -> {
            if (k.startsWith("catalog.")) {
                props.put(k.substring(8), v);
            }
        });
        props.put("uri", url);
        props.put("warehouse", warehouse);
        props.put("jdbc.init-catalog-tables", s.getOrDefault("init-catalog-tables", "true"));
        if (!s.getOrDefault("user", "").isBlank()) {
            props.put("jdbc.user", s.get("user").trim());
        }
        String env = s.getOrDefault("password-env", "").trim();
        if (!env.isEmpty()) {
            String password = io.runtime().setting(env);
            if (password == null) {
                io.close();
                throw new IllegalArgumentException("password-env " + env + ": the environment variable is not set");
            }
            props.put("jdbc.password", password);
        }
        org.apache.iceberg.jdbc.JdbcCatalog c = new org.apache.iceberg.jdbc.JdbcCatalog(config -> RestCatalog.fileIO(io, config), config -> new org.apache.iceberg.jdbc.JdbcClientPool(config.get("uri"), config), true);
        try {
            c.initialize(s.getOrDefault("catalog-name", "drishti"), props);
        } catch (RuntimeException e) {
            io.close();
            throw new IllegalStateException("cannot reach the JDBC catalog at " + url + ": " + com.ash.drishtiplatform.lake.iceberg.io.Reasons.of(e), e);
        }
        String ns = s.getOrDefault("namespace", "").isBlank() ? domain : s.get("namespace");
        return new JdbcCatalog(c, ns.isBlank() ? Namespace.empty() : Namespace.of(ns.split("\\.")), io, url);
    }

    private TableIdentifier id(String name) {
        return TableIdentifier.of(namespace, name);
    }

    @Override
    public Optional<Table> load(String name) {
        try {
            return Optional.of(new Table(name, catalog.loadTable(id(name)), () -> catalog.loadTable(id(name))));
        } catch (NoSuchTableException | NoSuchNamespaceException e) {
            return Optional.empty();
        }
    }

    @Override
    public List<String> tables() {
        try {
            return catalog.listTables(namespace).stream().map(TableIdentifier::name).sorted().toList();
        } catch (NoSuchNamespaceException e) {
            return List.of();
        }
    }

    @Override
    public Table create(String name, Schema schema, PartitionSpec spec, SortOrder order, Map<String, String> properties) throws IOException {
        if (!namespace.isEmpty() && !catalog.namespaceExists(namespace)) {
            try {
                catalog.createNamespace(namespace);
            } catch (AlreadyExistsException e) {
                // another writer created it meanwhile
            }
        }
        org.apache.iceberg.Schema s = Bridge.iceberg(schema);
        try {
            return new Table(name, catalog.buildTable(id(name), s).withPartitionSpec(Bridge.iceberg(spec, schema, s))
                    .withSortOrder(Bridge.iceberg(order, schema, s)).withProperties(properties).create(), () -> catalog.loadTable(id(name)));
        } catch (AlreadyExistsException e) {
            throw new TableExists("the catalog already has a table " + namespace + "." + name);
        }
    }

    @Override
    public boolean reachable() {
        try {
            return namespace.isEmpty() || catalog.namespaceExists(namespace);
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public String describe() {
        return url + " namespace " + namespace;
    }

    @Override
    public void close() {
        catalog.close();
        io.close();
    }
}
