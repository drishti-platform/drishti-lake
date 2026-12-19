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
package com.ash.drishtiplatform.lake.tck;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;

/**
 * An Iceberg REST catalog in this process (the parity kit's {@code ~rest} row; test support only): the endpoints a load needs, answered by
 * iceberg-core's own {@code CatalogHandlers} over one {@link InMemoryCatalog} per warehouse, its metadata and data files written to the
 * warehouse folder through Hadoop's file IO, so the lake reads the table's files where it wrote them. {@code GET /v1/config?warehouse=W}
 * names the catalog of W (a folder) by a {@code prefix} override; every later call carries it. A commit that lost its race is the
 * protocol's 409 (a {@code CommitFailedException}), which the lake retries as any other lost commit. No credential: a stand-in for the
 * protocol, not for a catalog's authentication ({@code NativeRestProtocolTest} holds that).
 */
public final class RestCatalogServer implements AutoCloseable {

    /** The protocol's JSON as iceberg-core's own (kebab-case names, fields, its serializers; its mapper class is not public). */
    private static final ObjectMapper JSON = new ObjectMapper()
            .setVisibility(com.fasterxml.jackson.annotation.PropertyAccessor.FIELD, com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility.ANY)
            .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .setPropertyNamingStrategy(new com.fasterxml.jackson.databind.PropertyNamingStrategies.KebabCaseStrategy());

    static {
        RESTSerializers.registerAll(JSON);
    }

    private final HttpServer server;
    private final Map<String, InMemoryCatalog> catalogs = new ConcurrentHashMap<>();
    private final AtomicInteger next = new AtomicInteger();

    private RestCatalogServer(int port) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext("/", this::handle);
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.start();
    }

    /** Starts the server on {@code port} (0: any free port) of the loopback interface. */
    public static RestCatalogServer start(int port) throws IOException {
        return new RestCatalogServer(port);
    }

    /** The server's URL, {@code http://127.0.0.1:<port>}. */
    public String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private InMemoryCatalog catalog(String warehouse) {
        return catalogs.computeIfAbsent(warehouse, w -> {
            InMemoryCatalog c = new InMemoryCatalog();
            Map<String, String> p = new HashMap<>();
            p.put("warehouse", w);
            p.put("io-impl", "org.apache.iceberg.hadoop.HadoopFileIO");
            c.initialize("tck", p);
            return c;
        });
    }

    private final Map<String, String> warehouses = new ConcurrentHashMap<>();

    private void handle(HttpExchange ex) throws IOException {
        int status = 200;
        String body = "";
        try {
            String path = ex.getRequestURI().getRawPath();
            String query = ex.getRequestURI().getRawQuery();
            String method = ex.getRequestMethod();
            String in = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (path.equals("/v1/config")) {
                String warehouse = URLDecoder.decode(query == null ? "" : query.replaceFirst("^.*warehouse=", "").replaceFirst("&.*$", ""), StandardCharsets.UTF_8);
                String prefix = warehouses.computeIfAbsent(warehouse, w -> "w" + next.incrementAndGet());
                prefixes.put(prefix, warehouse);
                body = "{\"defaults\":{},\"overrides\":{\"prefix\":\"" + prefix + "\"}}";
            } else {
                String[] parts = path.replaceFirst("^/v1/", "").split("/");
                InMemoryCatalog c = catalog(prefixes.getOrDefault(parts[0], parts[0]));
                // namespaces[/ns[/tables[/table]]]
                if (parts.length < 2 || !parts[1].equals("namespaces")) {
                    throw new NoSuchTableException("no route %s", path);
                }
                Namespace ns = parts.length > 2 ? RESTUtil.decodeNamespace(parts[2], RESTCatalogProperties.NAMESPACE_SEPARATOR_DEFAULT) : Namespace.empty();
                if (parts.length == 2 && method.equals("POST")) {
                    body = JSON.writeValueAsString(CatalogHandlers.createNamespace(c, JSON.readValue(in, CreateNamespaceRequest.class)));
                } else if (parts.length == 3 && method.equals("HEAD")) {
                    CatalogHandlers.namespaceExists(c, ns);
                    status = 204;
                } else if (parts.length == 3) {
                    body = JSON.writeValueAsString(CatalogHandlers.loadNamespace(c, ns));
                } else if (parts.length == 4 && method.equals("GET")) {
                    body = JSON.writeValueAsString(CatalogHandlers.listTables(c, ns));
                } else if (parts.length == 4 && method.equals("POST")) {
                    body = JSON.writeValueAsString(CatalogHandlers.createTable(c, ns, JSON.readValue(in, CreateTableRequest.class)));
                } else if (parts.length == 5) {
                    TableIdentifier id = TableIdentifier.of(ns, URLDecoder.decode(parts[4], StandardCharsets.UTF_8));
                    if (method.equals("HEAD")) {
                        if (!c.tableExists(id)) {
                            throw new NoSuchTableException("no table %s", id);
                        }
                        status = 204;
                    } else if (method.equals("POST")) {
                        body = JSON.writeValueAsString(CatalogHandlers.updateTable(c, id, JSON.readValue(in, UpdateTableRequest.class)));
                    } else {
                        body = JSON.writeValueAsString(CatalogHandlers.loadTable(c, id, RESTCatalogProperties.SnapshotMode.ALL));
                    }
                } else {
                    throw new NoSuchTableException("no route %s %s", method, path);
                }
            }
        } catch (NoSuchNamespaceException | NoSuchTableException e) {
            status = 404;
            body = error(404, e);
        } catch (AlreadyExistsException | CommitFailedException e) {
            status = 409;
            body = error(409, e);
        } catch (RuntimeException e) {
            status = 400;
            body = error(400, e);
        }
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, status == 204 || b.length == 0 ? -1 : b.length);
        if (status != 204 && b.length > 0) {
            ex.getResponseBody().write(b);
        }
        ex.close();
    }

    private final Map<String, String> prefixes = new ConcurrentHashMap<>();

    private static String error(int code, Exception e) {
        try {
            return JSON.writeValueAsString(ErrorResponse.builder().responseCode(code).withType(e.getClass().getSimpleName()).withMessage(String.valueOf(e.getMessage())).build());
        } catch (IOException x) {
            throw new IllegalStateException(x);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
