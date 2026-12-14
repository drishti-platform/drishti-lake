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

import java.time.Duration;
import java.util.Map;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * The database servers of the containers part: one PostgreSQL and one Aerospike (Community Edition) per JVM, started on first use and
 * stopped when the JVM ends. Both listen on ports Docker maps to free host ports (never a fixed one), and a case keeps to its own
 * schema or set prefix ({@link #uniqueName}). Without Docker the first use FAILS in words: a container test never skips.
 */
public final class DbContainers {

    /** The pinned images: the one place that names them. */
    public static final String POSTGRES_IMAGE = "postgres:17-alpine";
    public static final String AEROSPIKE_IMAGE = "aerospike/aerospike-server:8.1.2.5";

    public static final String PG_USER = "lake";
    public static final String PG_PASSWORD = "lake-test";
    public static final String PG_DATABASE = "lake";
    public static final String AEROSPIKE_NAMESPACE = "test";

    private static GenericContainer<?> postgres;
    private static GenericContainer<?> aerospike;

    private DbContainers() {
    }

    /** Where a started server listens (the host Docker publishes it on). */
    public record Endpoint(String host, int port) {
    }

    /** The PostgreSQL server, started on first use. */
    public static synchronized Endpoint postgres() {
        if (postgres == null) {
            postgres = start("PostgreSQL (" + POSTGRES_IMAGE + ")", () -> new GenericContainer<>(POSTGRES_IMAGE)
                    .withEnv(Map.of("POSTGRES_USER", PG_USER, "POSTGRES_PASSWORD", PG_PASSWORD, "POSTGRES_DB", PG_DATABASE))
                    .withExposedPorts(5432)
                    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n", 2))
                    .withStartupTimeout(Duration.ofMinutes(3)));
        }
        return new Endpoint(postgres.getHost(), postgres.getMappedPort(5432));
    }

    /** The JDBC URL of the PostgreSQL server's database. */
    public static String postgresJdbcUrl() {
        Endpoint e = postgres();
        return "jdbc:postgresql://" + e.host() + ":" + e.port() + "/" + PG_DATABASE;
    }

    /** The Aerospike server, started on first use (one namespace, {@link #AEROSPIKE_NAMESPACE}, in memory). */
    public static synchronized Endpoint aerospike() {
        if (aerospike == null) {
            aerospike = start("Aerospike (" + AEROSPIKE_IMAGE + ")", () -> new GenericContainer<>(AEROSPIKE_IMAGE)
                    .withExposedPorts(3000)
                    // the server's own configuration asks for 15000 file descriptors; Docker's default is lower
                    .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                            .withUlimits(new com.github.dockerjava.api.model.Ulimit[] {new com.github.dockerjava.api.model.Ulimit("nofile", 65536L, 65536L)}))
                    .waitingFor(Wait.forLogMessage(".*service ready: soon there will be cake.*\\n", 1))
                    .withStartupTimeout(Duration.ofMinutes(3)));
        }
        awaitAerospike();
        return new Endpoint(aerospike.getHost(), aerospike.getMappedPort(3000));
    }

    private static boolean aerospikeReady;

    /** The log line says the service started; a client may still be told "node not yet fully initialized": wait until the server's own status answers ok. */
    private static void awaitAerospike() {
        if (aerospikeReady) {
            return;
        }
        long until = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!aerospikeAnswers0()) {
            if (System.nanoTime() > until) {
                throw new IllegalStateException("the Aerospike container did not answer status ok within 60 s");
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        aerospikeReady = true;
    }

    /** Status ok and a stable cluster (a client is refused with "not yet fully initialized" before its partition map is ready). */
    private static boolean aerospikeAnswers0() {
        return exec(aerospike, "asinfo", "-v", "status").strip().startsWith("ok")
                && !exec(aerospike, "asinfo", "-v", "cluster-stable").toUpperCase().contains("ERROR");
    }

    /** True when the server answers: PostgreSQL's own readiness probe, Aerospike's own status. */
    public static boolean postgresAnswers() {
        postgres();
        return exec(postgres, "pg_isready", "-U", PG_USER, "-d", PG_DATABASE).contains("accepting connections");
    }

    public static boolean aerospikeAnswers() {
        aerospike();
        return exec(aerospike, "asinfo", "-v", "status").strip().startsWith("ok");
    }

    /** A name no other case in the run uses, for a schema or a set prefix (lower case, letters, digits and underscores). */
    public static String uniqueName(String base) {
        return (base + "_" + Long.toString(System.nanoTime(), 36)).toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9_]", "_");
    }

    private static String exec(GenericContainer<?> c, String... cmd) {
        try {
            return c.execInContainer(cmd).getStdout();
        } catch (Exception e) {
            throw new IllegalStateException("the database container did not run " + String.join(" ", cmd) + ": " + e.getMessage(), e);
        }
    }

    private static GenericContainer<?> start(String what, java.util.function.Supplier<GenericContainer<?>> make) {
        GenericContainer<?> c;
        try {
            c = make.get();
            c.start();
        } catch (RuntimeException e) {
            throw new IllegalStateException("the containers part needs Docker (a Docker daemon this user may use, or DOCKER_HOST) and could not start "
                    + what + ": " + e.getMessage() + ". A container test never skips: start Docker, or run the default build, which selects none.", e);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(c::stop, "drishti-lake-container-stop"));
        return c;
    }
}
