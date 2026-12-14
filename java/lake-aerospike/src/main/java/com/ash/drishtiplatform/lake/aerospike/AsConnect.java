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
package com.ash.drishtiplatform.lake.aerospike;

import com.aerospike.client.AerospikeClient;
import com.aerospike.client.Host;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.policy.ClientPolicy;
import com.aerospike.client.policy.TlsPolicy;
import com.ash.drishtiplatform.tools.net.TlsContexts;
import com.ash.drishtiplatform.tools.net.TlsException;
import com.ash.drishtiplatform.tools.net.TlsMaterial;
import com.ash.drishtiplatform.tools.net.TlsSettings;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * The connection to the Aerospike cluster of a lake: its seed hosts, namespace and log-in, with the shared {@code tls.*} settings
 * ({@link TlsSettings}). TLS is on when {@code tls.enabled: true} (an Aerospike address does not say so); {@code tls.*} keys without it are a
 * start-up error. Aerospike names the server certificate with a TLS name (the {@code tls-name} of the server's {@code network.tls} section),
 * which the client checks against the certificate: {@code tls-name} sets it for every host; when it is absent and {@code tls.verify-hostname}
 * is true each host's own name is used; with {@code tls.verify-hostname: false} none is given. A host may carry its own as
 * {@code host:tls-name:port}. Mutual TLS (certificate log-in, {@code auth-mode: pki}) uses {@code tls.cert-file} with {@code tls.key-file} or
 * {@code tls.keystore}; with {@code pki}, leave {@code user} and {@code password} out. The password comes from an environment variable
 * ({@code password-env}) or a {@code ${VARIABLE}}, never a literal. TLS in the server is an Enterprise Edition feature.
 *
 * <p>One client serves a store: it is thread-safe and pools its own connections; it is made on first use.
 */
public final class AsConnect implements AutoCloseable {

    /** The largest record the lake writes: the server's default write block is 1 MiB, and a record carries its own overhead. */
    public static final long DEFAULT_MAX_ROW_BYTES = 900_000;
    /** The total time a read, a write and a batch (a get or a batch write of up to a few thousand records) may take, by default. */
    public static final int DEFAULT_READ_TIMEOUT_MS = 10_000;
    public static final int DEFAULT_WRITE_TIMEOUT_MS = 30_000;
    public static final int DEFAULT_BATCH_TIMEOUT_MS = 60_000;

    /** What the {@code database:} block of an Aerospike lake says (no secret in its text form). */
    public record Settings(String hosts, String namespace, String user, String password, Map<String, String> tls, String tlsName, String authMode,
            long maxRowBytes, int readTimeoutMs, int writeTimeoutMs, int batchTimeoutMs, boolean acceptApRisk) {
        @Override
        public String toString() {
            return "Settings[hosts=" + hosts + ", namespace=" + namespace + ", user=" + user + ", password=" + (password.isEmpty() ? "none" : "set") + "]";
        }
    }

    private final Settings settings;
    private final Function<String, String> env;
    private final TlsMaterial tls;
    private IAerospikeClient client;
    private boolean closed;
    /** How the cluster's node count and namespace settings are read (the cluster itself; tests give a stub). */
    private java.util.function.BiFunction<IAerospikeClient, String, AsCluster.View> viewer = AsCluster::view;

    private AsConnect(Settings s, Function<String, String> env) {
        this.settings = s;
        this.env = env;
        TlsMaterial m = null;
        boolean named = !s.tlsName().isEmpty();
        if (TlsSettings.anyGiven(s.tls(), "tls.") || named) {
            TlsSettings ts = TlsSettings.parse(s.tls(), "tls.", env);
            if (!ts.enabled()) {
                throw new TlsException("database: tls.* (or tls-name) is set but tls.enabled is not true: set tls.enabled: true to connect over TLS");
            }
            m = TlsContexts.build(ts, env, java.time.Clock.systemUTC(), com.ash.drishtiplatform.lake.LakeOptions.ALLOW_INSECURE_TLS);
            if (s.authMode().equals("pki") && m.clientKey() == null) {
                throw new TlsException("database: auth-mode: pki logs in with a client certificate: set tls.cert-file and tls.key-file, or tls.keystore");
            }
        } else if (s.authMode().equals("pki")) {
            throw new TlsException("database: auth-mode: pki logs in with a client certificate: set tls.enabled: true and tls.cert-file with tls.key-file, or tls.keystore");
        }
        this.tls = m;
    }

    /** The settings of a lake's {@code database:} block (flat keys, {@code tls.enabled}), refused in words when one is missing or wrong. */
    public static Settings settings(Map<String, String> given, Function<String, String> env) {
        String hosts = text(given, "hosts");
        if (hosts.isEmpty()) {
            throw new IllegalArgumentException("database.hosts: name the seed hosts of the Aerospike cluster, host:port[,host:port...] (it is never guessed)");
        }
        String ns = text(given, "namespace");
        if (ns.isEmpty()) {
            throw new IllegalArgumentException("database.namespace: name the namespace that holds the lake's sets (it is never guessed)");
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
        String mode = text(given, "auth-mode").toLowerCase(Locale.ROOT);
        if (!mode.isEmpty() && !mode.equals("pki") && !mode.equals("internal") && !mode.equals("external")) {
            throw new IllegalArgumentException("database.auth-mode '" + given.get("auth-mode") + "' is not internal, external or pki");
        }
        Map<String, String> tls = new LinkedHashMap<>();
        given.forEach((k, v) -> {
            if (k.startsWith("tls.")) {
                tls.put(k, v);
            }
        });
        long max = DEFAULT_MAX_ROW_BYTES;
        String m = text(given, "max-row-bytes");
        if (!m.isEmpty()) {
            try {
                max = Long.parseLong(m);
            } catch (NumberFormatException e) {
                max = 0;
            }
            if (max < 1_000) {
                throw new IllegalArgumentException("database.max-row-bytes: a whole number of bytes, 1000 or more, not " + m);
            }
        }
        return new Settings(hosts, ns, text(given, "user"), password, tls, text(given, "tls-name"), mode, max,
                timeout(given, "read-timeout-ms", DEFAULT_READ_TIMEOUT_MS), timeout(given, "write-timeout-ms", DEFAULT_WRITE_TIMEOUT_MS),
                timeout(given, "batch-timeout-ms", DEFAULT_BATCH_TIMEOUT_MS), flag(given, "accept-ap-risk"));
    }

    /** A connector to the cluster the settings name (no connection is made yet). */
    public static AsConnect of(Settings s, Function<String, String> env) {
        return new AsConnect(s, env);
    }

    /** The same, reading the cluster's view from {@code viewer} (tests only: a two-node cluster is too heavy to start). */
    AsConnect withViewer(java.util.function.BiFunction<IAerospikeClient, String, AsCluster.View> viewer) {
        this.viewer = viewer;
        return this;
    }

    /** A connector to the same cluster with a client of its own (readers and writers never wait for each other's connections). */
    public AsConnect sibling() {
        return new AsConnect(settings, env).withViewer(viewer);
    }

    private static int timeout(Map<String, String> m, String k, int fallback) {
        String v = text(m, k);
        if (v.isEmpty()) {
            return fallback;
        }
        try {
            int n = Integer.parseInt(v);
            if (n >= 100 && n <= 3_600_000) {
                return n;
            }
        } catch (NumberFormatException e) {
            // refused below
        }
        throw new IllegalArgumentException("database." + k + ": a whole number of milliseconds from 100 to 3600000, not " + v);
    }

    private static boolean flag(Map<String, String> m, String k) {
        String v = text(m, k).toLowerCase(Locale.ROOT);
        if (v.isEmpty() || v.equals("false")) {
            return false;
        }
        if (v.equals("true")) {
            return true;
        }
        throw new IllegalArgumentException("database." + k + ": true or false, not " + v);
    }

    private static String text(Map<String, String> m, String k) {
        String v = m.get(k);
        return v == null ? "" : v.strip();
    }

    /** The client, connected on first use. */
    public synchronized IAerospikeClient client() {
        if (closed) {
            throw new IllegalStateException("the connection to " + settings.hosts() + " is closed");
        }
        if (client == null) {
            ClientPolicy policy = policy();
            IAerospikeClient made = new AerospikeClient(policy, hosts());
            try {
                AsCluster.check(describe(), settings.namespace(), viewer.apply(made, settings.namespace()), settings.acceptApRisk());
            } catch (RuntimeException e) {
                made.close();                                       // a refused cluster is never used
                throw e;
            }
            client = made;
        }
        return client;
    }

    /**
     * The policy of every client this connector makes, the one place the defaults of the store's calls are set: no record ever expires
     * (expiration -1, whatever the namespace's {@code default-ttl}), explicit timeouts (a read, a write and a batch have their own total time:
     * the client's own default is about a second, and a batch of rows or a directory record is megabytes), and TLS when it is on.
     */
    ClientPolicy policy() {
        ClientPolicy policy = new ClientPolicy();
        policy.timeout = 10_000;
        if (!settings.user().isEmpty()) {
            policy.user = settings.user();
            policy.password = settings.password();
        }
        switch (settings.authMode()) {
            case "pki" -> policy.authMode = com.aerospike.client.policy.AuthMode.PKI;
            case "external" -> policy.authMode = com.aerospike.client.policy.AuthMode.EXTERNAL;
            case "internal" -> policy.authMode = com.aerospike.client.policy.AuthMode.INTERNAL;
            default -> {
                // the client's default (internal)
            }
        }
        if (tls != null) {
            TlsPolicy p = new TlsPolicy();
            p.context = tls.sslContext();
            p.protocols = tls.sslParameters().getProtocols();
            if (tls.sslParameters().getCipherSuites() != null) {
                p.ciphers = tls.sslParameters().getCipherSuites();
            }
            policy.tlsPolicy = p;
        }
        int read = settings.readTimeoutMs();
        int write = settings.writeTimeoutMs();
        int batch = settings.batchTimeoutMs();
        policy.readPolicyDefault.socketTimeout = read;
        policy.readPolicyDefault.totalTimeout = read;
        policy.writePolicyDefault.socketTimeout = write;
        policy.writePolicyDefault.totalTimeout = write;
        policy.writePolicyDefault.expiration = -1;                  // never expires, whatever the namespace's default-ttl
        policy.batchPolicyDefault.socketTimeout = batch;
        policy.batchPolicyDefault.totalTimeout = batch;
        policy.batchParentPolicyWriteDefault.socketTimeout = batch;
        policy.batchParentPolicyWriteDefault.totalTimeout = batch;
        policy.batchWritePolicyDefault.expiration = -1;
        policy.scanPolicyDefault.socketTimeout = batch;
        policy.scanPolicyDefault.totalTimeout = 0;                  // a scan of the registry or the log has no total limit, only its socket's
        return policy;
    }

    /** The seed hosts, each with its TLS name when TLS is on (see the class comment). */
    Host[] hosts() {
        Host[] parsed = Host.parseHosts(settings.hosts(), 3000);
        if (tls == null) {
            return parsed;
        }
        TlsSettings ts = TlsSettings.parse(settings.tls(), "tls.", env);
        Host[] out = new Host[parsed.length];
        for (int i = 0; i < parsed.length; i++) {
            Host h = parsed[i];
            String name = h.tlsName != null ? h.tlsName : !settings.tlsName().isEmpty() ? settings.tlsName() : ts.verifyHostname() ? h.name : null;
            out[i] = new Host(h.name, name, h.port);
        }
        return out;
    }

    public String namespace() {
        return settings.namespace();
    }

    public Settings settings() {
        return settings;
    }

    /** The TLS material this connector hands the client (null when it does not use TLS), for a health note of the certificate. */
    public TlsMaterial tls() {
        return tls;
    }

    /** Where this connector goes, with no secret: the hosts, the namespace and the user. */
    public String describe() {
        return settings.hosts() + " namespace " + settings.namespace() + (settings.user().isEmpty() ? "" : " as " + settings.user());
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (client != null) {
            client.close();
            client = null;
        }
    }
}
