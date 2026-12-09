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
package com.ash.drishtiplatform.lake.io;

import com.ash.drishtiplatform.tools.net.ProxySettings;
import com.ash.drishtiplatform.tools.net.TlsContexts;
import com.ash.drishtiplatform.tools.net.TlsException;
import com.ash.drishtiplatform.tools.net.TlsMaterial;
import com.ash.drishtiplatform.tools.net.TlsSettings;
import java.util.Map;

/**
 * How the engine reaches S3 or an S3-compatible store (MinIO, Ceph, S3Mock): the Delta connector's own settings
 * ({@code s3.endpoint}, {@code s3.access-key}, {@code s3.secret-key}, {@code s3.region}, {@code s3.path-style}), the
 * same ones its Hadoop engine maps to {@code fs.s3a.*}. Without keys, credentials come from the AWS chain
 * (environment, profile, instance role).
 *
 * @param endpoint an endpoint URL, or blank for AWS
 * @param accessKey the access key, or blank for the AWS credential chain
 * @param secretKey the secret key
 * @param region the region, or blank for the AWS region chain (then {@code us-east-1})
 * @param pathStyle path-style addressing ({@code http://host/bucket/key}), the default with an endpoint
 * @param readBlockBytes the smallest ranged GET: small reads (a Parquet footer, a deletion vector) fetch this much
 * @param tls the shared TLS material ({@code tls.*}: a private CA, a client certificate) for an {@code https://} endpoint, or null
 * @param proxy the outbound proxy ({@code proxy.*} or the site default), {@link ProxySettings#none()} when the store is reached directly
 * @param sessionToken a session token with temporary keys (a REST catalog's vended credentials), or blank
 */
public record S3Settings(String endpoint, String accessKey, String secretKey, String region, boolean pathStyle, int readBlockBytes,
        TlsMaterial tls, ProxySettings proxy, String sessionToken) {

    /** With long-lived keys (or the AWS chain). */
    public S3Settings(String endpoint, String accessKey, String secretKey, String region, boolean pathStyle, int readBlockBytes,
            TlsMaterial tls, ProxySettings proxy) {
        this(endpoint, accessKey, secretKey, region, pathStyle, readBlockBytes, tls, proxy, "");
    }

    /** The same store reached with other credentials (temporary ones when {@code token} is not blank). */
    public S3Settings withCredentials(String access, String secret, String token) {
        return new S3Settings(endpoint, access, secret, region, pathStyle, readBlockBytes, tls, proxy, token == null ? "" : token);
    }

    /** The same credentials against another endpoint, region and addressing (what a REST catalog says the table's store is). */
    public S3Settings withStore(String newEndpoint, String newRegion, boolean newPathStyle) {
        return new S3Settings(newEndpoint, accessKey, secretKey, newRegion, newPathStyle, readBlockBytes, tls, proxy, sessionToken);
    }

    /** Without TLS material: the JVM's trust, as before. */
    public S3Settings(String endpoint, String accessKey, String secretKey, String region, boolean pathStyle, int readBlockBytes) {
        this(endpoint, accessKey, secretKey, region, pathStyle, readBlockBytes, null, ProxySettings.none());
    }

    /** Reached directly. */
    public S3Settings(String endpoint, String accessKey, String secretKey, String region, boolean pathStyle, int readBlockBytes,
            TlsMaterial tls) {
        this(endpoint, accessKey, secretKey, region, pathStyle, readBlockBytes, tls, ProxySettings.none());
    }

    /** The host requests go to: the endpoint's, or AWS's regional one. */
    public String targetHost() {
        String r = region.isEmpty() ? "us-east-1" : region;
        return endpoint.isEmpty() ? "s3." + r + ".amazonaws.com" : java.net.URI.create(endpoint).getHost();
    }

    /** The default smallest ranged GET: 1 MiB. */
    public static final int DEFAULT_READ_BLOCK = 1 << 20;

    /**
     * A call's settings over its runtime's ({@link com.ash.drishtiplatform.lake.LakeOptions#s3()}): what every reader and writer of {@code s3://} is built
     * with, so undo, retention and the readers reach the store the loader does.
     */
    public static S3Settings from(com.ash.drishtiplatform.lake.LakeRuntime runtime, Map<String, String> settings) {
        Map<String, String> s3 = runtime == null ? Map.of() : runtime.options().s3();
        if (s3.isEmpty()) {
            return from(settings);
        }
        Map<String, String> merged = new java.util.HashMap<>(s3);
        merged.putAll(settings);
        return from(merged);
    }

    /** From connector settings ({@code s3.*}); {@code s3.read-block-kb} sets the smallest ranged GET. */
    public static S3Settings from(Map<String, String> settings) {
        String endpoint = settings.getOrDefault("s3.endpoint", "").trim();
        boolean pathStyle = Boolean.parseBoolean(settings.getOrDefault("s3.path-style", String.valueOf(!endpoint.isEmpty())));
        int block = Integer.parseInt(settings.getOrDefault("s3.read-block-kb", String.valueOf(DEFAULT_READ_BLOCK / 1024))) * 1024;
        return new S3Settings(endpoint, settings.getOrDefault("s3.access-key", "").trim(), settings.getOrDefault("s3.secret-key", ""),
                settings.getOrDefault("s3.region", "").trim(), pathStyle, Math.max(4096, block), tls(settings, endpoint),
                ProxySettings.resolve(settings, endpoint.isEmpty() ? "https://s3.amazonaws.com" : endpoint));
    }

    /**
     * The shared {@code tls.*} settings for this endpoint: an {@code https://} endpoint builds the module's context (a private CA,
     * a client certificate); {@code tls.*} against a plain or absent endpoint is a start-up error naming the setting.
     */
    static TlsMaterial tls(Map<String, String> settings, String endpoint) {
        TlsSettings ts = TlsSettings.from(settings);
        boolean https = endpoint.regionMatches(true, 0, "https://", 0, 8);
        if (!https) {
            if (ts.enabled()) {
                throw new TlsException("tls.enabled is true but s3.endpoint is not https:// (" + (endpoint.isEmpty() ? "not set" : endpoint) + ")");
            }
            if (TlsSettings.anyGiven(settings, "tls.")) {
                throw new TlsException("tls.* is set but s3.endpoint is not https://: set s3.endpoint to the store's https:// address");
            }
            return null;
        }
        return TlsContexts.build(ts, com.ash.drishtiplatform.tools.settings.Placeholders::process, java.time.Clock.systemUTC(),
                com.ash.drishtiplatform.lake.LakeOptions.ALLOW_INSECURE_TLS);
    }

    @Override
    public String toString() {                                   // never the secret
        return "S3Settings[endpoint=" + endpoint + ", region=" + region + ", pathStyle=" + pathStyle + ", keys="
                + (accessKey.isEmpty() ? "chain" : "static") + "]";
    }
}
