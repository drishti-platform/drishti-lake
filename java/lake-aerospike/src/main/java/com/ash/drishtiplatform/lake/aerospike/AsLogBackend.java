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

import com.aerospike.client.AerospikeException;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.WritePolicy;
import com.ash.drishtiplatform.lake.rowstore.LogBackend;
import com.ash.drishtiplatform.lake.rowstore.LogEntry;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * A table's log in Aerospike: one record per entry, {@code <table>|v<n>} in the set {@code _lake_log} (bin {@code e}, the entry as JSON text).
 * An entry whose JSON is larger than {@link #PART_BYTES} (a checkpoint of thousands of segments, a heavily partitioned commit) is kept in
 * continuation records: its UTF-8 bytes are cut in parts of at most {@code PART_BYTES}, each written first as its own record
 * {@code <table>|v<n>|<token>|p<k>} (bin {@code p}), and the head record then holds the token ({@code u}) and the part count ({@code n}) instead of
 * {@code e}. The token is made for this attempt, so a writer that loses the race for the version cannot overwrite the winner's parts, and
 * the head, written last with {@code CREATE_ONLY}, is the one commit point. An entry needing more than {@link #MAX_PARTS} parts is refused in words
 * before anything is written.
 * The append is the compare-and-set: it creates record {@code v<expectedHead + 1>} with {@code CREATE_ONLY}, which the server refuses when
 * the record exists, so two writers racing for a version cannot both win, and a writer behind the head finds its version taken. Entries are
 * never updated or deleted. This needs nothing of the Enterprise Edition: a single record's create-only write is atomic in every edition.
 * The checkpoint pointer is one advisory record per table in {@code _lake_checkpoints}.
 */
public final class AsLogBackend implements LogBackend {

    /** Entries read in one batch get. */
    private static final int CHUNK = 64;
    /** The most bytes of an entry's JSON one record holds (the record limit is 1 MiB with its overhead). */
    static final int PART_BYTES = 400_000;
    /** The most continuation records an entry may need (16 MB of JSON). */
    static final int MAX_PARTS = 40;

    private final AsConnect connect;
    private final String tbl;

    AsLogBackend(AsConnect connect, String tbl) {
        this.connect = connect;
        this.tbl = tbl;
    }

    private Key entry(long version) {
        return new Key(connect.namespace(), AsNames.LOG, tbl + "|v" + version);
    }

    private Key part(long version, String token, int k) {
        return new Key(connect.namespace(), AsNames.LOG, tbl + "|v" + version + "|" + token + "|p" + k);
    }

    @Override
    public boolean append(long expectedHead, LogEntry entry) throws IOException {
        if (entry.version() != expectedHead + 1) {
            return false;
        }
        byte[] json = entry.toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        int parts = (json.length + PART_BYTES - 1) / PART_BYTES;
        if (parts > MAX_PARTS) {
            throw new IOException(tbl + ": the log entry of version " + entry.version() + " is too large (" + json.length + " bytes of "
                    + (long) MAX_PARTS * PART_BYTES + " at most, " + entry.added().size() + " segments added): compact the table's small segments, "
                    + "or load fewer, larger files; nothing was written");
        }
        IAerospikeClient c = connect.client();
        WritePolicy p = new WritePolicy(c.getWritePolicyDefault());
        p.recordExistsAction = RecordExistsAction.CREATE_ONLY;
        p.maxRetries = 0;                                       // a retried create-only whose first try landed would report our own entry as lost
        String token = null;
        try {
            if (expectedHead >= 0 && !c.exists(null, entry(expectedHead))) {
                return false;                                   // the head the caller saw is not there: no gap is ever written
            }
            if (parts <= 1) {
                c.put(p, entry(entry.version()), new Bin("t", tbl), new Bin("e", new String(json, java.nio.charset.StandardCharsets.UTF_8)));
                return true;
            }
            token = java.util.UUID.randomUUID().toString().replace("-", "");
            for (int k = 0; k < parts; k++) {
                int from = k * PART_BYTES;
                c.put(null, part(entry.version(), token, k), new Bin("t", tbl), new Bin("p", java.util.Arrays.copyOfRange(json, from, Math.min(json.length, from + PART_BYTES))));
            }
            c.put(p, entry(entry.version()), new Bin("t", tbl), new Bin("u", token), new Bin("n", parts));
            return true;
        } catch (AerospikeException e) {
            if (token != null && e.getResultCode() == ResultCode.KEY_EXISTS_ERROR) {
                dropParts(entry.version(), token, parts);        // lost the race: the parts were this attempt's own (no one else knows the token)
            }
            if (e.getResultCode() == ResultCode.KEY_EXISTS_ERROR) {
                return false;
            }
            throw new IOException(tbl + ": the log entry was not written: " + e.getMessage(), e);
        }
    }

    private void dropParts(long version, String token, int parts) {
        for (int k = 0; k < parts; k++) {
            try {
                connect.client().delete(null, part(version, token, k));
            } catch (AerospikeException ignored) {
                // an unreferenced part is only a few hundred kilobytes of leak, and nothing reads it
            }
        }
    }

    @Override
    public List<LogEntry> entries(long from) throws IOException {
        List<LogEntry> out = new ArrayList<>();
        IAerospikeClient c = connect.client();
        BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
        try {
            for (long v = Math.max(0, from);; v += CHUNK) {
                Key[] keys = new Key[CHUNK];
                for (int i = 0; i < CHUNK; i++) {
                    keys[i] = entry(v + i);
                }
                Record[] got = c.get(bp, keys, "e", "u", "n");
                for (int i = 0; i < got.length; i++) {
                    Record r = got[i];
                    if (r == null) {
                        return out;
                    }
                    String json = r.getString("e");
                    if (json == null) {
                        json = joined(v + i, r.getString("u"), r.getInt("n"), bp);
                    }
                    out.add(LogEntry.fromJson(json));
                }
            }
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the log is not readable: " + e.getMessage(), e);
        }
    }

    /** The JSON of an entry kept in continuation records. */
    private String joined(long version, String token, int parts, BatchPolicy bp) throws IOException {
        Key[] keys = new Key[parts];
        for (int k = 0; k < parts; k++) {
            keys[k] = part(version, token, k);
        }
        Record[] got = connect.client().get(bp, keys, "p");
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        for (int k = 0; k < parts; k++) {
            if (got[k] == null) {
                throw new IOException(tbl + ": part " + k + " of the log entry of version " + version + " is not in the namespace (a record was deleted behind the log)");
            }
            out.writeBytes((byte[]) got[k].getValue("p"));
        }
        return out.toString(java.nio.charset.StandardCharsets.UTF_8);
    }

    private Key pointer() {
        return new Key(connect.namespace(), AsNames.CHECKPOINTS, tbl);
    }

    @Override
    public long checkpoint() throws IOException {
        try {
            Record r = connect.client().get(null, pointer(), "v");
            return r == null ? -1 : r.getLong("v");
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the checkpoint pointer is not readable: " + e.getMessage(), e);
        }
    }

    @Override
    public void checkpointed(long version) throws IOException {
        try {
            connect.client().put(null, pointer(), new Bin("t", tbl), new Bin("v", version));
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the checkpoint pointer was not written: " + e.getMessage(), e);
        }
    }
}
