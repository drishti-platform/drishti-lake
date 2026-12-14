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
 * The append is the compare-and-set: it creates record {@code v<expectedHead + 1>} with {@code CREATE_ONLY}, which the server refuses when
 * the record exists, so two writers racing for a version cannot both win, and a writer behind the head finds its version taken. Entries are
 * never updated or deleted. This needs nothing of the Enterprise Edition: a single record's create-only write is atomic in every edition.
 * The checkpoint pointer is one advisory record per table in {@code _lake_checkpoints}.
 */
public final class AsLogBackend implements LogBackend {

    /** Entries read in one batch get. */
    private static final int CHUNK = 64;

    private final AsConnect connect;
    private final String tbl;

    AsLogBackend(AsConnect connect, String tbl) {
        this.connect = connect;
        this.tbl = tbl;
    }

    private Key entry(long version) {
        return new Key(connect.namespace(), AsNames.LOG, tbl + "|v" + version);
    }

    @Override
    public boolean append(long expectedHead, LogEntry entry) throws IOException {
        if (entry.version() != expectedHead + 1) {
            return false;
        }
        IAerospikeClient c = connect.client();
        WritePolicy p = new WritePolicy(c.getWritePolicyDefault());
        p.recordExistsAction = RecordExistsAction.CREATE_ONLY;
        try {
            if (expectedHead >= 0 && !c.exists(null, entry(expectedHead))) {
                return false;                                   // the head the caller saw is not there: no gap is ever written
            }
            c.put(p, entry(entry.version()), new Bin("t", tbl), new Bin("e", entry.toJson()));
            return true;
        } catch (AerospikeException e) {
            if (e.getResultCode() == ResultCode.KEY_EXISTS_ERROR) {
                return false;
            }
            throw new IOException(tbl + ": the log entry was not written: " + e.getMessage(), e);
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
                Record[] got = c.get(bp, keys, "e");
                for (Record r : got) {
                    if (r == null) {
                        return out;
                    }
                    out.add(LogEntry.fromJson(r.getString("e")));
                }
            }
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the log is not readable: " + e.getMessage(), e);
        }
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
