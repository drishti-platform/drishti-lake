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
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchResults;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.exp.Exp;
import com.aerospike.client.policy.BatchDeletePolicy;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.ScanPolicy;
import com.ash.drishtiplatform.lake.rowstore.Segment;
import com.ash.drishtiplatform.lake.rowstore.SegmentPlan;
import com.ash.drishtiplatform.lake.rowstore.SegmentStore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The rows of one table as the shared maintenance reaches them ({@link SegmentStore}): a segment written again from others (compact, sort, an
 * undo of a load that shares a segment with others), a dead segment's records deleted, and the segments the registry lists. A rewrite reads
 * the ids of the source segments from their directory records (never the documents), orders them, and then fetches and writes the rows in
 * batches, so its memory is the date's ids and one batch, never the date's rows. Deletes are the ordinary (non-durable) ones: a record that
 * returns after a cold restart belongs to a segment no log entry lists and is swept again.
 */
final class AsSegmentStore implements SegmentStore {

    private static final int BATCH = 500;

    /** The ids a segment's directory records list: one entry per record, in row order. */
    record Directory(long first, List<String> ids) {}

    private final AsConnect connect;
    private final String tbl;
    private final String set;
    private final Supplier<Map<String, String>> columns;

    AsSegmentStore(AsConnect connect, String tbl, String set, Supplier<Map<String, String>> columns) {
        this.connect = connect;
        this.tbl = tbl;
        this.set = set;
        this.columns = columns;
    }

    /** The directory records of a segment, in order, up to the first that is not there. */
    static List<Directory> directory(IAerospikeClient c, String ns, String set, String segment) {
        List<Directory> out = new ArrayList<>();
        for (int n = 0;; n++) {
            Record r = c.get(null, new Key(ns, set, AsNames.directory(segment, n)));
            if (r == null) {
                return out;
            }
            List<?> ids = r.getList("ids");
            List<String> text = new ArrayList<>(ids.size());
            ids.forEach(i -> text.add((String) i));
            out.add(new Directory(r.getLong("first"), text));
        }
    }

    private record Ref(int pos, long row, String id) {}

    @Override
    public List<Segment> rewrite(Supplier<String> ids, List<Segment> from, Predicate<String> keepLoad, boolean sorted, long targetBytes,
            BiPredicate<String, Long> keepRow) throws IOException {
        if (from.isEmpty()) {
            return List.of();
        }
        IAerospikeClient c = connect.client();
        String ns = connect.namespace();
        Segment first = from.get(0);
        List<String> names = new ArrayList<>(columns.get().keySet());
        int loadAt = names.indexOf("_load_id");
        Set<String> sliceColumns = new LinkedHashSet<>();
        from.forEach(s -> sliceColumns.addAll(s.slice().keySet()));
        List<Ref> refs = new ArrayList<>();
        for (int p = 0; p < from.size(); p++) {
            String seg = from.get(p).id();
            for (Directory d : directory(c, ns, set, seg)) {
                for (int j = 0; j < d.ids().size(); j++) {
                    long row = d.first() + j;
                    if (keepRow.test(seg, row)) {
                        refs.add(new Ref(p, row, d.ids().get(j)));
                    }
                }
            }
        }
        if (sorted) {
            refs.sort((a, b) -> {
                int k = java.util.Arrays.compareUnsigned(a.id().getBytes(StandardCharsets.UTF_8), b.id().getBytes(StandardCharsets.UTF_8));
                return k != 0 ? k : a.pos() != b.pos() ? Integer.compare(a.pos(), b.pos()) : Long.compare(a.row(), b.row());
            });
        }
        List<Segment> out = new ArrayList<>();
        AsSegment sink = null;
        BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
        try {
            for (int at = 0; at < refs.size(); at += BATCH) {
                List<Ref> part = refs.subList(at, Math.min(refs.size(), at + BATCH));
                Key[] keys = new Key[part.size()];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = new Key(ns, set, AsNames.row(from.get(part.get(i).pos()).id(), part.get(i).row()));
                }
                Record[] got = c.get(bp, keys);
                for (int i = 0; i < keys.length; i++) {
                    Record r = got[i];
                    if (r == null) {
                        throw new IOException(tbl + ": row " + part.get(i).id() + " of segment " + from.get(part.get(i).pos()).id()
                                + " is not in the namespace (a record was deleted behind the log)");
                    }
                    Object[] cells = new Object[names.size()];
                    for (int k = 0; k < cells.length; k++) {
                        cells[k] = k == 1 ? null : r.getValue(AsNames.bin(k));
                    }
                    String load = loadAt >= 0 ? (String) cells[loadAt] : null;
                    if (!keepLoad.test(load == null ? "" : load)) {
                        continue;
                    }
                    if (sink == null) {
                        sink = new AsSegment(connect, set, tbl, new SegmentPlan.Tally(first.date(), first.partition().toArray(new String[0]), ids.get()));
                    }
                    Map<String, String> slice = new LinkedHashMap<>();
                    for (String col : sliceColumns) {
                        int k = names.indexOf(col);
                        if (k >= 0 && cells[k] instanceof String v) {
                            slice.put(col, v);
                        }
                    }
                    sink.row(part.get(i).id(), cells, load, slice);
                    if (sink.length() >= targetBytes) {
                        out.add(sink.finish());
                        sink = null;
                    }
                }
            }
            if (sink != null) {
                out.add(sink.finish());
                sink = null;
            }
            return out;
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": a segment could not be written again: " + e.getMessage(), e);
        } finally {
            if (sink != null) {
                sink.abort();
            }
        }
    }

    @Override
    public void drop(Segment segment) throws IOException {
        dropOrphan(segment.id());
    }

    @Override
    public void dropOrphan(String id) throws IOException {
        IAerospikeClient c = connect.client();
        String ns = connect.namespace();
        try {
            List<Key> keys = new ArrayList<>();
            int chunks = 0;
            for (Directory d : directory(c, ns, set, id)) {
                for (int j = 0; j < d.ids().size(); j++) {
                    keys.add(new Key(ns, set, AsNames.row(id, d.first() + j)));
                }
                chunks++;
            }
            BatchPolicy bp = new BatchPolicy(c.getBatchPolicyDefault());
            BatchDeletePolicy dp = new BatchDeletePolicy();
            for (int at = 0; at < keys.size(); at += 1000) {
                BatchResults res = c.delete(bp, dp, keys.subList(at, Math.min(keys.size(), at + 1000)).toArray(new Key[0]));
                for (BatchRecord r : res.records) {
                    if (r.resultCode != ResultCode.OK && r.resultCode != ResultCode.KEY_NOT_FOUND_ERROR) {
                        // the directory is kept: the next sweep still finds the rows that were not deleted
                        throw new IOException(tbl + ": the rows of segment " + id + " were not all deleted (" + ResultCode.getResultString(r.resultCode)
                                + "): the segment stays registered and the next sweep tries again");
                    }
                }
            }
            for (int n = chunks - 1; n >= 0; n--) {              // the highest first: a crash between two leaves the lower ones for the next sweep to find
                c.delete(null, new Key(ns, set, AsNames.directory(id, n)));
            }
            c.delete(null, new Key(ns, AsNames.SEGMENTS, tbl + "|" + id));      // the registry last: while it is there the sweep knows the segment
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the rows of segment " + id + " were not deleted: " + e.getMessage(), e);
        }
    }

    @Override
    public Map<String, Instant> listSegments() throws IOException {
        Map<String, Instant> out = new java.util.concurrent.ConcurrentHashMap<>();     // a scan calls back from several threads on a cluster
        try {
            ScanPolicy sp = new ScanPolicy();
            sp.filterExp = Exp.build(Exp.eq(Exp.stringBin("t"), Exp.val(tbl)));       // the server sends this table's entries only, not every table's
            connect.client().scanAll(sp, connect.namespace(), AsNames.SEGMENTS, (key, record) ->
                    out.put(record.getString("id"), Instant.ofEpochMilli(record.getLong("at"))));
        } catch (AerospikeException e) {
            throw new IOException(tbl + ": the segment registry is not readable: " + e.getMessage(), e);
        }
        return new LinkedHashMap<>(new java.util.TreeMap<>(out));
    }
}
