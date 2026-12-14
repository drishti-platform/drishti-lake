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

import com.aerospike.client.Info;
import com.aerospike.client.cluster.Node;
import com.aerospike.client.IAerospikeClient;
import java.util.function.Function;

/**
 * The consistency check of a store's cluster, made when the store connects. A lake commits by writing the next log entry with a create-only
 * write; that is a single winner only where the namespace keeps one copy of the truth. So a single node is accepted, and so is a namespace
 * of an Enterprise cluster with {@code strong-consistency true}; a cluster of several nodes in the default (AP) mode is refused in words, because
 * in a network split the two halves can each accept a commit to the same table and the cluster then keeps only one of the two when it heals.
 * {@code database.accept-ap-risk: true} in the lake file accepts that risk.
 */
final class AsCluster {

    /** What the cluster says of itself: its node count and the namespace's configuration ({@code namespace/<name>} info text). */
    record View(int nodes, String namespaceInfo) {}

    private AsCluster() {
    }

    /** The view of the live cluster the client reached. */
    static View view(IAerospikeClient client, String namespace) {
        Node[] nodes = client.getNodes();
        String info = null;
        if (nodes.length > 0) {
            try {
                info = Info.request(nodes[0], "namespace/" + namespace);
            } catch (com.aerospike.client.AerospikeException e) {
                info = null;                                            // unreadable: with several nodes that is refused below, with one it does not matter
            }
        }
        return new View(nodes.length, info);
    }

    /** Whether the namespace's info text says {@code strong-consistency=true}. */
    static boolean strong(String namespaceInfo) {
        if (namespaceInfo == null) {
            return false;
        }
        for (String kv : namespaceInfo.split("[;\\s]+")) {
            if (kv.equals("strong-consistency=true")) {
                return true;
            }
        }
        return false;
    }

    /** Refuses a cluster of several nodes whose namespace is not strongly consistent, unless {@code accept}; the message says why and what to do. */
    static void check(String where, String namespace, View view, boolean accept) {
        if (view.nodes() <= 1 || accept || strong(view.namespaceInfo())) {
            return;
        }
        throw new IllegalStateException("Aerospike " + where + " has " + view.nodes() + " nodes and namespace " + namespace
                + " is not strongly consistent: a lake commits with a create-only write, and in a network split the two halves of such a cluster can each"
                + " accept a commit, so the split can keep only one of two commits (a commit that was acknowledged is lost when the cluster heals)."
                + " Use a single node, or an Enterprise namespace with strong-consistency true, or accept the risk with database.accept-ap-risk: true in the lake file");
    }
}
