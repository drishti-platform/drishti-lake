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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchWrite;
import com.aerospike.client.Bin;
import com.aerospike.client.Key;
import com.aerospike.client.Operation;
import com.aerospike.client.ResultCode;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

/** A full server write queue (DEVICE_OVERLOAD) is waited out and the write sent again; every other refusal is an error (no server needed). */
class AsSegmentOverloadTest {

    private static BatchWrite write(String id, int code) {
        BatchWrite w = new BatchWrite(new Key("ns", "set", id), new Operation[] {Operation.put(new Bin("a", "x"))});
        w.resultCode = code;
        return w;
    }

    @Test
    void onlyTheOverloadedWritesComeBackToBeSentAgain() throws IOException {
        List<BatchRecord> again = AsSegment.overloaded(List.of(write("1", ResultCode.OK), write("2", ResultCode.DEVICE_OVERLOAD),
                write("3", ResultCode.DEVICE_OVERLOAD)), "seg");
        assertEquals(2, again.size());
        assertEquals("2", again.get(0).key.userKey.toString());
        assertEquals(ResultCode.NO_RESPONSE, again.get(0).resultCode, "a fresh write, not the failed one: no answer yet");
    }

    @Test
    void anotherRefusalIsAnError() {
        IOException e = assertThrows(IOException.class, () -> AsSegment.overloaded(List.of(write("1", ResultCode.DEVICE_OVERLOAD),
                write("2", ResultCode.SERVER_MEM_ERROR)), "seg"));
        assertEquals(true, e.getMessage().contains("seg") && e.getMessage().contains("2"));
    }
}
