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
package com.ash.drishtiplatform.lake.iceberg.table;

import static org.assertj.core.api.Assertions.assertThat;

import com.ash.drishtiplatform.lake.iceberg.catalog.Catalog;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalogs;
import com.ash.drishtiplatform.lake.read.ColumnAsk;
import com.ash.drishtiplatform.lake.read.LakeAddress;
import com.ash.drishtiplatform.lake.read.LakeReader;
import com.ash.drishtiplatform.lake.read.TableSnapshot;
import com.ash.drishtiplatform.lake.spi.AsOf;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** i12 S0: a delete file must change the day's stamp, or a cache keyed by it serves the deleted row (design F1). */
class IcebergDayStampDeletesTest {

    @Test
    void aPositionDeleteFileChangesTheDaysStamp(@TempDir Path root) throws Exception {
        LocalDate day = LocalDate.of(2026, 10, 27);
        var rt = com.ash.drishtiplatform.lake.LakeRuntime.fromProcess();
        String location;
        try (Catalog c = Catalogs.open(rt, Map.of("root", root.toString(), "domain", "desk"))) {
            com.ash.drishtiplatform.lake.iceberg.Table t = NativeLayout.open(c, "trade", Map.of("mtm", true), IcebergLayout.DEFAULT_ROW_GROUP_BYTES, 1000);
            NativeLayout.commitDays(t, Map.of(day, NativeLayout.writeDay(t, day, NativeCommitTest.rows("A", 10).iterator(), 1000)));
            location = t.metadata().location();
        }
        String before;
        try (LakeReader lake = IcebergLakeReader.open(rt, LakeAddress.of(root.toString(), "desk"))) {
            before = lake.table("trade").snapshot(AsOf.LATEST).orElseThrow().dayStamp(day);
        }
        Table lib = new HadoopTables(new Configuration()).load(location);
        DataFile file;
        try (CloseableIterable<FileScanTask> tasks = lib.newScan().planFiles()) {
            file = tasks.iterator().next().file();
        }
        PositionDeleteWriter<Record> pw = Parquet.writeDeletes(lib.io().newOutputFile(location + "/data/pos-delete.parquet"))
                .forTable(lib).rowSchema(null).withSpec(lib.spec()).withPartition(file.partition()).overwrite().buildPositionWriter();
        try (pw) {
            pw.write(PositionDelete.<Record>create().set(file.location(), 3L, null));       // A-003: the rows are written sorted by id
        }
        lib.newRowDelta().addDeletes(pw.toDeleteFile()).commit();

        try (LakeReader lake = IcebergLakeReader.open(rt, LakeAddress.of(root.toString(), "desk"))) {
            String after = lake.table("trade").snapshot(AsOf.LATEST).orElseThrow().dayStamp(day);
            assertThat(after).isNotEqualTo(before);
        }
    }
}
