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

import java.io.IOException;
import java.time.LocalDate;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;

/**
 * Deletes one row of a date the way Spark or another engine deletes in Iceberg (the parity kit's {@code delete-row}): iceberg-core's own
 * position-delete writer and one row-delta commit. The lake's loader never writes either; the kit needs it to prove that every read leaves the
 * row out (the Delta counterpart is a deletion vector, written by the kit's runner). Test support only.
 */
public final class IcebergRowDelete {

    private IcebergRowDelete() {
    }

    /**
     * @param tablePath the table's folder (root, domain, table name)
     * @param date      the business date of the row's partition
     * @param id        the row's {@code id}
     * @return the text the kit records for the step
     */
    public static String delete(String tablePath, LocalDate date, String id) throws IOException {
        Table table = new HadoopTables(new Configuration()).load(tablePath);
        int dateField = -1;
        for (int i = 0; i < table.spec().fields().size(); i++) {
            PartitionField f = table.spec().fields().get(i);
            if (table.schema().findColumnName(f.sourceId()).equals("business_date") && f.transform().isIdentity()) {
                dateField = i;
            }
        }
        if (dateField < 0) {
            throw new IllegalStateException(tablePath + " has no identity partition on business_date");
        }
        int days = (int) date.toEpochDay();
        Schema idOnly = table.schema().select("id");
        try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                DataFile file = task.file();
                Object day = file.partition().get(dateField, Object.class);
                if (!(day instanceof Integer d && d == days)) {
                    continue;
                }
                long row = 0, at = -1;
                try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(file.location())).project(idOnly)
                        .createReaderFunc(t -> GenericParquetReaders.buildReader(idOnly, t)).build()) {
                    for (Record r : rows) {
                        if (id.equals(String.valueOf(r.getField("id")))) {
                            at = row;
                            break;
                        }
                        row++;
                    }
                }
                if (at < 0) {
                    continue;
                }
                PositionDeleteWriter<Record> writer = Parquet.writeDeletes(table.io().newOutputFile(table.location() + "/data/pos-delete-" + java.util.UUID.randomUUID() + ".parquet"))
                        .forTable(table).rowSchema(null).withSpec(table.spec()).withPartition(file.partition()).overwrite().buildPositionWriter();
                try (writer) {
                    writer.write(PositionDelete.<Record>create().set(file.location(), at, null));
                }
                table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
                return "deleted one row";
            }
        }
        throw new IllegalArgumentException(id + " is not in " + tablePath + " on " + date);
    }
}
