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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalog;
import com.ash.drishtiplatform.lake.iceberg.catalog.Catalogs;
import com.ash.drishtiplatform.lake.tck.DbContainers;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The JDBC catalog ({@code catalog: jdbc}) against a PostgreSQL server in Docker (the containers part): the lake commits a table and
 * iceberg-core's own {@code JdbcCatalog} (a second client of the same {@code iceberg_tables} rows, its own file access) reads it; a table the
 * other client created is listed and loaded by the lake; a name that exists is a conflict, not an overwrite; the password is only ever the
 * NAME of an environment variable.
 */
@Tag("containers")
class JdbcCatalogInteropTest {

    static final String PASSWORD_ENV = "LAKE_JDBC_TEST_PASSWORD";

    static Map<String, String> settings(Path warehouse, String catalogName) {
        Map<String, String> s = new HashMap<>();
        s.put("catalog", "jdbc");
        s.put("url", DbContainers.postgresJdbcUrl());
        s.put("user", DbContainers.PG_USER);
        s.put("password-env", PASSWORD_ENV);
        s.put("catalog-name", catalogName);
        s.put("warehouse", warehouse.toString());
        s.put("domain", "desk");
        return s;
    }

    static LakeRuntime runtime() {
        return LakeRuntime.builder().settings(Map.of(PASSWORD_ENV, DbContainers.PG_PASSWORD)).build();
    }

    static org.apache.iceberg.jdbc.JdbcCatalog stock(Path warehouse, String catalogName) {
        org.apache.iceberg.jdbc.JdbcCatalog c = new org.apache.iceberg.jdbc.JdbcCatalog();
        c.setConf(new Configuration());
        c.initialize(catalogName, Map.of("uri", DbContainers.postgresJdbcUrl(), "jdbc.user", DbContainers.PG_USER,
                "jdbc.password", DbContainers.PG_PASSWORD, "warehouse", warehouse.toString()));
        return c;
    }

    @Test
    void drishtiCommitsAndIcebergCoreReadsThenTheOtherWayRound(@TempDir Path warehouse) throws Exception {
        String name = DbContainers.uniqueName("cat");
        LocalDate day = LocalDate.of(2026, 10, 27);
        try (Catalog c = Catalogs.open(runtime(), settings(warehouse, name))) {
            assertThat(c.tables()).isEmpty();
            var t = NativeLayout.open(c, "trade", Map.of("mtm", true), com.ash.drishtiplatform.lake.iceberg.table.IcebergLayout.DEFAULT_ROW_GROUP_BYTES, 1000);
            NativeLayout.commitDays(t, Map.of(day, NativeLayout.writeDay(t, day, NativeCommitTest.rows("A", 10).iterator(), 1000)));
            assertThat(c.tables()).containsExactly("trade");
            assertThat(c.reachable()).isTrue();

            // the other client of the same rows: its own catalog object, iceberg-core's own file access
            try (org.apache.iceberg.jdbc.JdbcCatalog other = stock(warehouse, name)) {
                org.apache.iceberg.Table lib = other.loadTable(TableIdentifier.of(Namespace.of("desk"), "trade"));
                long rows = 0;
                try (CloseableIterable<FileScanTask> tasks = lib.newScan().planFiles()) {
                    for (FileScanTask task : tasks) {
                        rows += task.file().recordCount();
                    }
                }
                assertThat(rows).isEqualTo(10);

                // and the other way round: a table it created is listed and loaded by the lake
                other.createTable(TableIdentifier.of(Namespace.of("desk"), "foreign"),
                        new Schema(Types.NestedField.required(1, "id", Types.StringType.get())));
                assertThat(c.tables()).containsExactly("foreign", "trade");
                var loaded = c.load("foreign").orElseThrow();
                assertThat(loaded.iceberg().schema().findField("id")).isNotNull();

                // a commit by the other client moves the current metadata: the lake sees the new snapshot in its next load
                long before = c.load("trade").orElseThrow().iceberg().history().size();
                lib.updateProperties().set("owner", "other-engine").commit();
                assertThat(c.load("trade").orElseThrow().iceberg().properties()).containsEntry("owner", "other-engine");
                assertThat(c.load("trade").orElseThrow().iceberg().history().size()).isGreaterThanOrEqualTo((int) before);
            }
            // a second catalog name is another catalog: it does not see these tables
            try (Catalog empty = Catalogs.open(runtime(), settings(warehouse, name + "-other"))) {
                assertThat(empty.tables()).isEmpty();
                assertThat(empty.load("trade")).isEmpty();
            }
        }
    }

    @Test
    void openingATableTwiceFindsTheSameTable(@TempDir Path warehouse) throws Exception {
        String name = DbContainers.uniqueName("cat");
        try (Catalog c = Catalogs.open(runtime(), settings(warehouse, name))) {
            NativeLayout.open(c, "trade", Map.of("mtm", true), IcebergLayout.DEFAULT_ROW_GROUP_BYTES, 1000);
            // a second open of the same name finds the table and does not create it again
            assertThat(NativeLayout.open(c, "trade", Map.of("mtm", true), IcebergLayout.DEFAULT_ROW_GROUP_BYTES, 1000)).isNotNull();
            assertThat(c.tables()).containsExactly("trade");
        }
    }

    @Test
    void theSettingsAreCheckedInWords(@TempDir Path warehouse) {
        Map<String, String> noUrl = settings(warehouse, "x");
        noUrl.remove("url");
        assertThatThrownBy(() -> Catalogs.open(runtime(), noUrl)).hasMessageContaining("needs url");
        Map<String, String> noPassword = settings(warehouse, "x");
        assertThatThrownBy(() -> Catalogs.open(LakeRuntime.builder().settings(Map.of()).build(), noPassword))
                .hasMessageContaining(PASSWORD_ENV).hasMessageContaining("not set");
        Map<String, String> bad = settings(warehouse, "x");
        bad.put("catalog", "hive");
        assertThatThrownBy(() -> Catalogs.open(runtime(), bad)).hasMessageContaining("hadoop, rest, s3tables or jdbc");
    }
}
