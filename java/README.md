<!-- Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE. -->
# The Java reactor

`./mvnw clean verify` (JDK 21 or later) builds and tests every module; `-pl <module> -am` one module and what it needs. Never
`install` from a working tree: releases are installed from a tag only (decision R-1, as Drishti Rachana).

| Module | Packages | Depends on |
|---|---|---|
| `lake-bom` | | the product's own pinned third-party versions, for hosts to import |
| `lake-api` | `com.ash.drishtiplatform.lake` (`LakeRuntime`, `LakeOptions`, `LakeRoots`), `com.ash.drishtiplatform.lake.spi` (`TableStore`, `StorageProvider`, `Storage`, `LakeCatalog`, `RowSource`, `Capabilities`), `com.ash.drishtiplatform.lake.read` (`LakeReader`, `TableReader`, `TableSnapshot`) | the JDK; tools-settings |
| `lake-io` | `com.ash.drishtiplatform.lake.io`, `com.ash.drishtiplatform.lake.common`, `com.ash.drishtiplatform.lake.rows` | lake-api, tools-net; Parquet, AWS SDK S3, snappy, zstd, lz4, Caffeine |
| `lake-config` | `com.ash.drishtiplatform.lake.config` (the lake file) | lake-api; Jackson YAML |
| `lake-delta` | `com.ash.drishtiplatform.lake.delta` (`.read`, `.write`, `.table`) | lake-io, tools-net; Delta Kernel (native engine) |
| `lake-iceberg` | `com.ash.drishtiplatform.lake.iceberg` (`.catalog`, `.expr`, `.io`, `.manifest`, `.meta`, `.read`, `.scan`, `.types`, `.write`, `.table`, `.external`) | lake-io, tools-net, tools-concurrent, tools-time; iceberg-core, iceberg-aws |
| `lake-files` | `com.ash.drishtiplatform.lake.files` (the plain-file store) | lake-io |
| `lake-load` | `com.ash.drishtiplatform.lake.load` (the loader, undo, retention, check), `com.ash.drishtiplatform.lake.inbox` | lake-io, lake-config, lake-delta, lake-iceberg, lake-files, lake-contracts |
| `lake-memory` | `com.ash.drishtiplatform.lake.memory` (`.store`): the in-memory lake, `mem://` | lake-io, lake-config, lake-delta |
| `lake-postgres` | `com.ash.drishtiplatform.lake.postgres`: the PostgreSQL store (typed day-partitioned tables, COPY writer, the log in the database); needs the PostgreSQL driver | lake-io, lake-rowstore |
| `lake-aerospike` | `com.ash.drishtiplatform.lake.aerospike`: the Aerospike store (a record per row, the log in the namespace, batch writer); needs the Aerospike client; internal, no public package | lake-io, lake-rowstore |
| `lake-rowstore` | `com.ash.drishtiplatform.lake.rowstore`: the segment log the database stores share (versions, undo by load id, delete of dates, time travel, rewrite, sweep); internal | lake-api |
| `lake-contracts` | `com.ash.drishtiplatform.lake.contract` (`Contract`, `ContractChecker`) | Jackson YAML |
| `lake-tck` | `com.ash.drishtiplatform.lake.tck` (the S3 simulator, delta-rs runner, test roots) | test support only |
| `lake-guards` | the guards | nothing |

Third-party versions are pinned in `java/pom.xml` and exported to hosts by `lake-bom`; the product's own pins are the versions the build
resolves. The enforcer refuses any host artifact and any Spring artifact outside test scope.

Tests: four JVMs (`lake.test.forks`), each with its temp folder under the module's `target/tmp`. The third-party and host types the code still carries, and
the guards that make that list only shrink: [SPLIT_EXEMPTIONS.md](SPLIT_EXEMPTIONS.md). Build, install and the IDE: [../docs/BUILD_AND_IDE.md](../docs/BUILD_AND_IDE.md).
