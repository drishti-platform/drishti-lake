<!--
Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
-->
# Parquet fixtures

Written by `tools/tck/make_parquet_fixtures.py` (run with `$DRISHTI_PYTHON -I`; pyarrow, fixed values, nothing random). Each Parquet file
has its expected JSON lines beside it, **formatted by that script from the source values it gave pyarrow**, never read back from the Parquet:
an oracle independent of the Java rule that the lake's tests and the conformance kit hold the reader to (docs/GUIDE.md, "Parquet files").
Fewer than 1,300 rows in all.

| File | Rows | What it proves |
|---|---|---|
| `types.parquet`, `types.jsonl` | 50 (2 row groups, snappy) | one column per Parquet type the rule maps: bool; int8/16/32/64; uint8/16/32 (UINT32 above 2^31); float32 and float64 with NaN and infinities (read as null); decimal(12,4) and decimal(38,10); date; time(us); timestamps in ms (UTC), us (no zone), ns (UTC; values not a whole microsecond, and before 1970: the cut is a floor); strings; binary; UUID; lists (of numbers, of structs); a struct holding a struct; maps with text keys (an object) and int keys (an array of key and value); row 3 is null in every column |
| `pv-1000.2026-10-27.parquet`, `.jsonl` | 1,000 (5 row groups, zstd) | the kit's `pv` positions as Parquet: strings with quotes, newlines and accents; a list of structs; lists of doubles with null elements; dates; the file name carries the business date |
| `legacy-int96.parquet`, `.jsonl` | 6 | INT96 timestamps (Hive and old Spark) |
| `two-level-list.parquet`, `.jsonl` | 4 | a list written with `use_compliant_nested_type=False` (the element named `item`) |
| `with-ids.parquet`, `.jsonl` | 3 | every field with a Parquet field id (7, 9): read by id |
| `uint64.parquet` | 2 | refused by name before a row is read: a UINT64 column has no signed 64-bit number |
| `mixed-ids.parquet` | 1 | refused: some fields have ids and some have none |

The older two-level list layouts (`repeated <element>`, `<name>_tuple`) cannot be written by pyarrow; `LooseParquetTest` writes them with
parquet-java.
