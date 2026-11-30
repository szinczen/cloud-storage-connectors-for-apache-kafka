# Azure Blob source connector: Parquet fixes, test branch

**Status:** a test branch, not ready to merge. It holds the four commits of PR #656, two further commits (read errors, then types) which are not part of that PR, and this note. Drop this file before opening a pull request.

## What was wrong
With PR #656 alone, in tests with generated files:

- INT96 timestamps (Spark's default), decimals stored as fixed-length bytes, and column names such as `order id` or `order-id` gave **no records** from the whole file. The error was only logged.
- Decimals stored as INT32/INT64 (Spark's default up to precision 18) **silently lost their scale**: `1234.56` arrived as `123456`.
- A list `[1,2,3]` arrived as `[{"element":1},{"element":2},{"element":3}]`.

## What this build does
| Input | Output |
|---|---|
| Lists, including nested lists and lists of structs | plain arrays |
| DECIMAL, any storage type, also inside lists, structs and map values | Kafka Connect `Decimal` with the correct scale |
| INT96 timestamp | Kafka Connect `Timestamp` (**millisecond precision**, microseconds are dropped) |
| Column name which is not legal in Avro | other characters become `_` (`order id` -> `order_id`; collisions get `_2`, `_3`); a warning lists the changes |
| File which cannot be downloaded or read | see "Read errors" |

With this build you no longer need to change the Spark export for INT96 or decimals.

## Read errors (Parquet only)
- `errors.tolerance=none` (default): the task goes to **FAILED**. The status trace says, for example:
  `... polling thread has died: Parquet read error: could not read 'folder/file.parquet': ...`
- `errors.tolerance=all`: the same message is logged, **the rest of that file is skipped**, and the task keeps running.

With the default, one bad file stops the task, and it will stop on the same file again until the file is removed or fixed, or the setting is changed. A download error which reaches the connector also fails the task.

## Check before using it
1. **Consumers:** lists and decimals now have a different shape and type than before.
2. **JSON converter:** by default it writes a `Decimal` as Base64 (`1234.56` becomes `"AeJA"`). To get numbers, set `"value.converter.decimal.format": "NUMERIC"`. In a connector config, `value.converter.*` settings take effect only when `value.converter` is set there too (not tested on a real worker). A consumer which divided the old integer by 100 must stop doing so.
3. **Shared code:** the Parquet reader is also used by the S3 source connector. The change which adds the failure reason to the task status applies to all source tasks built on the shared module.

## Not changed
- `TIMESTAMP_MICROS` / `NANOS`, timestamps without time zone, and `TIME` in micros or nanos still arrive as plain numbers. A UTC-adjusted `TIMESTAMP_MILLIS` arrives as a `Timestamp`.
- `uint32` / `uint64` values above the signed range are still wrong (Spark has no unsigned types).
- These now fail with a read error: Brotli compression, maps with non-string keys, and repeated fields without a LIST annotation.
- `float16` and the Parquet `JSON` type arrive as bytes. `NaN` and `Infinity` appear as strings in JSON.

## How it was tested
- `./gradlew build -x integrationTest`: 976 unit tests, 1 failure (`S3SinkConfigTest.wrongPartSize()`, which also fails on unmodified `main`, c7289ad). Static analysis passes.
- 90 files, one per type or layout, generated with pyarrow: compared with PR #656, 59 give identical output and 16 which gave no records are now read. 12 differ: lists and integer-backed decimals (intended), and `float32` / `float64` only in how the test tool printed the numbers (same values). The other 3 are Brotli, a map with integer keys (both now fail with a read error) and an empty file.
- Value-by-value comparison: 3 files x 340,000 cells (decimals, INT96, nested lists, renamed columns, UUID) and 5 files x 800,000 cells (one per compression: none, Snappy, GZIP, Zstd, LZ4): no differences.
- List layouts from the Parquet backward-compatibility rules, covered by unit tests.
- The real `AzureBlobSourceTask` against the Azurite emulator, for both `errors.tolerance` values.

**Not tested:** real Azure storage, a real Kafka Connect worker, the Avro converter with Schema Registry, files written by real Spark or Databricks, dates before 1582 written by Spark, integration tests, and a task restart in the middle of a file.

## How to try it
1. Check out this branch and run `./gradlew :azure-source-connector:distTar` (tested with JDK 21). The package is in `azure-source-connector/build/distributions/`.
2. Replace the **whole** plugin directory (do not mix jars) and restart the workers.
3. Use a test environment, a new connector name and a test topic.
4. Compare the record count, and a sample of decimals, timestamps and lists, with the source data.
