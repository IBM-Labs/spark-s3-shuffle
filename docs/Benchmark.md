# Benchmark

How long does a shuffle on S3 take compared to a shuffle on local storage?

Two kinds of benchmarks answer this: a [synthetic benchmark](#synthetic-benchmark), which only writes and reads a shuffle,
and four [TPC-DS](#tpc-ds) queries, which show the effect on real queries.

**Result:** With a remote object store, four TPC-DS queries with large shuffles take 50% to 73% longer than with the
shuffle of Spark on the internal SSD at 100 GB and 1 TB. In return the shuffle data survives the loss of executors, and
executors can be removed at any time.

## Setup

- Apple M5 Pro with 18 cores and 64 GB memory, Spark in a single JVM
- **Remote S3:** S3-compatible object store hosted at OVH Milan, connected with 10 Gbit/s. A read takes 20 to 30 ms.
- **Local:** The shuffle of Spark (`spark.shuffle.manager=sort` with `LocalDiskShuffleDataIO`) on the internal SSD of the
  same machine. The shuffle data is never sent to another machine, so this is a lower bound.
- Measured on 2026-12-25 and 2026-12-26

### Synthetic benchmark

[`S3ShuffleBenchmark`](../src/test/scala/org/apache/spark/shuffle/S3ShuffleBenchmark.scala) measures the shuffle on its own,
without reading tables or running a query:

- Every map task generates records with a random key and a random value of 100 bytes. Random data can't be compressed, so
  the amount of data on S3 is close to the configured size.
- The number of map tasks, reducers and megabytes determines the size of the blocks. This allows to test many small blocks
  as well as a few large ones.
- **Write** is the time of the map stage, including generating the records. **Read** is the time to fetch and hash all
  records.
- A small shuffle runs first to warm up the JVM. Every round compares the number of records and their hashes with the
  generated data, which isn't part of the measured time.

The synthetic benchmark shows the differences between variants most clearly, but exaggerates them: Real queries also spend
time on reading tables and on computing.

### TPC-DS

The benchmark uses the queries q4, q16, q67 and q93, which have large shuffles. The query texts are those of the tests of
Spark 3.5.5 (`sql/core/src/test/resources/tpcds`). The tables are in the same remote object store as the shuffle data, also for
the local shuffle, unless noted otherwise. All variants return the same results without failed tasks.

### TPC-DS test data

The tables were generated with [DuckDB](https://duckdb.org/) 2.0.1. Its
[`tpcds` extension](https://duckdb.org/docs/stable/core_extensions/tpcds) contains the data generator of TPC-DS, so neither
the TPC-DS tools nor a Spark cluster are required:

1. `CALL dsdgen(sf = ...)` creates the 24 tables in a DuckDB database. The scale factor is the nominal size of the raw data
   in GB.
2. `COPY ... TO` writes every table to a folder of Parquet files, compressed with Snappy. Large tables are written by
   several threads with one file each. The tables aren't partitioned.
3. The number of rows in the Parquet files was compared with the database for 100 GB and 1 TB.

| Scale | Rows | Parquet files | Size | How the data got to S3 |
|---|---|---|---|---|
| 10 GB | 191,496,658 | 87 | 3.5 GB | Generated in memory, uploaded |
| 100 GB | 959,037,925 | 150 | 30.8 GB | Generated in a database on disk, uploaded |
| 1 TB | 6,347,386,015 | 176 | 303 GB | Generated in a database on disk, written directly to S3 by DuckDB |

DuckDB can't generate the data directly into Parquet files. At 1 TB, the temporary database took 263 GB and about 21 minutes
to generate on an external USB SSD, and writing the tables to S3 another 10 minutes.

This script generates the tables for Spark (`pip install duckdb`):

```python
import duckdb, os

scale, target = 10, "tpcds/sf10"
db = duckdb.connect("tpcds.duckdb", config={"preserve_insertion_order": False})  # Temporary, can be deleted afterwards.
db.execute("INSTALL tpcds; LOAD tpcds")
db.execute(f"CALL dsdgen(sf = {scale})")
for (table,) in db.execute("SHOW TABLES").fetchall():
    os.makedirs(f"{target}/{table}", exist_ok=True)
    db.execute(f"""COPY {table} TO '{target}/{table}'
        (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE 1000000, PER_THREAD_OUTPUT true, OVERWRITE_OR_IGNORE true)""")
    rows = db.execute(f"SELECT count(*) FROM {table}").fetchone()
    assert rows == db.execute(f"SELECT count(*) FROM '{target}/{table}/*.parquet'").fetchone(), table
```

To write directly to S3, load the `httpfs` extension, add the credentials with `CREATE SECRET (TYPE s3, ...)` and use an
`s3://` path as the target.

## Spark 4.3

Spark 4.3.0 with Scala 2.13 and 18 cores. The plugin was built from the experimental branch for merging map outputs, with
merging disabled.

### TPC-DS results

Query times in seconds. S3 is the mean of two passes, local a single pass, each in a new JVM.

| Scale | Query | Shuffle data | Local | S3 | Overhead |
|---|---|---|---|---|---|
| 100 GB | q4 | 7.9 GB | 68.2 | 105.2 | +54% |
| 100 GB | q16 | 4.0 GB | 17.2 | 30.9 | +80% |
| 100 GB | q67 | 10.2 GB | 44.3 | 85.0 | +92% |
| 100 GB | q93 | 6.8 GB | 30.0 | 55.6 | +85% |
| 100 GB | **Total** | 28.9 GB | **159.6** | **276.6** (284.6, 268.7) | +73% |
| 10 GB | **Total** | 3.3 GB | not measured | **46.8** (43.5, 50.1) | |

Settings which differ from the default:

| Setting | Value |
|---|---|
| `spark.hadoop.fs.s3a.multipart.size`, `spark.hadoop.fs.s3a.multipart.threshold` | `8M` |
| `spark.hadoop.fs.s3a.fast.upload.active.blocks` | `32` |
| `spark.hadoop.fs.s3a.connection.timeout` | `30000` |

### Synthetic benchmark results

`S3ShuffleBenchmark` with 64 reducers and the `unsafe` writer on the remote S3. Times in seconds, median of four rounds
(two runs with two rounds each).

| Data | Blocks | Map outputs | S3A upload | Write | Read |
|---|---|---|---|---|---|
| 1 GB | 40 KB | 400 × 2.6 MB | Default | 8.6 | 8.5 |
| 1 GB | 40 KB | 400 × 2.6 MB | 8 MB parts, 8 at once | 8.0 | 8.0 |
| 2 GB | 400 KB | 80 × 26 MB | Default | 6.3 | 5.3 |
| 2 GB | 400 KB | 80 × 26 MB | 8 MB parts, 8 at once | 5.3 | 5.1 |

Small blocks are expensive: The shuffle with 40 KB blocks takes longer than the one with 400 KB blocks, although it only
has half of the data.

## Spark 3.5: Effect of the read improvements

Measured with Spark 3.5.5 and Scala 2.12, before the move to Spark 4. The values can't be compared directly with those
above. The details are in [#100](https://github.com/IBM-Labs/spark-s3-shuffle/pull/100).

- **Before:** Only requests the required range (9720a05), but adapts the number of threads to the latency.
- **After:** Also fetches the blocks concurrently from the start (#100).

### TPC-DS results

Sum of the median query times, default settings except for `fs.s3a.connection.timeout=30000`. In brackets the overhead
compared to the local shuffle.

| Scale | Rounds | Shuffle data | Local | Before | After |
|---|---|---|---|---|---|
| 10 GB | 3 | 3.3 GB | 31 s | 90 s (+187%) | **52 s** (+67%) |
| 100 GB | 3 | 29 GB | 181 s | 447 s (+147%) | **300 s** (+65%) |
| 1 TB | 1 | 239 GB | 1966 s | 3371 s (+71%) | **2955 s** (+50%) |

At 1 TB, the spill files of the S3 variants were on an external USB SSD, those of the local shuffle on the internal SSD.

### Synthetic benchmark results

`S3ShuffleBenchmark` with 6 cores on the remote S3, default settings. Medians of 6 rounds (1 GB: 4 rounds).
"v0.9.6-14" is the `main` branch of IBM-Labs without the fixes and improvements.

| | Local | v0.9.6-14 | After |
|---|---|---|---|
| Read 48 MB, 2304 blocks | 0.08 s | 20.87 s | **1.98 s** |
| Read 128 MB, 144 blocks | 0.05 s | 3.87 s | **0.75 s** |
| Read 1 GB, 256 blocks | 0.33 s | 15.82 s | **3.18 s** |
| Write 48 MB, 2304 blocks | 0.05 s | 3.95 s | **3.26 s** |
| Write 128 MB, 144 blocks | 0.08 s | **1.58 s** | 1.60 s |
| Write 1 GB, 256 blocks | 0.58 s | **5.70 s** | 5.91 s |

Reads are 5 to 10 times as fast. The differences when writing 128 MB and 1 GB are within the variation between the rounds.

## Spark 3.5: S3 on the same disk

How much of the overhead comes from S3 itself and not from the storage? For this comparison an S3 server (VersityGW) ran on
the same machine and stored its data on an external USB SSD. Spark 3.5.5 with 6 cores, median of nine rounds (40 GB: two
rounds).

| | Internal SSD, local | USB SSD, local | USB SSD behind S3 |
|---|---|---|---|
| Write 48 MB, 2304 blocks | 0.06 s | 0.07 s | 0.22 s |
| Read 48 MB, 2304 blocks | 0.08 s | 0.11 s | 0.51 s |
| Write 1 GB | 0.56 s | 2.29 s | 3.64 s |
| Read 1 GB | 0.35 s | 0.35 s | 0.44 s |
| Write 40 GB | 22 s | 91 s | 108 s |
| Read 40 GB | 13 s | 12 s, 35 s | 37 s |

- With a lot of data S3 costs little: Writing 40 GB takes about 18% longer than writing to the same disk directly.
- The reads mostly came from the file cache and say little about the disks.
- The S3 variant used `fs.s3a.directory.marker.retention=keep` and uploaded every file in one part.
- TPC-DS at 100 GB, with the tables on the internal SSD, took 107 s with the shuffle on the internal SSD and 240 s on the USB
  SSD (mean of two passes). There is no result for S3: Three of four queries failed because the S3 server stopped sending
  data.

## Storage

Random access from the same machine, average of two passes of 3 s each. The file cache is bypassed for the SSDs.

| | Internal SSD | External USB SSD | Remote S3 |
|---|---|---|---|
| Read 4 KB, 1 at once | 15,500 IOPS | 6,100 IOPS | 34 IOPS |
| Read 4 KB, 32 at once | 232,000 IOPS | 55,000 IOPS | 1,530 IOPS |
| Read 512 KB, 18 at once | 13,400 MB/s | 535 MB/s | 232 MB/s |
| Read 512 KB, 180 at once | – | – | 1,030 MB/s |
| Write 512 KB, 18 at once | 12,600 MB/s | 500 MB/s | 69 MB/s |
| Write 512 KB, 180 at once | – | – | 128 MB/s |

The object store only gets fast with many concurrent requests. This is why fetching the blocks concurrently helps.

## Limits

- One machine and one remote object store. A cluster closer to its object store can behave differently.
- Only four TPC-DS queries with large shuffles. Queries with little shuffle data should be affected less.
- Few rounds: Differences of a few percent can't be told apart from noise.

## Reproduce

The synthetic benchmark, with S3 configured as described in [.env.example](../.env.example). See the
[README](../README.md#benchmark) for the arguments:

```bash
# 40 KB blocks: 400 maps, 64 reducers, 1024 MB, 2 rounds
sbt "Test/runMain org.apache.spark.shuffle.S3ShuffleBenchmark 400 64 1024 2 unsafe spark.hadoop.fs.s3a.connection.timeout=30000"
# 400 KB blocks
sbt "Test/runMain org.apache.spark.shuffle.S3ShuffleBenchmark 80 64 2048 2 unsafe spark.hadoop.fs.s3a.connection.timeout=30000"
```

For TPC-DS, generate the tables with the [script above](#tpc-ds-test-data). The runner for the queries isn't part of this
repository.
