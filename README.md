# Shuffle Plugin for Apache Spark and S3 compatible storage services

This plugin allows storing [Apache Spark](https://spark.apache.org/) shuffle data on S3 compatible object storage (e.g.
S3A, COS). It uses the Java Hadoop-Filesystem abstraction for interoperability for COS, S3A and even local file systems.

The `main` branch is built for Spark 4 and supports Spark 4.0, 4.1, 4.2 and 4.3 (Scala 2.13, Java 17 or later).

Builds for the latest releases of Spark 3.4 and 3.5 are tagged with `vX.X-spark3` and tracked on branch
[release-spark3](https://github.com/pspoerri/spark-s3-shuffle/tree/release-spark3). Use
[v0.9.6](https://github.com/IBM-Labs/spark-s3-shuffle/releases/tag/v0.9.6) for older versions of Spark 3.2 to 3.5.
Builds for Spark 3.1.x are tagged with `vX.X-spark3.1` and tracked on branch
[spark-3.1](https://github.com/pspoerri/spark-s3-shuffle/tree/spark-3.1).

*Note*: This plugin is based on [Apache Spark Pull Request #34864](https://github.com/apache/spark/pull/34864/files). It
has since been significantly rewritten.

Examples are available [here](./examples).

## Building

```bash
sbt package  # Creates a minimal jar.
sbt assembly # Creates the full assembly with all dependencies, notably hadoop cloud.
```

The default is Spark 4.3.0 with Scala 2.13. Other versions are selected with environment variables:

```bash
SPARK_VERSION=4.1.4 SCALA_VERSION=2.13.17 sbt package
```

## Formatting Code

Formatting is done with `scalafmt`. This can be triggered with the following configuration.

```bash
sbt scalafmtAll  # Format the source code
sbt scalafmtSbt  # Format the SBT.
```


## Required configuration

These configuration values need to be passed to Spark to load and configure the plugin:

- `spark.shuffle.manager`: The shuffle manager. Needs to be set to `org.apache.spark.shuffle.sort.S3ShuffleManager`.
- `spark.shuffle.sort.io.plugin.class`: The sort io plugin class. Needs to be set to
  `org.apache.spark.shuffle.S3ShuffleDataIO`.
- `spark.shuffle.s3.rootDir`: Root dir for the shuffle files. Examples:
    - `s3a://zrlio-tmp/` (Hadoop-AWS + AWS-SDK)
    - `cos://zrlio-tmp.resources/` (Hadoop-Cloud + Stocator)

  Individual blocks are prefixed in order to get improved performance when accessing them on the remote filesystem.
  The generated paths look like this: `${rootDir}/${mapId % 10}/${appId}/${shuffleId}/ShuffleBlock{.data / .index}`.

  The number of prefixes can be controlled with the option `spark.shuffle.s3.folderPrefixes`.

### Features

Changing these values might have an impact on performance.

- `spark.shuffle.s3.bufferSize`: Default buffer size when writing (default: `8388608`)
- `spark.shuffle.s3.maxBufferSizeTask`: Maximum size of the prefetched blocks per task (default: `134217728`)
- `spark.shuffle.s3.maxConcurrencyTask`: Number of blocks a task fetches concurrently (default: `10`).
- `spark.shuffle.s3.cachePartitionLengths`: Cache partition lengths in memory (default: `true`)
- `spark.shuffle.s3.cacheChecksums`: Cache checksums in memory (default: `true`)
- `spark.shuffle.s3.cleanup`: Cleanup the shuffle files (default: `true`)
- `spark.shuffle.s3.folderPrefixes`: The number of prefixes to use when storing files on S3
  (default: `10`, minimum: `1`).

  **Note**: This option can be used to optimize performance on object stores which have a prefix rate-limit.
- `spark.shuffle.checksum.enabled`: Enables checksums on Shuffle files (default: `true`)
- `spark.shuffle.checksum.algorithm`: Checksum algorithm: `ADLER32` (default), `CRC32` or `CRC32C`.
- `spark.shuffle.s3.useSparkShuffleFetch`: Uses the Spark shuffle fetch iterator.

  **Note**: This uses `spark.storage.decommission.fallbackStorage.path` instead of `spark.shuffle.s3.rootDir`.

### Debug configuration options

Configuration options used for debugging:

- `spark.shuffle.s3.alwaysCreateIndex`: Always create an index file, even if all partitions have empty length (
  default: `false`)

  **Note**: Creates additional overhead if active.

- `spark.shuffle.s3.useBlockManager`: Use the Spark block manager to compute blocks (default: `true`).

  **Note**: Disabling this feature uses the file system listing to determine which shuffle blocks should be read.

- `spark.shuffle.s3.forceBatchFetch`: Force batch fetch for Shuffle Blocks (default: `false`)

  **Note**: Can lead to invalid results.

## Testing

The tests store the shuffle data in a temporary directory. To run them against an S3 compatible object store copy
[.env.example](./.env.example) to `.env` and follow the instructions in the file.

[test/s3-server](./test/s3-server) contains a small S3 server for this purpose, which does not require a cloud account:

```bash
docker compose -f test/s3-server/compose.yaml up -d
set -a; source test/s3-server/s3.env; set +a
sbt test
```

The following configuration options need to be passed
to Java > 11:

```bash
  --add-opens=java.base/java.lang=ALL-UNNAMED
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
  --add-opens=java.base/java.io=ALL-UNNAMED
  --add-opens=java.base/java.net=ALL-UNNAMED
  --add-opens=java.base/java.nio=ALL-UNNAMED
  --add-opens=java.base/java.util=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
  --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED
  --add-opens=java.base/sun.security.action=ALL-UNNAMED 
  --add-opens=java.base/sun.util.calendar=ALL-UNNAMED
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED
```

## Benchmark

`S3ShuffleBenchmark` writes and reads a shuffle with random data and verifies the records. The shuffle data is stored on
S3 if configured (see [.env.example](./.env.example)), in a temporary directory otherwise.

Results are documented in [docs/Benchmark.md](./docs/Benchmark.md).

```bash
# Arguments: maps reduces megabytes rounds writer(unsafe|bypass|sort) [key=value ...]
sbt "Test/runMain org.apache.spark.shuffle.S3ShuffleBenchmark 32 32 32 5 unsafe"

# Compare with a different setting
sbt "Test/runMain org.apache.spark.shuffle.S3ShuffleBenchmark 32 32 32 5 unsafe spark.shuffle.s3.maxConcurrencyTask=1"
```

To run it on a cluster [install and configure the plugin](#usage), create the test jar with `sbt Test/package` and pass it
to `spark-submit`:

```bash
spark-submit --class org.apache.spark.shuffle.S3ShuffleBenchmark --conf spark.shuffle.s3.rootDir=SHUFFLE_ROOT \
    spark-s3-shuffle_2.13-SPARK_VERSION_SNAPSHOT-tests.jar 32 32 32 5 unsafe
```

## Usage

Copy one of the following files to your spark path:

- `spark-s3-shuffle_2.13-SPARK_VERSION_SNAPSHOT-jar-with-dependencies.jar` (created by `sbt assembly`)
- `spark-s3-shuffle_2.13-SPARK_VERSION_SNAPSHOT.jar` (created by `sbt package`)

### With S3 Plugin

Add the following lines to your Spark configuration:

- `S3A_ACCESS_KEY`: S3 access key.
- `S3A_SECRET_KEY`: S3 secret key.
- `S3A_ENDPOINT`: The S3 endpoint e.g. `http://10.40.0.29:9000`
- `SHUFFLE_ROOT`: The Shuffle root for the shuffle plugin e.g. `s3a://zrlio-tmp/s3-benchmark-shuffle`.

```
    --conf spark.hadoop.fs.s3a.access.key=S3A_ACCESS_KEY
    --conf spark.hadoop.fs.s3a.secret.key=S3A_SECRET_KEY
    --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false # Optional if https is not enabled.
    --conf spark.hadoop.fs.s3a.endpoint=S3A_ENDPOINT
    --conf spark.hadoop.fs.s3a.path.style.access=true

    --conf spark.shuffle.manager="org.apache.spark.shuffle.sort.S3ShuffleManager"
    --conf spark.shuffle.sort.io.plugin.class="org.apache.spark.shuffle.S3ShuffleDataIO"
    --conf spark.hadoop.fs.s3a.impl="org.apache.hadoop.fs.s3a.S3AFileSystem" # Replace with your file storage
    --conf spark.shuffle.s3.rootDir=SHUFFLE_ROOT
```

**Optional**: Manually add the AWS SDK if you want to use `spark-s3-shuffle_2.13-1.0-SNAPSHOT.jar`:

```
    --conf spark.driver.extraClassPath='/opt/spark/jars/bundle-2.35.4.jar:/opt/spark/jars/hadoop-aws-3.5.0.jar'
    --conf spark.executor.extraClassPath='/opt/spark/jars/bundle-2.35.4.jar:/opt/spark/jars/hadoop-aws-3.5.0.jar'
```

Spark 4 uses the AWS SDK v2 (`software.amazon.awssdk:bundle`). The versions need to match your Spark version:

| Spark    | `hadoop-aws` | `software.amazon.awssdk:bundle` |
|----------|--------------|---------------------------------|
| 4.0      | 3.4.1        | 2.25.53                         |
| 4.1      | 3.4.2        | 2.29.52                         |
| 4.2, 4.3 | 3.5.0        | 2.35.4                          |

#### Performance Tuning

Consider adapting the following configuration variables:

- The concurrency of the S3 prefetcher can be increased by configuring `spark.shuffle.s3.maxConcurrencyTask`. This
  value controls the number of threads prefetching blocks which are due to be read.

  Default: `10`.

- All tasks of an executor share the connections of S3A, which are limited by `spark.hadoop.fs.s3a.connection.maximum`.
  Prefetch threads without a connection have to wait. Consider increasing the limit if it is lower than the number of
  cores per executor multiplied by `spark.shuffle.s3.maxConcurrencyTask`.

  Default: `500`.

- Dynamic allocation: Disable `spark.dynamicAllocation.shuffleTracking.enabled` to scale in executors which wrote shuffle
  data. Spark otherwise keeps them until the shuffle is removed, even though the data is stored on S3.

  Shuffle tracking is not required, because the plugin tells Spark that the shuffle data is stored reliably
  (`supportsReliableStorage`). Finished map tasks therefore don't run again if their executor is lost.

  **Recommended**: `false`, default `true`.

- Increase the block size for the S3A filesystem with `spark.hadoop.fs.s3a.block.size`. This value
  effects the number of partitions created by Spark (if the input data is located on S3 as well).
  By default the block size is 32 MiB. If the value is increased to 128 MiB Spark will
  create less partitions and thus create bigger partition blocks.

  **Recommmended:** `134217728`, default `33554432`.

- Reduce the multi-part size to increase the upload speed for smaller-objects by configuring
  `spark.hadoop.fs.s3a.multipart.size`. Reason S3A shuffle partitions are typically below 128 MiB.
  Decreasing the multi-part size will allow S3A to upload more blocks concurrently.

  **Recommended**: `33554432`, default `67108864`

  **Note**: This has an effect on the maximum file size that can be stored on S3.

### With COS/Stocator Plugin

- `COS_ACCESS_KEY`: The key to access COS.
- `COS_SECRET_KEY`: The secret key to COS.
- `COS_ENDPOINT`: The COS endpoint e.g. `https://s3.direct.us-south.cloud-object-storage.appdomain.cloud`
- `SHUFFLE_ROOT`: The root dir for shuffle `cos://zrlio-tmp/s3-benchmark-shuffle`

```
    --conf spark.hadoop.fs.s3a.fast.upload=true
    --conf spark.hadoop.fs.cos.flat.list=false
    --conf spark.hadoop.fs.stocator.scheme.list=cos
    --conf spark.hadoop.fs.stocator.cos.scheme=cos
    --conf spark.hadoop.fs.stocator.cos.impl=com.ibm.stocator.fs.cos.COSAPIClient
    --conf spark.hadoop.fs.cos.impl=com.ibm.stocator.fs.ObjectStoreFileSystem
    --conf spark.hadoop.fs.cos.resources.access.key=COS_ACCESS_KEY
    --conf spark.hadoop.fs.cos.resources.endpoint=COS_ENDPOINT
    --conf spark.hadoop.fs.cos.resources.secret.key=COS_SECRET_KEY
    --conf spark.shuffle.manager="org.apache.spark.shuffle.sort.S3ShuffleManager"
    --conf spark.shuffle.sort.io.plugin.class="org.apache.spark.shuffle.S3ShuffleDataIO"
    --conf spark.shuffle.s3.rootDir=SHUFFLE_ROOT
```
