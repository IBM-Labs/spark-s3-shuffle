//
// Copyright 2022- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache 2.0
//

/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.shuffle

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark._
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.rdd.RDD
import org.apache.spark.shuffle.helper.S3ShuffleHelper
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.{
  S3ChecksumValidationStream,
  S3ShuffleBlockStream,
  ShuffleBlockBatchId,
  ShuffleDataBlockId
}
import org.apache.spark.util.Utils
import org.scalatest.concurrent.Eventually._
import org.scalatest.concurrent.{Signaler, ThreadSignaler, TimeLimits}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.SpanSugar._

import java.io.{ByteArrayInputStream, File, InputStream}
import java.net.URLClassLoader
import java.nio.file.Files
import java.util.UUID
import java.util.zip.CRC32
import scala.jdk.CollectionConverters._
import scala.concurrent.Await
import scala.util.Random

/*
 * The test has been adapted from the following pull request https://github.com/apache/spark/pull/34864/files .
 *
 * The shuffle data is stored on S3 if S3_BUCKET is set (see .env.example), in a temporary directory otherwise.
 */
class S3ShuffleManagerTest extends AnyFunSuite with TimeLimits {
  private implicit val signaler: Signaler = ThreadSignaler
  private val useSparkShuffleFetch = sys.env.getOrElse("USE_SPARK_SHUFFLE_FETCH", "false").toBoolean

  private val s3Bucket = S3TestStorage.bucket
  private val s3Settings = S3TestStorage.settings
  private lazy val hadoopConf = SparkHadoopUtil.newConfiguration(new SparkConf().setAll(s3Settings))

  test("foldByKey uses the SortShuffleWriter") {
    withSparkContext() { (sc, _) => checkFoldByKey(sc) }
  }

  test("groupByKey uses the BypassMergeSortShuffleWriter") {
    withSparkContext() { (sc, _) =>
      val rdd = sc.parallelize(0 until 10000, 4).map(v => (v % 100, v)).groupByKey(5)
      assert(handle(rdd).isInstanceOf[sort.BypassMergeSortShuffleHandle[_, _]])
      val result = rdd.mapValues(_.toSeq.sorted).collectAsMap()
      assert(result == (0 until 10000).groupBy(_ % 100))
    }
  }

  test("sortByKey uses the UnsafeShuffleWriter") {
    withSparkContext("spark.shuffle.sort.bypassMergeThreshold" -> "1") { (sc, _) => checkSortByKey(sc) }
  }

  test("combineByKey") {
    withSparkContext() { (sc, _) =>
      val numKeys = 100000
      val numPartitions = 20
      val result = sc
        .parallelize(0 until numPartitions, numPartitions)
        .flatMap(index => Iterator.tabulate(numKeys)(key => (key, key * index)))
        .combineByKey((_: Int) => 1, (count: Int, _: Int) => count + 1, (a: Int, b: Int) => a + b)
        .sortByKey()
        .collect()
      assert(result.toSeq == (0 until numKeys).map((_, numPartitions)))
    }
  }

  test("sql") {
    withSparkContext(
      "spark.sql.shuffle.orderIndependentChecksum.enabled" -> "true",
      "spark.sql.autoBroadcastJoinThreshold" -> "-1"
    ) { (sc, _) =>
      val spark = SparkSession.builder().config(sc.getConf).getOrCreate()
      val numValues = 10000L
      val numKeys = 100L
      val values = spark.range(0, numValues, 1, 4).selectExpr("id", s"id % $numKeys AS key")
      // More partitions than spark.shuffle.sort.bypassMergeThreshold.
      val counts = values.repartition(250).groupBy("key").count()
      val result = values.join(counts, "key").selectExpr("count(*)", "min(count)", "max(count)", "sum(id)").head()
      assert(result.getLong(0) == numValues)
      assert(result.getLong(1) == numValues / numKeys)
      assert(result.getLong(2) == numValues / numKeys)
      assert(result.getLong(3) == numValues * (numValues - 1) / 2)
    }
  }

  // The buffer sizes are used by the S3 reader (first) and the Spark shuffle fetch (others).
  Seq(
    "minimal buffers" -> Seq(
      "spark.shuffle.s3.maxBufferSizeTask" -> "1",
      "spark.reducer.maxSizeInFlight" -> "0",
      "spark.network.maxRemoteBlockSizeFetchToMem" -> "0"
    ),
    "CRC32 checksums" -> Seq("spark.shuffle.checksum.algorithm" -> "CRC32"),
    "CRC32C checksums" -> Seq("spark.shuffle.checksum.algorithm" -> "CRC32C"),
    "no caches" -> Seq(
      "spark.shuffle.s3.cachePartitionLengths" -> "false",
      "spark.shuffle.s3.cacheChecksums" -> "false"
    ),
    "file listing" -> Seq("spark.shuffle.s3.useBlockManager" -> "false"),
    "no compression" -> Seq(
      "spark.shuffle.compress" -> "false",
      "spark.serializer" -> "org.apache.spark.serializer.JavaSerializer"
    )
  ).foreach { case (name, settings) =>
    test(s"settings: $name") {
      withSparkContext(settings: _*) { (sc, _) =>
        checkFoldByKey(sc)
        checkSortByKey(sc)
      }
    }
  }

  test("settings: checksums disabled") {
    withSparkContext(keepShuffle, "spark.shuffle.checksum.enabled" -> "false") { (sc, root) =>
      checkFoldByKey(sc)
      assert(shuffleFiles(root, ".data").nonEmpty)
      assert(shuffleFiles(root, ".checksum").isEmpty)
    }
  }

  test("a new SparkContext uses its own settings") {
    withSparkContext(keepShuffle) { (sc, root) =>
      checkFoldByKey(sc)
      assert(shuffleFiles(root, ".data").nonEmpty)
    }
    withSparkContext(keepShuffle, "spark.shuffle.s3.folderPrefixes" -> "1") { (sc, root) =>
      checkFoldByKey(sc)
      val files = shuffleFiles(root, ".data")
      assert(files.nonEmpty)
      if (!useSparkShuffleFetch) {
        assert(files.forall(_.toString.startsWith(new Path(root, "0").toString)))
      }
    }
  }

  test("shuffle files are removed with the shuffle") {
    assume(!useSparkShuffleFetch)
    withSparkContext() { (sc, root) =>
      val rdd = sc.parallelize(0 until 100, 4).map(v => (v, v)).groupByKey()
      rdd.count()
      assert(shuffleFiles(root).nonEmpty)
      sc.cleaner.get.doCleanupShuffle(handle(rdd).shuffleId, blocking = true)
      assert(shuffleFiles(root).isEmpty)
    }
  }

  test("shuffle files are kept when scaling in and removed without executors") {
    assume(!useSparkShuffleFetch)
    val settings = executorSettings ++ Seq(
      "spark.dynamicAllocation.enabled" -> "true",
      "spark.dynamicAllocation.maxExecutors" -> "3",
      "spark.dynamicAllocation.executorIdleTimeout" -> "2s",
      // Spark otherwise keeps the executors which wrote the shuffle.
      "spark.dynamicAllocation.shuffleTracking.enabled" -> "false"
    )
    withSparkContext(settings: _*) { (sc, root) =>
      def waitForScaleIn(): Unit = eventually(timeout(60.seconds), interval(200.millis)) {
        assert(sc.getExecutorIds().isEmpty)
      }
      val executors = sc.collectionAccumulator[String]
      val mapTasks = sc.longAccumulator
      val rdd = sc
        .parallelize(0 until 1000, 6)
        .mapPartitions { values =>
          mapTasks.add(1)
          executors.add(SparkEnv.get.executorId)
          Thread.sleep(2000) // Requires more than one executor.
          values.map(v => (v, v))
        }
        .partitionBy(new HashPartitioner(4))
      val result = rdd.mapPartitions { values =>
        executors.add(SparkEnv.get.executorId)
        values.map(_._1)
      }

      // Scale out to write the shuffle.
      Await.result(sc.submitMapStage(rdd.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]]), 120.seconds)
      val writers = executors.value.asScala.toSet
      assert(writers.size > 1)
      val files = shuffleFiles(root).toSet
      assert(files.nonEmpty)

      // Scale in: The executors which wrote the shuffle are gone, the files are not.
      waitForScaleIn()
      assert(shuffleFiles(root).toSet == files)

      // Scale out: New executors read the shuffle, no map task runs again.
      executors.reset()
      assert(result.collect().toSeq.sorted == (0 until 1000))
      assert(executors.value.asScala.toSet.intersect(writers).isEmpty)
      assert(mapTasks.value == 6)

      // The files are removed even though there are no executors.
      waitForScaleIn()
      sc.cleaner.get.doCleanupShuffle(handle(rdd).shuffleId, blocking = true)
      assert(shuffleFiles(root).isEmpty)
    }
  }

  test("finished map tasks do not run again if an executor is lost") {
    withSparkContext(executorSettings: _*) { (sc, root) =>
      eventually(timeout(60.seconds), interval(200.millis))(assert(sc.getExecutorIds().size == 3))
      val release = Files.createTempDirectory("spark-s3-shuffle-release").resolve("file").toFile
      val executors = sc.collectionAccumulator[String]
      val rdd = sc
        .parallelize(0 until 4, 4)
        .map { v =>
          // The last map task keeps the stage running until the executor is gone.
          while (v == 3 && !release.exists()) Thread.sleep(100)
          executors.add(SparkEnv.get.executorId)
          (v, v)
        }
        .partitionBy(new HashPartitioner(2))
      val stage = sc.submitMapStage(rdd.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]])
      try {
        eventually(timeout(60.seconds), interval(200.millis))(assert(executors.value.size == 3))
        val lost = executors.value.get(0)
        assert(sc.killExecutors(Seq(lost)))
        eventually(timeout(60.seconds), interval(200.millis))(assert(!sc.getExecutorIds().contains(lost)))
      } finally {
        release.createNewFile()
      }
      Await.result(stage, 60.seconds)
      assert(executors.value.size == 4)
      assert(rdd.map(_._1).collect().toSeq.sorted == (0 until 4))
      Utils.deleteRecursively(release.getParentFile)
    }
  }

  test("shuffle files are removed with the application") {
    assume(!useSparkShuffleFetch)
    withRoot { root =>
      withSparkContext(root, keepShuffle) { sc =>
        checkFoldByKey(sc)
        assert(shuffleFiles(root).nonEmpty)
      }
      assert(shuffleFiles(root).isEmpty)
    }
  }

  test("shuffle files are kept if cleanup is disabled") {
    withRoot { root =>
      withSparkContext(root, "spark.shuffle.s3.cleanup" -> "false")(checkFoldByKey)
      assert(shuffleFiles(root).nonEmpty)
    }
  }

  // Changes the shuffle data after it has been written.
  Seq[(String, Array[Byte] => Array[Byte])](
    "corrupt" -> (data => data.updated(data.length / 2, (data(data.length / 2) ^ 1).toByte)),
    "truncated" -> (data => data.take(data.length / 2)),
    "missing" -> (_ => null)
  ).foreach { case (name, change) =>
    test(s"$name shuffle data fails the job") {
      assume(!useSparkShuffleFetch)
      withSparkContext() { (sc, root) =>
        val rdd = sc.parallelize(0 until 10000, 4).map(v => (v, v)).groupByKey(1)
        // Only write the shuffle: S3A may cache the data in memory once it has been read.
        Await.result(sc.submitMapStage(rdd.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]]), 60.seconds)
        val files = shuffleFiles(root, ".data")
        assert(files.nonEmpty)
        files.foreach { file =>
          val fs = fileSystem(root)
          val in = fs.open(file)
          val data = change(
            try in.readAllBytes()
            finally in.close()
          )
          fs.delete(file, false)
          if (data != null) {
            val out = fs.create(file)
            out.write(data)
            out.close()
          }
        }
        failAfter(60.seconds) {
          assertThrows[SparkException](rdd.count())
        }
      }
    }
  }

  test("prefetching stops with the task") {
    assume(!useSparkShuffleFetch)
    withSparkContext("spark.shuffle.s3.maxBufferSizeTask" -> "1") { (sc, _) =>
      val rdd = sc.parallelize(0 until 1000, 4).map(v => (v, v)).groupByKey(1)
      assert(rdd.mapPartitions(_ => Iterator(1)).count() == 1)
      val partial = sc.parallelize(0 until 1000, 4).map(v => (v, v)).partitionBy(new HashPartitioner(1))
      assert(partial.mapPartitions(_.take(1)).count() == 1)
      eventually(timeout(10.seconds)) {
        val stacks = Thread.getAllStackTraces.values().toArray(Array.empty[Array[StackTraceElement]])
        assert(!stacks.exists(_.exists(_.getClassName.contains("S3BufferedPrefetchIterator"))))
      }
    }
  }

  test("only the requested ranges are read from S3") {
    assume(s3Bucket.isDefined && !useSparkShuffleFetch)
    withSparkContext() { (sc, root) =>
      def aborted: Long = fileSystem(root).getStorageStatistics.getLong("stream_aborted")
      val before = aborted
      checkSortByKey(sc)
      assert(aborted == before)
    }
  }

  test("streams return and validate all byte values") {
    withSparkContext("spark.shuffle.checksum.algorithm" -> "CRC32") { (_, _) =>
      val partitions =
        Seq((0 to 255).map(_.toByte).toArray, Array.empty[Byte], Array.fill[Byte](10)(0), Array[Byte](-1))
      val data = partitions.flatten.toArray
      val checksums = partitions.map { partition =>
        val checksum = new CRC32()
        checksum.update(partition)
        checksum.getValue
      }.toArray
      val lengths = partitions.map(_.length.toLong).toArray

      def write(mapId: Long, checksums: Array[Long]): Unit = {
        val out = helper.S3ShuffleDispatcher.get.createBlock(ShuffleDataBlockId(0, mapId, 0))
        out.write(data)
        out.close()
        S3ShuffleHelper.writePartitionLengths(0, mapId, lengths)
        S3ShuffleHelper.writeChecksum(0, mapId, checksums)
      }
      def blockStream(mapId: Long) =
        new S3ShuffleBlockStream(0, mapId, 0, partitions.length, S3ShuffleHelper.getPartitionLengths(0, mapId))
      def validated(mapId: Long, stream: InputStream) =
        new S3ChecksumValidationStream(ShuffleBlockBatchId(0, mapId, 0, partitions.length), stream, "CRC32")
      def readSingle(stream: InputStream) = Iterator.continually(stream.read()).takeWhile(_ != -1).map(_.toByte).toList
      def readBulk(stream: InputStream) = {
        val buffer = new Array[Byte](7)
        Iterator.continually(stream.read(buffer)).takeWhile(_ != -1).flatMap(n => buffer.take(n)).toList
      }

      write(0, checksums)
      assert(readSingle(blockStream(0)) == data.toSeq)
      assert(readBulk(blockStream(0)) == data.toSeq)
      assert(readSingle(validated(0, new ByteArrayInputStream(data))) == data.toSeq)
      assert(readBulk(validated(0, new ByteArrayInputStream(data))) == data.toSeq)

      // The partition with zeros has the wrong checksum.
      write(1, checksums.updated(2, 0L))
      assertThrows[SparkException](readSingle(validated(1, new ByteArrayInputStream(data))))
      assertThrows[SparkException](readBulk(validated(1, new ByteArrayInputStream(data))))
    }
  }

  /** Spark otherwise removes the shuffle files as soon as the RDD has been garbage collected. */
  private def keepShuffle: (String, String) = "spark.cleaner.referenceTracking" -> "false"

  private def checkFoldByKey(sc: SparkContext): Unit = {
    val numValues = 10000
    val rdd = sc.parallelize(0 until numValues, 3).map(v => (v / 2, v.toLong)).foldByKey(0, 5)(_ + _)
    assert(handle(rdd).getClass == classOf[BaseShuffleHandle[_, _, _]])
    assert(rdd.collect().toSeq.sorted == (0 until numValues / 2).map(key => (key, 4L * key + 1)))
  }

  private def checkSortByKey(sc: SparkContext): Unit = {
    val random = new Random(42)
    val data = Seq.fill(50000)((random.nextInt(), random.nextInt()))
    val rdd = sc.parallelize(data, 5).sortByKey(ascending = true, 4)
    val result = rdd.collect().toSeq
    assert(result.map(_._1) == data.map(_._1).sorted)
    assert(result.sorted == data.sorted)
  }

  /** Run the executors in their own JVMs, which is required to add and remove them. */
  private def executorSettings: Seq[(String, String)] = {
    val classPath = Iterator
      .iterate(getClass.getClassLoader)(_.getParent)
      .takeWhile(_ != null)
      .collect { case loader: URLClassLoader => loader.getURLs.map(url => new File(url.toURI).toString) }
      .flatten ++ Iterator(System.getProperty("java.class.path"))
    Seq(
      "spark.master" -> "local-cluster[3,1,1024]",
      "spark.executor.memory" -> "512m",
      "spark.executor.extraClassPath" -> classPath.mkString(File.pathSeparator),
      // There is no Spark installation: Use the class path of the tests.
      "spark.executorEnv.SPARK_TESTING" -> "1",
      "spark.executorEnv.SPARK_SCALA_VERSION" -> "2.13"
    )
  }

  private def handle(rdd: RDD[_]): ShuffleHandle =
    rdd.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleHandle

  private def fileSystem(root: Path): FileSystem = root.getFileSystem(hadoopConf)

  private def shuffleFiles(root: Path, suffix: String = ""): Seq[Path] = {
    val fs = fileSystem(root)
    if (!fs.exists(root)) {
      return Seq.empty
    }
    val files = fs.listFiles(root, true)
    Iterator
      .continually(files)
      .takeWhile(_.hasNext)
      .map(_.next().getPath)
      .filter(file => file.getName.startsWith("shuffle_") && file.getName.endsWith(suffix))
      .toList
  }

  private def withRoot(f: Path => Unit): Unit = {
    val name = s"spark-s3-shuffle-test-${UUID.randomUUID()}"
    val root = s3Bucket match {
      case Some(bucket) => new Path(s"s3a://$bucket/$name")
      case None         => new Path(Files.createTempDirectory(name).toUri)
    }
    try {
      f(root)
    } finally {
      fileSystem(root).delete(root, true)
    }
  }

  private def withSparkContext(settings: (String, String)*)(f: (SparkContext, Path) => Unit): Unit =
    withRoot(root => withSparkContext(root, settings: _*)(sc => f(sc, root)))

  private def withSparkContext(root: Path, settings: (String, String)*)(f: SparkContext => Unit): Unit = {
    val localDir = Files.createTempDirectory("spark-s3-shuffle-local").toFile
    val conf = new SparkConf()
      .setAppName("testApp")
      .setMaster("local[2]")
      .set("spark.ui.enabled", "false")
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.local.dir", localDir.toString)
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.S3ShuffleManager")
      .set("spark.shuffle.sort.io.plugin.class", "org.apache.spark.shuffle.S3ShuffleDataIO")
      .set("spark.shuffle.s3.useSparkShuffleFetch", useSparkShuffleFetch.toString)
      .set("spark.shuffle.s3.rootDir", s"$root/")
      .set("spark.storage.decommission.fallbackStorage.path", s"$root/")
      .setAll(s3Settings)
      .setAll(settings)
    val sc = new SparkContext(conf)
    try {
      f(sc)
    } finally {
      sc.stop()
      Utils.deleteRecursively(localDir)
    }
  }
}
