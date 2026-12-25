//
// Copyright 2026- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache 2.0
//

package org.apache.spark.shuffle

import org.apache.hadoop.fs.Path
import org.apache.spark._
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.rdd.{RDD, ShuffledRDD}
import org.apache.spark.serializer.{JavaSerializer, KryoSerializer}

import java.nio.file.Files
import java.util.{SplittableRandom, UUID}
import scala.concurrent.Await
import scala.concurrent.duration.Duration

/** Writes and reads a shuffle with random data and verifies the records.
  *
  * Arguments: maps reduces megabytes rounds writer [key=value ...], where writer is one of unsafe, bypass or sort and
  * key=value are Spark settings. See the README for examples.
  */
object S3ShuffleBenchmark {
  private val valueSize = 100

  def main(args: Array[String]): Unit = {
    require(args.length >= 5, "Usage: maps reduces megabytes rounds writer(unsafe|bypass|sort) [key=value ...]")
    val Array(maps, reduces, megabytes, rounds) = args.take(4).map(_.toInt)
    val writer = args(4)
    require(Set("unsafe", "bypass", "sort").contains(writer), s"Unknown writer: $writer")

    val name = s"spark-s3-shuffle-benchmark-${UUID.randomUUID()}"
    lazy val defaultRoot = S3TestStorage.bucket match {
      case Some(bucket) => s"s3a://$bucket/$name/"
      case None         => Files.createTempDirectory(name).toUri.toString
    }
    val conf = new SparkConf()
      .setAppName("S3ShuffleBenchmark")
      .setIfMissing("spark.master", "local[*]")
      .setIfMissing("spark.ui.enabled", "false")
      .setIfMissing("spark.shuffle.manager", "org.apache.spark.shuffle.sort.S3ShuffleManager")
      .setIfMissing("spark.shuffle.sort.io.plugin.class", "org.apache.spark.shuffle.S3ShuffleDataIO")
      .setAll(S3TestStorage.settings)
      .set("spark.shuffle.sort.bypassMergeThreshold", if (writer == "bypass") reduces.toString else "0")
      .setAll(args.drop(5).map { arg =>
        val Array(key, value) = arg.split("=", 2)
        key -> value
      })
    val ownRoot = !conf.contains("spark.shuffle.s3.rootDir")
    if (ownRoot) {
      conf.set("spark.shuffle.s3.rootDir", defaultRoot)
    }

    try {
      val sc = new SparkContext(conf)
      sc.setLogLevel("WARN")
      run(sc, maps, reduces, megabytes = maps, writer) // Warm up.
      println(s"$maps maps, $reduces reduces, $megabytes MB, $writer writer")
      val results = (1 to rounds).map { round =>
        val (write, read) = run(sc, maps, reduces, megabytes, writer)
        println(f"Round $round: write $write%.2f s, read $read%.2f s")
        (write, read)
      }
      val (writes, reads) = results.unzip
      println(f"Median: write ${median(writes)}%.2f s, read ${median(reads)}%.2f s")
    } finally {
      SparkContext.getActive.foreach(_.stop())
      if (ownRoot) {
        val root = new Path(defaultRoot)
        root.getFileSystem(SparkHadoopUtil.newConfiguration(conf)).delete(root, true)
      }
    }
  }

  private def median(values: Seq[Double]): Double = values.sorted.apply(values.length / 2)

  /** @return the time to write and to read the shuffle in seconds. */
  private def run(sc: SparkContext, maps: Int, reduces: Int, megabytes: Int, writer: String): (Double, Double) = {
    val records = (megabytes.toLong * 1024 * 1024 / maps / (valueSize + 4)).toInt
    val size = valueSize
    val data = sc.parallelize(0 until maps, maps).mapPartitionsWithIndex { (index, _) =>
      val random = new SplittableRandom(index)
      Iterator.fill(records) {
        val value = new Array[Byte](size)
        random.nextBytes(value)
        (random.nextInt(), value)
      }
    }
    val shuffled = new ShuffledRDD[Int, Array[Byte], Array[Byte]](data, new HashPartitioner(reduces))
      // The unsafe writer requires a serializer with relocatable objects, which JavaSerializer is not.
      .setSerializer(if (writer == "unsafe") new KryoSerializer(sc.getConf) else new JavaSerializer(sc.getConf))
    val dependency = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]]
    val handle = dependency.shuffleHandle.getClass.getSimpleName
    require(
      handle == Map("unsafe" -> "SerializedShuffleHandle", "bypass" -> "BypassMergeSortShuffleHandle")
        .getOrElse(writer, "BaseShuffleHandle"),
      s"The $writer writer is not used: $handle"
    )

    val start = System.nanoTime()
    Await.result(sc.submitMapStage(dependency), Duration.Inf)
    val written = System.nanoTime()
    val result = fingerprint(shuffled)
    val end = System.nanoTime()

    val expected = fingerprint(data)
    require(result == expected, s"The records differ: Read $result, expected $expected (count, hash).")
    sc.cleaner.foreach(_.doCleanupShuffle(dependency.shuffleId, blocking = true))
    ((written - start) / 1e9, (end - written) / 1e9)
  }

  /** Number of records and the sum of their hashes, which does not depend on the order. */
  private def fingerprint(rdd: RDD[(Int, Array[Byte])]): (Long, Long) =
    rdd
      .mapPartitions { records =>
        var count = 0L
        var hash = 0L
        records.foreach { case (key, value) =>
          count += 1
          hash += key * 31L + java.util.Arrays.hashCode(value)
        }
        Iterator((count, hash))
      }
      .reduce((a, b) => (a._1 + b._1, a._2 + b._2))
}
