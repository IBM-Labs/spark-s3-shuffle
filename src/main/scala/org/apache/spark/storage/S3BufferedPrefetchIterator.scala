//
// Copyright 2023- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache 2.0
//

package org.apache.spark.storage

import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.shuffle.helper.S3ShuffleDispatcher

import java.io.{IOException, InputStream}
import java.util
import scala.util.control.NonFatal

/** Fetches blocks concurrently and returns them in the order of completion.
  *
  * @param blocks
  *   Blocks to fetch.
  * @param open
  *   Opens a block, returns None if the block is empty. Called concurrently.
  * @param validate
  *   Wraps the fetched stream. Called concurrently.
  */
class S3BufferedPrefetchIterator(
    blocks: Iterator[BlockId],
    open: BlockId => Option[S3ShuffleBlockStream],
    validate: (BlockId, InputStream) => InputStream,
    maxBufferSize: Long,
    context: TaskContext
) extends Iterator[(BlockId, InputStream, Long)]
    with Logging {
  private val startTime = System.nanoTime()

  // All variables are protected by the lock of this object.
  private var memoryUsage: Long = 0
  private var timeWaiting: Long = 0
  private var timePrefetching: Long = 0
  private var numStreams: Long = 0
  private var bytesRead: Long = 0
  private var activeThreads: Int = 0
  private var stopped = false
  private var error: Throwable = null
  private val completed = new util.ArrayDeque[(BlockId, InputStream, Long)]()

  context.addTaskCompletionListener[Unit](_ => stop())
  synchronized {
    // Every thread starts the next one if there is more to do.
    startThread()
  }

  private def startThread(): Unit = {
    if (blocks.hasNext && !stopped && activeThreads < S3ShuffleDispatcher.get.maxConcurrencyTask) {
      activeThreads += 1
      val thread = new Thread(() => prefetchThread(), "s3-shuffle-prefetch")
      thread.setDaemon(true)
      thread.start()
    }
  }

  private def prefetchThread(): Unit = {
    try {
      var block = nextBlock()
      while (block.isDefined) {
        fetch(block.get)
        block = nextBlock()
      }
    } catch {
      // Forward errors to the task thread, which would otherwise wait forever.
      case t: Throwable => synchronized { if (error == null) error = t }
    } finally {
      synchronized {
        activeThreads -= 1
        notifyAll()
      }
    }
  }

  private def nextBlock(): Option[BlockId] = synchronized {
    if (stopped || error != null || !blocks.hasNext) {
      return None
    }
    val block = blocks.next()
    startThread()
    Some(block)
  }

  private def fetch(block: BlockId): Unit = {
    val start = System.nanoTime()
    open(block).foreach { source =>
      val size = math.min(maxBufferSize, source.maxBytes).toInt
      val opened = System.nanoTime()
      val reserved = synchronized {
        while (!stopped && memoryUsage + size > maxBufferSize) {
          wait()
        }
        if (!stopped) {
          memoryUsage += size
        }
        !stopped
      }
      if (reserved) {
        val waited = System.nanoTime() - opened
        val stream = validate(block, new S3BufferedInputStreamAdaptor(source, size, onCloseStream))
        synchronized {
          timePrefetching += System.nanoTime() - start - waited
          bytesRead += size
          completed.add((block, stream, source.maxBytes))
          notifyAll()
        }
      }
    }
  }

  private def onCloseStream(bufferSize: Int): Unit = synchronized {
    // Reduce the memory usage once the stream has been closed and the buffer was made available.
    memoryUsage -= bufferSize
    notifyAll()
  }

  private def stop(): Unit = synchronized {
    stopped = true
    completed.forEach { case (_, stream, _) =>
      try stream.close()
      catch { case NonFatal(e) => logDebug("Unable to close stream.", e) }
    }
    completed.clear()
    notifyAll()
  }

  private def printStatistics(): Unit = synchronized {
    val totalRuntime = System.nanoTime() - startTime
    val sId = context.stageId()
    val sAt = context.stageAttemptNumber()
    try {
      val tR = totalRuntime / 1000000
      val wPer = 100 * timeWaiting / totalRuntime
      val tW = timeWaiting / 1000000
      val tP = timePrefetching / 1000000
      val bR = bytesRead
      val r = numStreams
      // Average time per prefetch
      val atP = tP / r
      // Average time waiting
      val atW = tW / r
      // Average read bandwidth
      val bW = bR.toDouble / (tP.toDouble / 1000) / (1024 * 1024)
      // Block size
      val bs = bR / r
      logInfo(
        s"Statistics: Stage ${sId}.${sAt} TID ${context.taskAttemptId()} -- " +
          s"${bR} bytes, ${tW} ms waiting (${atW} avg), " +
          s"${tP} ms prefetching (avg: ${atP} ms - ${bs} block size - ${bW} MiB/s). " +
          s"Total: ${tR} ms - ${wPer}% waiting."
      )
    } catch {
      case e: Exception => logError(f"Unable to print statistics: ${e.getMessage}.")
    }
  }

  override def hasNext: Boolean = synchronized {
    val now = System.nanoTime()
    // Empty blocks are skipped: Wait until there is a block or until all threads are done.
    while (completed.isEmpty && error == null && activeThreads > 0) {
      wait()
    }
    timeWaiting += System.nanoTime() - now
    val result = !completed.isEmpty || error != null
    if (!result && numStreams > 0) {
      printStatistics()
    }
    result
  }

  override def next(): (BlockId, InputStream, Long) = synchronized {
    if (!hasNext) {
      throw new NoSuchElementException()
    }
    if (completed.isEmpty) {
      throw new IOException("Unable to prefetch shuffle blocks.", error)
    }
    numStreams += 1
    completed.poll()
  }
}
