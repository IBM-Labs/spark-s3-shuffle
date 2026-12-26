//
// Copyright 2026- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache 2.0
//

package org.apache.spark.shuffle

/** S3 bucket used by the tests and the benchmark (see .env.example). */
object S3TestStorage {
  val bucket: Option[String] = sys.env.get("S3_BUCKET").filter(_.nonEmpty)

  val settings: Seq[(String, String)] = bucket.toSeq.flatMap { _ =>
    Seq(
      "spark.hadoop.fs.s3a.endpoint" -> sys.env("S3_ENDPOINT"),
      "spark.hadoop.fs.s3a.endpoint.region" -> sys.env("S3_REGION"),
      "spark.hadoop.fs.s3a.access.key" -> sys.env("S3_ACCESS_KEY"),
      "spark.hadoop.fs.s3a.secret.key" -> sys.env("S3_SECRET_KEY"),
      "spark.hadoop.fs.s3a.path.style.access" -> "true"
    )
  }
}
