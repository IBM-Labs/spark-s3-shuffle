//
// Copyright 2026- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache 2.0
//

package org.apache.spark.shuffle.sort

import org.apache.spark.shuffle.ShuffleManager

/** Base trait of the S3ShuffleManager for Spark 4.0, 4.1 and 4.2. */
private[spark] trait S3ShuffleManagerBase extends ShuffleManager
