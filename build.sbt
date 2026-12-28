//
// Copyright 2022- IBM Inc. All rights reserved
// SPDX-License-Identifier: Apache2.0
//

scalaVersion := sys.env.getOrElse("SCALA_VERSION", "2.13.18")
organization := "com.ibm"
name := "spark-s3-shuffle"
val sparkVersion = sys.env.getOrElse("SPARK_VERSION", "4.3.0")

enablePlugins(GitVersioning, BuildInfoPlugin)

// Git
git.useGitDescribe := true
git.uncommittedSignifier := Some("DIRTY")

// Build info
buildInfoObject := "SparkS3ShuffleBuild"
buildInfoPackage := "com.ibm"
buildInfoKeys ++= Seq[BuildInfoKey](
  BuildInfoKey.action("buildTime") {
    System.currentTimeMillis
  },
  BuildInfoKey.action("sparkVersion") {
    sparkVersion
  }
)

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-hadoop-cloud" % sparkVersion % "compile",
  "org.scalatest" %% "scalatest" % "3.2.19" % Test
)

scalacOptions ++= Seq("-deprecation", "-unchecked", "-release:17")

// Spark 4.3 moved shuffleBlockResolver from ShuffleManager to BlockingShuffleManager.
Compile / unmanagedSourceDirectories += {
  val isSpark43 = VersionNumber(sparkVersion).matchesSemVer(SemanticSelector(">=4.3"))
  (Compile / sourceDirectory).value / (if (isSpark43) "spark-4.3" else "spark-4.0")
}

// Run the benchmark in its own JVM.
Test / run / fork := true
Test / run / javaOptions := sys.env.get("JAVA_OPTS").toSeq.flatMap(_.split("\\s+")).filter(_.nonEmpty)

artifactName := { (sv: ScalaVersion, module: ModuleID, artifact: Artifact) =>
  // Without the classifier the test and source jars overwrite the plugin.
  val classifier = artifact.classifier.map("-" + _).getOrElse("")
  artifact.name + "_" + sv.binary + "-" + sparkVersion + "_" + module.revision + classifier + "." + artifact.extension
}

assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x                             => MergeStrategy.first
}
assembly / assemblyJarName := s"${name.value}_${scalaBinaryVersion.value}-${sparkVersion}_${version}-with-dependencies.jar"
assembly / assemblyOption ~= {
  _.withIncludeScala(false)
}

lazy val lib = (project in file("."))
