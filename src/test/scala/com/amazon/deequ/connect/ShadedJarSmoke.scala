/**
 * Copyright 2026 Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"). You may not
 * use this file except in compliance with the License. A copy of the License
 * is located at
 *
 *     http://aws.amazon.com/apache2.0/
 *
 * or in the "license" file accompanying this file. This file is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 */

package com.amazon.deequ.connect

import java.util.Base64

import org.apache.spark.connect.proto.Relation
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.service.SessionHolder
import org.sparkproject.connect.protobuf.{Any => ShadedAny, ByteString => ShadedByteString}

/**
 * Runs golden requests through the shaded jar the way a Spark Connect server
 * does: the plugin is registered with spark.connect.extensions.relation.classes
 * and reached through SparkConnectPlanner.transformRelation.
 *
 * The unit tests call the unrelocated classes directly, so they can't catch a
 * broken protobuf relocation or generated code that needs a newer protobuf than
 * Spark ships. CI runs this after `package`, with the shaded jar in place of
 * target/classes and without protobuf-java on the classpath (see
 * .github/workflows/maven.yml). It uses only Spark's classes and Spark's
 * relocated protobuf, never Deequ's generated message classes.
 */
object ShadedJarSmoke {

  private val PluginClass = "com.amazon.deequ.connect.DeequRelationPlugin"

  def main(args: Array[String]): Unit = {
    require(!classAvailable("com.google.protobuf.Message"), "protobuf-java must not be on the classpath")
    val pluginJar = Class.forName(PluginClass).getProtectionDomain.getCodeSource.getLocation.getPath
    require(pluginJar.endsWith(".jar"), s"$PluginClass must come from the shaded jar, not $pluginJar")
    println(s"Plugin loaded from $pluginJar")

    val spark = SparkSession.builder()
      .master("local[1]")
      .appName("deequ-shaded-jar-smoke")
      .config("spark.ui.enabled", "false")
      .config("spark.connect.extensions.relation.classes", PluginClass)
      .getOrCreate()
    try {
      val planner = new SparkConnectPlanner(SessionHolder.forTesting(spark))

      val checks = run(spark, planner, "DeequVerificationRelation", "verification")
      val failed = checks.filter(r =>
        r.getAs[String]("check") == "golden error check" && r.getAs[String]("constraint_status") != "Success")
      require(checks.length == 36 && failed.isEmpty,
        s"verification: ${checks.length} rows, failed: ${failed.mkString("; ")}")

      val profiles = run(spark, planner, "DeequColumnProfilerRelation", "column_profiler")
      require(profiles.map(_.getAs[String]("column")).toSet == Set("id", "name", "status", "amount"),
        s"column profiler: ${profiles.mkString("; ")}")
      require(profiles.exists(_.getAs[String]("kll_buckets") != null), "column profiler: no KLL buckets")

      println(s"Shaded jar OK: ${checks.length} verification rows, ${profiles.length} column profiles")
    } finally {
      spark.stop()
    }
  }

  private def run(spark: SparkSession, planner: SparkConnectPlanner, typeName: String, golden: String): Array[Row] = {
    val extension = ShadedAny.newBuilder()
      .setTypeUrl(s"type.googleapis.com/com.amazon.deequ.connect.v1.$typeName")
      .setValue(ShadedByteString.copyFrom(goldenBytes(golden)))
      .build()
    val plan = planner.transformRelation(Relation.newBuilder().setExtension(extension).build())
    val schema = spark.sessionState.executePlan(plan).analyzed.schema
    new DataFrame(spark, plan, ExpressionEncoder(schema)).collect()
  }

  private def goldenBytes(name: String): Array[Byte] = {
    val stream = getClass.getResourceAsStream(s"/connect/golden/$name.b64")
    require(stream != null, s"no golden request named $name")
    try {
      Base64.getDecoder.decode(scala.io.Source.fromInputStream(stream, "US-ASCII").mkString.trim)
    } finally {
      stream.close()
    }
  }

  private def classAvailable(name: String): Boolean =
    try {
      Class.forName(name)
      true
    } catch {
      case _: ClassNotFoundException => false
    }
}
