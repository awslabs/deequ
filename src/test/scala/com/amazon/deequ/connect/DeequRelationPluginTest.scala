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

import java.util.Locale

import com.amazon.deequ.{SparkContextSpec, VerificationSuite}
import com.amazon.deequ.analyzers.{Completeness, Size}
import com.amazon.deequ.analyzers.runners.AnalysisRunner
import com.amazon.deequ.checks.{Check, CheckLevel}
import com.amazon.deequ.connect.proto.{
  CheckLevel => ProtoCheckLevel,
  Check => ProtoCheck,
  Constraint => ProtoConstraint,
  Predicate => ProtoPredicate,
  PrimaryKeySpec,
  SatisfiesSpec,
  SizeSpec
}
import com.amazon.deequ.analyzers.{DataTypeInstances, KLLParameters}
import com.amazon.deequ.profiles.ColumnProfilerRunner
import com.amazon.deequ.suggestions.{ConstraintSuggestionRunner, Rules}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.DoubleType
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/**
 * Tests for the result DataFrames the plugin hands back to Spark Connect
 * clients, and for constraint behavior that only shows once a check built
 * from the wire actually runs.
 */
class DeequRelationPluginTest extends AnyWordSpec with Matchers with SparkContextSpec {

  private val plugin = new DeequRelationPlugin()

  // ---- helpers --------------------------------------------------------------

  private def comparison(op: ProtoPredicate.CompareOp, value: Double): ProtoPredicate =
    ProtoPredicate.newBuilder()
      .setComparison(ProtoPredicate.Comparison.newBuilder().setOp(op).setValue(value))
      .build()

  private def range(lower: Double, upper: Double): ProtoPredicate =
    ProtoPredicate.newBuilder()
      .setRange(ProtoPredicate.Range.newBuilder().setLower(lower).setUpper(upper))
      .build()

  private def checkWith(constraint: ProtoConstraint): ProtoCheck =
    ProtoCheck.newBuilder()
      .setLevel(ProtoCheckLevel.CHECK_LEVEL_ERROR)
      .setDescription("c")
      .addConstraints(constraint)
      .build()

  private def runOnWire(session: SparkSession, df: DataFrame, check: ProtoCheck): DataFrame = {
    val result = VerificationSuite().onData(df).addCheck(CheckBuilder.build(check)).run()
    plugin.verificationResultToDataFrame(session, result)
  }

  private def hasSize(assertion: ProtoPredicate): ProtoConstraint =
    ProtoConstraint.newBuilder().setHasSize(SizeSpec.newBuilder().setAssertion(assertion)).build()

  // ---- Tests ---------------------------------------------------------------

  "verificationResultToDataFrame" should {

    "return metric_value as a nullable double" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1, 2, 3, 4).toDF("id")
      val result = VerificationSuite()
        .onData(df)
        .addCheck(Check(CheckLevel.Error, "c").isComplete("id"))
        .run()

      val out = plugin.verificationResultToDataFrame(session, result)

      out.schema("metric_value").dataType shouldBe DoubleType
      out.schema("metric_value").nullable shouldBe true
      out.collect().head.getAs[Double]("metric_value") shouldBe 1.0
    }
  }

  "hasSize built from the wire" should {

    "keep a fractional upper bound: 10 rows pass `size < 10.5`" in withSparkSession { session =>
      import session.implicits._
      val df = (1 to 10).toDF("id")
      val check = checkWith(hasSize(comparison(ProtoPredicate.CompareOp.COMPARE_OP_LT, 10.5)))

      runOnWire(session, df, check).collect().head.getAs[String]("constraint_status") shouldBe "Success"
    }

    "keep a fractional lower bound: 9 rows fail `9.5 <= size <= 20`" in withSparkSession { session =>
      import session.implicits._
      val df = (1 to 9).toDF("id")
      val check = checkWith(hasSize(range(9.5, 20.0)))

      runOnWire(session, df, check).collect().head.getAs[String]("constraint_status") shouldBe "Failure"
    }
  }

  "isPrimaryKey built from the wire" should {

    "carry the hint into the failure message" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1, 1, 2).toDF("id")
      val constraint = ProtoConstraint.newBuilder()
        .setHint("ids must be unique")
        .setIsPrimaryKey(PrimaryKeySpec.newBuilder().setColumn("id"))
        .build()

      val row = runOnWire(session, df, checkWith(constraint)).collect().head

      row.getAs[String]("constraint_status") shouldBe "Failure"
      row.getAs[String]("constraint_message") should include("ids must be unique")
    }
  }

  "analyzerContextToDataFrame" should {

    "return the metric with an empty error_message on success" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1, 2, 3, 4).toDF("id")
      val context = AnalysisRunner.onData(df).addAnalyzer(Size()).run()

      val rows = plugin.analyzerContextToDataFrame(session, context).collect()

      rows should have length 1
      rows.head.getAs[Double]("value") shouldBe 4.0
      rows.head.getAs[String]("error_message") shouldBe ""
    }

    "return NaN and the error text when a metric fails" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1, 2, 3, 4).toDF("id")
      val context = AnalysisRunner.onData(df).addAnalyzer(Completeness("missing_column")).run()

      val rows = plugin.analyzerContextToDataFrame(session, context).collect()

      rows should have length 1
      rows.head.getAs[Double]("value").isNaN shouldBe true
      rows.head.getAs[String]("error_message") should not be empty
    }
  }

  "columnProfilesToDataFrame" should {

    "return a row per column, with numeric stats only for numeric columns" in withSparkSession {
      session =>
        import session.implicits._
        val df = Seq(("a", 1.0), ("b", 3.0)).toDF("name", "score")
        val profiles = ColumnProfilerRunner().onData(df).run()

        val rows = plugin.columnProfilesToDataFrame(session, profiles)
          .collect()
          .map(r => r.getAs[String]("column") -> r)
          .toMap

        rows.keySet shouldBe Set("name", "score")
        rows("score").getAs[Double]("mean") shouldBe 2.0
        rows("name").isNullAt(rows("name").fieldIndex("mean")) shouldBe true
    }

    "serialize non-finite KLL bounds and percentiles" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1.0, 2.0, Double.PositiveInfinity).toDF("score")
      val profiles = ColumnProfilerRunner().onData(df)
        .withKLLProfiling()
        .setKLLParameters(Some(KLLParameters(2048, 0.64, 100)))
        .run()

      val row = plugin.columnProfilesToDataFrame(session, profiles).collect().head
      row.getAs[String]("kll_buckets") should include("Infinity")
      row.getAs[String]("approx_percentiles") should include("Infinity")
    }
  }

  "parseDataType" should {

    "accept Deequ's type names and the aliases, in any default locale" in {
      val default = Locale.getDefault
      try {
        Locale.setDefault(new Locale("tr", "TR"))
        Seq("String", "Integral", "Integer", "INT", "long", "Fractional", "double", "Float", "Boolean", "bool",
          "Unknown").map(plugin.parseDataType) shouldBe Seq(
          DataTypeInstances.String, DataTypeInstances.Integral, DataTypeInstances.Integral,
          DataTypeInstances.Integral, DataTypeInstances.Integral, DataTypeInstances.Fractional,
          DataTypeInstances.Fractional, DataTypeInstances.Fractional, DataTypeInstances.Boolean,
          DataTypeInstances.Boolean, DataTypeInstances.Unknown)
      } finally {
        Locale.setDefault(default)
      }
      intercept[IllegalArgumentException](plugin.parseDataType("Decimal")).getMessage should include("Integral")
    }
  }

  "a satisfies constraint with columns" should {

    "fail alone when its condition names a missing column" in withSparkSession { session =>
      import session.implicits._
      val df = Seq(1.0, 2.0).toDF("amount")
      val check = ProtoCheck.newBuilder()
        .setLevel(ProtoCheckLevel.CHECK_LEVEL_ERROR)
        .setDescription("c")
        .addConstraints(hasSize(comparison(ProtoPredicate.CompareOp.COMPARE_OP_EQ, 2)))
        .addConstraints(ProtoConstraint.newBuilder().setSatisfies(SatisfiesSpec.newBuilder()
          .setColumnCondition("amonut > 0")
          .setConstraintName("positive")
          .setAssertion(comparison(ProtoPredicate.CompareOp.COMPARE_OP_EQ, 1))
          .addColumns("amonut")))
        .build()

      val rows = runOnWire(session, df, check).collect()
      rows.map(_.getAs[String]("constraint_status")).toSeq shouldBe Seq("Success", "Failure")
      rows(1).getAs[String]("constraint_message") should include("amonut")
    }
  }

  "constraintSuggestionsToDataFrame" should {

    "return Deequ's code snippet unchanged" in withSparkSession { session =>
      import session.implicits._
      val df = (1 to 20).map(i => (i, s"name-$i")).toDF("id", "name")
      val result = ConstraintSuggestionRunner()
        .onData(df)
        .addConstraintRules(Rules.DEFAULT)
        .run()

      val rows = plugin.constraintSuggestionsToDataFrame(session, result).collect()

      rows should not be empty
      rows.foreach(_.getAs[String]("code_for_constraint") should startWith("."))
    }

    "attach an evaluation result to every suggestion when a test set is used" in withSparkSession {
      session =>
        import session.implicits._
        val df = (1 to 100).map(i => (i, s"name-$i")).toDF("id", "name")
        val result = ConstraintSuggestionRunner()
          .onData(df)
          .addConstraintRules(Rules.DEFAULT)
          .useTrainTestSplitWithTestsetRatio(0.5, Some(0L))
          .run()

        val rows = plugin.constraintSuggestionsToDataFrame(session, result).collect()

        rows should not be empty
        rows.foreach(r => r.getAs[String]("evaluation_status") should not be null)
    }
  }
}
