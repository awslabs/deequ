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

import com.amazon.deequ.SparkContextSpec
import com.amazon.deequ.connect.proto.{
  Analyzer => ProtoAnalyzer,
  CheckLevel => ProtoCheckLevel,
  Constraint => ProtoConstraint,
  ConstraintRuleSet,
  Predicate => ProtoPredicate
}
import com.google.protobuf.Message
import org.apache.spark.connect.proto.Relation
import org.apache.spark.sql.Row
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.JavaConverters._

/**
 * Decodes the golden requests that pydeequ's builders produce, checks that every
 * arm and enum value lands where pydeequ meant it, and runs each request
 * through transform(). A schema change on either side that moves a field or an
 * enum number fails here or in pydeequ's tests/v2/test_wire_golden.py.
 */
class DeequRelationPluginGoldenTest extends AnyWordSpec with Matchers with SparkContextSpec
  with TransformSupport {

  /** The protobuf enum values a schema defines, without the 0 default and UNRECOGNIZED. */
  private def definedValues[E <: java.lang.Enum[E]](values: Array[E]): Seq[String] =
    values.map(_.name).filterNot(n => n.endsWith("_UNSPECIFIED") || n == "UNRECOGNIZED" || n == "BODY_NOT_SET")
      .toSeq

  /** Every Predicate nested anywhere in a message. */
  private def predicates(msg: Message): Seq[ProtoPredicate] =
    msg.getAllFields.asScala.values.toSeq.flatMap {
      case p: ProtoPredicate => Seq(p)
      case m: Message => predicates(m)
      case list: java.util.List[_] => list.asScala.toSeq.collect { case m: Message => predicates(m) }.flatten
      case _ => Seq.empty
    }

  private def inputIsSql(bytes: com.google.protobuf.ByteString): Unit =
    Relation.parseFrom(bytes.toByteArray).getSql.getQuery should startWith("SELECT * FROM VALUES")

  "the golden verification request" should {

    "carry every constraint arm, check level and predicate pydeequ sent" in {
      val req = GoldenRequests.verification
      inputIsSql(req.getInputRelation)

      req.getChecksList.asScala.map(_.getLevel.name) shouldBe definedValues(ProtoCheckLevel.values)
      val error = req.getChecks(0)
      error.getDescription shouldBe "golden error check"
      // In field-number order, so this is every arm exactly once.
      error.getConstraintsList.asScala.map(_.getBodyCase.name) shouldBe
        definedValues(ProtoConstraint.BodyCase.values).sortBy(n => ProtoConstraint.BodyCase.valueOf(n).getNumber)

      val c = error.getConstraintsList.asScala.map(k => k.getBodyCase -> k).toMap
      c(ProtoConstraint.BodyCase.HAS_COMPLETENESS).getHint shouldBe "one null"
      c(ProtoConstraint.BodyCase.IS_PRIMARY_KEY).getWhere shouldBe "amount > 0"
      c(ProtoConstraint.BodyCase.IS_PRIMARY_KEY).getIsPrimaryKey.getAdditionalColumnsList.asScala shouldBe
        Seq("line_no")
      c(ProtoConstraint.BodyCase.SATISFIES).getSatisfies.getColumnsList.asScala shouldBe Seq("amount", "total")
      c(ProtoConstraint.BodyCase.IS_CONTAINED_IN).getIsContainedIn.getAllowedValuesList.asScala shouldBe
        Seq("active", "pending", "inactive")
      c(ProtoConstraint.BodyCase.HAS_APPROX_QUANTILE).getHasApproxQuantile.getQuantile shouldBe 0.5
      c(ProtoConstraint.BodyCase.HAS_MIN).getHasMin.getAssertion.getComparison.getValue shouldBe 10.0

      val sent = predicates(error)
      sent.filter(_.hasComparison).map(_.getComparison.getOp.name).distinct.sorted shouldBe
        definedValues(ProtoPredicate.CompareOp.values).sorted
      sent.exists(_.hasRange) shouldBe true
    }

    "pass every constraint that pydeequ's assertions describe" in withSparkSession { session =>
      val rows = run(session, GoldenRequests.verification)
      val (error, warning) = rows.partition(_.getAs[String]("check") == "golden error check")

      error.length shouldBe 35
      error.filterNot(_.getAs[String]("constraint_status") == "Success")
        .map(r => s"${r.getAs[String]("constraint")}: ${r.getAs[String]("constraint_message")}") shouldBe empty
      error.map(_.getAs[String]("check_level")).distinct shouldBe Seq("Error")
      error.map(_.getAs[String]("constraint")).filter(_.contains("Uniqueness(")) should
        contain("UniquenessConstraint(Uniqueness(List(id, line_no),None,None))")

      warning.map(r => (r.getAs[String]("check_level"), r.getAs[String]("check_status"),
        r.getAs[String]("constraint_status"))).toSeq shouldBe Seq(("Warning", "Warning", "Failure"))
    }
  }

  "the golden analysis request" should {

    "carry every analyzer arm" in {
      val req = GoldenRequests.analysis
      inputIsSql(req.getInputRelation)
      req.getAnalyzersList.asScala.map(_.getBodyCase.name) shouldBe
        definedValues(ProtoAnalyzer.BodyCase.values).sortBy(n => ProtoAnalyzer.BodyCase.valueOf(n).getNumber)
      req.getAnalyzers(0).getWhere shouldBe "amount > 15"
      req.getAnalyzersList.asScala.find(_.hasApproxQuantiles).get.getApproxQuantiles.getQuantilesList.asScala shouldBe
        Seq(0.25, 0.75)
      req.getAnalyzersList.asScala.find(_.hasHistogram).get.getHistogram.getMaxDetailBins shouldBe 10
    }

    "compute each metric on the golden data" in withSparkSession { session =>
      val rows = run(session, GoldenRequests.analysis)
      rows.filter(_.getAs[String]("error_message").nonEmpty)
        .map(r => s"${r.getAs[String]("analyzer")}: ${r.getAs[String]("error_message")}") shouldBe empty

      val value = rows.map(r => (r.getAs[String]("name"), r.getAs[String]("instance")) -> r.getAs[Double]("value"))
        .toMap
      value(("Size", "*")) shouldBe 3.0
      value(("Completeness", "note")) shouldBe 0.75
      value(("Mean", "amount")) shouldBe 25.0
      value(("Sum", "amount")) shouldBe 100.0
      value(("Minimum", "amount")) shouldBe 10.0
      value(("Maximum", "amount")) shouldBe 40.0
      value(("MinLength", "name")) shouldBe 3.0
      value(("MaxLength", "name")) shouldBe 5.0
      value(("ApproxCountDistinct", "id")) shouldBe 4.0
      value(("Uniqueness", "id,line_no")) shouldBe 1.0
      value(("Distinctness", "status")) shouldBe 0.75
      value(("UniqueValueRatio", "status")) shouldBe (2.0 / 3.0)
      value(("CountDistinct", "status")) shouldBe 3.0
      value(("Compliance", "amount below total")) shouldBe 1.0
      value(("PatternMatch", "email")) shouldBe 1.0
      value(("Correlation", "amount,total")) should be > 0.9
      value.keySet.map(_._1) should contain allOf ("StandardDeviation", "Entropy", "MutualInformation",
        "ApproxQuantile-0.5", "ApproxQuantiles-0.25", "ApproxQuantiles-0.75", "Histogram.abs.active",
        "Histogram.abs.String")
    }
  }

  "the golden column profiler request" should {

    "carry every profiler option" in {
      val req = GoldenRequests.columnProfiler
      inputIsSql(req.getInputRelation)
      req.getRestrictToColumnsList.asScala shouldBe Seq("id", "name", "status", "amount")
      req.getLowCardinalityHistogramThreshold shouldBe 5
      req.getEnableKllProfiling shouldBe true
      req.getKllParameters.getSketchSize shouldBe 1024
      req.getKllParameters.getShrinkingFactor shouldBe 0.5
      req.getKllParameters.getNumberOfBuckets shouldBe 10
      req.getPredefinedTypesMap.asScala shouldBe Map("id" -> "String")
    }

    "profile the golden data with those options" in withSparkSession { session =>
      val rows = run(session, GoldenRequests.columnProfiler).map(r => r.getAs[String]("column") -> r).toMap
      rows.keySet shouldBe Set("id", "name", "status", "amount")
      rows("id").getAs[String]("data_type") shouldBe "String"
      rows("id").getAs[Boolean]("is_data_type_inferred") shouldBe false
      rows("amount").getAs[String]("kll_buckets") should not be null
      rows("status").getAs[String]("histogram") should not be null
    }
  }

  "the golden constraint suggestion request" should {

    "carry every rule set and option" in {
      val req = GoldenRequests.constraintSuggestion
      inputIsSql(req.getInputRelation)
      req.getConstraintRulesList.asScala.map(_.name) shouldBe definedValues(ConstraintRuleSet.values)
      req.getRestrictToColumnsList.asScala shouldBe Seq("id", "status", "amount")
      req.getLowCardinalityHistogramThreshold shouldBe 5
      req.getPredefinedTypesMap.asScala shouldBe Map("id" -> "Integral")
      req.getTestsetRatio shouldBe 0.5
      req.hasTestsetSplitRandomSeed shouldBe true
      req.getTestsetSplitRandomSeed shouldBe 0L
    }

    "suggest and evaluate constraints on the golden data" in withSparkSession { session =>
      val rows: Array[Row] = run(session, GoldenRequests.constraintSuggestion)
      rows should not be empty
      rows.map(_.getAs[String]("column_name")).toSet should contain allOf ("id", "status")
      rows.foreach(r => r.getAs[String]("evaluation_status") should not be null)
    }
  }
}
