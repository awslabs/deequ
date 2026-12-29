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
  CheckLevel => ProtoCheckLevel,
  Check => ProtoCheck,
  Constraint => ProtoConstraint,
  DeequVerificationRelation,
  KLLParameters => ProtoKLLParameters,
  Predicate => ProtoPredicate,
  SizeSpec
}
import com.google.protobuf.{Any => ProtobufAny, ByteString}
import org.apache.spark.connect.proto.{Limit, Relation}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.JavaConverters._

class DeequRelationPluginTransformTest extends AnyWordSpec with Matchers with SparkContextSpec
  with TransformSupport {

  private def sizeIs(n: Double): ProtoConstraint =
    ProtoConstraint.newBuilder()
      .setHasSize(SizeSpec.newBuilder().setAssertion(
        ProtoPredicate.newBuilder().setComparison(
          ProtoPredicate.Comparison.newBuilder().setOp(ProtoPredicate.CompareOp.COMPARE_OP_EQ).setValue(n))))
      .build()

  /** A one-check request asserting the size of `input`. */
  private def sizeRequest(input: ByteString, size: Double): DeequVerificationRelation =
    DeequVerificationRelation.newBuilder()
      .setInputRelation(input)
      .addChecks(ProtoCheck.newBuilder()
        .setLevel(ProtoCheckLevel.CHECK_LEVEL_ERROR)
        .setDescription("size")
        .addConstraints(sizeIs(size)))
      .build()

  private val VerificationType = "com.amazon.deequ.connect.v1.DeequVerificationRelation"

  "transform()" should {

    "decline extension types that aren't Deequ's" in withSparkSession { session =>
      transform(session, anyWith("google.protobuf.StringValue", Array.emptyByteArray)) shouldBe None
    }

    "reject a Deequ request type from another wire-format version" in withSparkSession { session =>
      for (typeName <- Seq(
        "com.amazon.deequ.connect.DeequVerificationRelation",
        "com.amazon.deequ.connect.v2.DeequVerificationRelation")) {
        val e = intercept[IllegalArgumentException](
          transform(session, anyWith(typeName, GoldenRequests.bytes("verification"))))
        e.getMessage should include("Unsupported Deequ request type")
        e.getMessage should include(typeName)
        e.getMessage should include("share a wire format")
      }
    }

    "say the server is older for a v1 request type it doesn't know" in withSparkSession { session =>
      val typeName = "com.amazon.deequ.connect.v1.DeequAnomalyDetectionRelation"
      val e = intercept[IllegalArgumentException](transform(session, anyWith(typeName, Array.emptyByteArray)))
      e.getMessage should include(typeName)
      e.getMessage should include("older than the client")
    }

    "reject a malformed payload" in withSparkSession { session =>
      for (bytes <- Seq(Array[Byte](10, 5, 1), Array[Byte](12))) {
        val e = intercept[IllegalArgumentException](transform(session, anyWith(VerificationType, bytes)))
        e.getMessage should include("Malformed Deequ request")
      }
    }

    "require input_relation" in withSparkSession { session =>
      val req = GoldenRequests.verification.toBuilder.clearInputRelation().build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("input_relation is required")
    }

    "reject input_relation bytes that aren't a Relation" in withSparkSession { session =>
      for (bytes <- Seq(Array[Byte](10, 5, 1), rangeRelation(3).toByteArray ++ Array[Byte](12))) {
        val req = GoldenRequests.verification.toBuilder.setInputRelation(ByteString.copyFrom(bytes)).build()
        val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
        e.getMessage should include("not a valid serialized spark.connect.Relation")
      }
    }

    "accept input plans nested deeper than protobuf's default limit, as Spark Connect does" in withSparkSession {
      session =>
        // 60 nested Limits are 120 message levels; Relation.parseFrom(byte[]) stops at 100.
        val nested = (1 to 60).foldLeft(Relation.parseFrom(rangeRelation(10).toByteArray)) { (input, _) =>
          Relation.newBuilder().setLimit(Limit.newBuilder().setInput(input).setLimit(100)).build()
        }
        val rows = run(session, sizeRequest(ByteString.copyFrom(nested.toByteArray), 10))
        rows.map(_.getAs[String]("constraint_status")).toSeq shouldBe Seq("Success")
    }

    "reject fields this version doesn't know, wherever they are nested" in withSparkSession { session =>
      // Field 50 on Check is unknown to this schema, as if sent by a newer client.
      val golden = GoldenRequests.verification
      val checkWithUnknown =
        ProtoCheck.parseFrom(golden.getChecks(0).toByteArray ++ Array[Byte](0x90.toByte, 0x03, 0x01))
      val req = golden.toBuilder.setChecks(0, checkWithUnknown).build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("not supported by this Deequ version")
      e.getMessage should include("DeequVerificationRelation.checks[0]")
    }

    "reject enum values this version doesn't know, single or repeated" in withSparkSession { session =>
      val golden = GoldenRequests.verification
      val newLevel = golden.toBuilder.setChecks(0, golden.getChecks(0).toBuilder.setLevelValue(7)).build()
      val newOp = sizeRequest(rangeRelation(3), 3).toBuilder
      newOp.getChecksBuilder(0).getConstraintsBuilder(0).getHasSizeBuilder.getAssertionBuilder
        .getComparisonBuilder.setOpValue(9)
      val newRuleSet = GoldenRequests.constraintSuggestion.toBuilder.addConstraintRulesValue(42).build()

      for ((req, value, field) <- Seq(
        (newLevel, 7, "checks[0].level"),
        (newOp.build(), 9, "assertion.comparison.op"),
        (newRuleSet, 42, "constraint_rules"))) {
        val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
        e.getMessage should include(s"Request value $value")
        e.getMessage should include(field)
        e.getMessage should include("upgrade the Deequ jar")
      }
    }

    "evaluate against the input relation it was given" in withSparkSession { session =>
      val rows = run(session, sizeRequest(rangeRelation(7), 10))
      rows.head.getAs[String]("constraint_status") shouldBe "Failure"
      rows.head.getAs[Double]("metric_value") shouldBe 7.0
    }

    "return check rows in request order" in withSparkSession { session =>
      val checks = (1 to 8).map { i =>
        ProtoCheck.newBuilder().setLevel(ProtoCheckLevel.CHECK_LEVEL_ERROR).setDescription(s"check $i")
          .addConstraints(sizeIs(i.toDouble)).build()
      }
      val req = sizeRequest(rangeRelation(3), 3).toBuilder.clearChecks()
      checks.foreach(req.addChecks)
      run(session, req.build()).map(_.getAs[String]("check")).toSeq shouldBe checks.map(_.getDescription)
    }

    "return analysis rows in request order" in withSparkSession { session =>
      val req = GoldenRequests.analysis
      val requested = req.getAnalyzersList.asScala.map(AnalyzerBuilder.build(_).toString)
      run(session, req).map(_.getAs[String]("analyzer")).distinct.toSeq shouldBe requested
    }

    "require testset_ratio when testset_split_random_seed is set" in withSparkSession { session =>
      val req = GoldenRequests.constraintSuggestion.toBuilder.clearTestsetRatio().build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("testset_split_random_seed requires testset_ratio")
    }

    "reject a NaN KLL shrinking factor" in withSparkSession { session =>
      val golden = GoldenRequests.columnProfiler
      val req = golden.toBuilder
        .setKllParameters(ProtoKLLParameters.newBuilder(golden.getKllParameters).setShrinkingFactor(Double.NaN))
        .build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("KLLParameters must have positive")
    }
  }
}
