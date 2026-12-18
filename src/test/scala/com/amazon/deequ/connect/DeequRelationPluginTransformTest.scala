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

import com.amazon.deequ.SparkContextSpec
import com.amazon.deequ.connect.proto.{
  CheckLevel => ProtoCheckLevel,
  Check => ProtoCheck,
  DeequVerificationRelation
}
import com.google.protobuf.{Any => ProtobufAny, ByteString}
import org.apache.spark.connect.proto.{Range => ProtoRange, Relation}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.service.SessionHolder
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.JavaConverters._

/**
 * Drives DeequRelationPlugin.transform() the way the Spark Connect server does,
 * with a real planner over a local session. Unit tests run against unrelocated
 * classes, so transform() is called on the class directly; the relocated jar is
 * covered end to end by the pydeequ integration tests.
 */
class DeequRelationPluginTransformTest extends AnyWordSpec with Matchers with SparkContextSpec {

  /**
   * DeequVerificationRelation bytes built by pydeequ's public Check and
   * analyzer builders over a Range(0, 10) input. The pydeequ test
   * test_wire_golden.py asserts the same bytes, so a change on either side of
   * the wire format fails a test in both repos.
   */
  private val GoldenVerificationRequest =
    "Cgh6BggAEAoYARKBAQgBEgZnb2xkZW4aEXIPCg1SCwgBEQAAAAAAACRAGgZSBAoCaWQaJgoPbW9zdGx5" +
    "IGNvbXBsZXRlWhMKAmlkEg1SCwgEEc3MzMzMzOw/GhwKCnVuaXF1ZSBpZHMSB2lkID49IDCSAQQKAmlk" +
    "GhS6AREKAmlkEgtaCREAAAAAAAAiQBoKCgZpZCA+IDRSAA=="

  private val plugin = new DeequRelationPlugin()

  private def transform(session: SparkSession, any: ProtobufAny): Option[LogicalPlan] =
    plugin.transform(any, new SparkConnectPlanner(SessionHolder.forTesting(session)))

  private def toDf(session: SparkSession, plan: LogicalPlan): DataFrame = {
    val schema = session.sessionState.executePlan(plan).analyzed.schema
    new DataFrame(session, plan, ExpressionEncoder(schema))
  }

  private def rangeRelation(end: Long): ByteString =
    ByteString.copyFrom(
      Relation.newBuilder().setRange(ProtoRange.newBuilder().setStart(0).setEnd(end).setStep(1)).build().toByteArray)

  private def goldenRequest: DeequVerificationRelation =
    DeequVerificationRelation.parseFrom(Base64.getDecoder.decode(GoldenVerificationRequest))

  private def anyWith(typeName: String, value: Array[Byte]): ProtobufAny =
    ProtobufAny.newBuilder()
      .setTypeUrl(s"type.googleapis.com/$typeName")
      .setValue(ByteString.copyFrom(value))
      .build()

  "the golden verification request" should {

    "decode to the checks pydeequ built" in {
      val req = goldenRequest
      Relation.parseFrom(req.getInputRelation.toByteArray).getRange.getEnd shouldBe 10L

      req.getChecksCount shouldBe 1
      val check = req.getChecks(0)
      check.getLevel shouldBe ProtoCheckLevel.CHECK_LEVEL_ERROR
      check.getDescription shouldBe "golden"
      check.getConstraintsList.asScala.map(_.getBodyCase.name) shouldBe Seq(
        "HAS_SIZE", "IS_COMPLETE", "HAS_COMPLETENESS", "IS_PRIMARY_KEY", "HAS_MEAN")
      check.getConstraints(2).getHint shouldBe "mostly complete"
      check.getConstraints(3).getHint shouldBe "unique ids"
      check.getConstraints(3).getWhere shouldBe "id >= 0"
      check.getConstraints(4).getHasMean.getAssertion.getRange.getUpper shouldBe 9.0

      req.getRequiredAnalyzersCount shouldBe 1
      req.getRequiredAnalyzers(0).getWhere shouldBe "id > 4"
      req.getRequiredAnalyzers(0).hasSize shouldBe true
    }

    "run through transform() with every constraint passing" in withSparkSession { session =>
      val plan = transform(session, ProtobufAny.pack(goldenRequest))
      plan shouldBe defined
      val rows = toDf(session, plan.get).collect()
      rows.map(_.getAs[String]("constraint_status")).toSeq shouldBe Seq.fill(5)("Success")
      rows.head.getAs[Double]("metric_value") shouldBe 10.0
    }
  }

  "transform()" should {

    "decline extension types that aren't Deequ's" in withSparkSession { session =>
      transform(session, anyWith("google.protobuf.StringValue", Array.emptyByteArray)) shouldBe None
    }

    "reject a Deequ request type from another wire-format version" in withSparkSession { session =>
      for (typeName <- Seq(
        "com.amazon.deequ.connect.DeequVerificationRelation",
        "com.amazon.deequ.connect.v2.DeequVerificationRelation")) {
        val e = intercept[IllegalArgumentException](transform(session, anyWith(typeName, goldenRequest.toByteArray)))
        e.getMessage should include("Unsupported Deequ request type")
        e.getMessage should include(typeName)
      }
    }

    "reject a malformed payload" in withSparkSession { session =>
      for (bytes <- Seq(Array[Byte](10, 5, 1), Array[Byte](12))) {
        val e = intercept[IllegalArgumentException](
          transform(session, anyWith("com.amazon.deequ.connect.v1.DeequVerificationRelation", bytes)))
        e.getMessage should include("Malformed Deequ request")
      }
    }

    "require input_relation" in withSparkSession { session =>
      val req = goldenRequest.toBuilder.clearInputRelation().build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("input_relation is required")
    }

    "reject input_relation bytes that aren't a Relation" in withSparkSession { session =>
      val req = goldenRequest.toBuilder.setInputRelation(ByteString.copyFrom(Array[Byte](10, 5, 1))).build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("not a valid serialized spark.connect.Relation")
    }

    "reject fields this version doesn't know, wherever they are nested" in withSparkSession { session =>
      // Field 50 on Check is unknown to this schema, as if sent by a newer client.
      val checkWithUnknown = ProtoCheck.parseFrom(
        goldenRequest.getChecks(0).toByteArray ++ Array[Byte](0x90.toByte, 0x03, 0x01))
      val req = goldenRequest.toBuilder.setChecks(0, checkWithUnknown).build()
      val e = intercept[IllegalArgumentException](transform(session, ProtobufAny.pack(req)))
      e.getMessage should include("not supported by this Deequ version")
      e.getMessage should include("DeequVerificationRelation.checks[0]")
    }

    "evaluate against the input relation it was given" in withSparkSession { session =>
      val req = goldenRequest.toBuilder.setInputRelation(rangeRelation(7)).build()
      val rows = toDf(session, transform(session, ProtobufAny.pack(req)).get).collect()
      rows.head.getAs[String]("constraint_status") shouldBe "Failure"
      rows.head.getAs[Double]("metric_value") shouldBe 7.0
    }
  }
}
