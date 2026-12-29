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

import com.google.protobuf.{Any => ProtobufAny, ByteString, Message}
import org.apache.spark.connect.proto.{Range => ProtoRange, Relation}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.service.SessionHolder

/**
 * Drives DeequRelationPlugin.transform() the way the Spark Connect server does,
 * with a real planner over a local session. Unit tests run against unrelocated
 * classes, so transform() is called on the class directly; ShadedJarSmoke
 * covers the shaded jar through Spark's plugin interface.
 */
trait TransformSupport {

  protected val plugin = new DeequRelationPlugin()

  protected def transform(session: SparkSession, any: ProtobufAny): Option[LogicalPlan] =
    plugin.transform(any, new SparkConnectPlanner(SessionHolder.forTesting(session)))

  protected def run(session: SparkSession, request: Message): Array[Row] = {
    val plan = transform(session, ProtobufAny.pack(request))
    assert(plan.isDefined, s"the plugin declined ${request.getDescriptorForType.getFullName}")
    toDf(session, plan.get).collect()
  }

  protected def toDf(session: SparkSession, plan: LogicalPlan): DataFrame = {
    val schema = session.sessionState.executePlan(plan).analyzed.schema
    new DataFrame(session, plan, ExpressionEncoder(schema))
  }

  protected def rangeRelation(end: Long): ByteString =
    ByteString.copyFrom(
      Relation.newBuilder().setRange(ProtoRange.newBuilder().setStart(0).setEnd(end).setStep(1)).build().toByteArray)

  protected def anyWith(typeName: String, value: Array[Byte]): ProtobufAny =
    ProtobufAny.newBuilder()
      .setTypeUrl(s"type.googleapis.com/$typeName")
      .setValue(ByteString.copyFrom(value))
      .build()
}
