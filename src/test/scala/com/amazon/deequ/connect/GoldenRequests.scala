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

import com.amazon.deequ.connect.proto.{
  DeequAnalysisRelation,
  DeequColumnProfilerRelation,
  DeequConstraintSuggestionRelation,
  DeequVerificationRelation
}

/**
 * The golden requests in src/test/resources/connect/golden/. pydeequ's
 * tests/v2/test_wire_golden.py builds them with its public builders and
 * asserts the same bytes; see that file for how to regenerate them.
 */
object GoldenRequests {

  /** The raw request bytes for one of verification, analysis, column_profiler, constraint_suggestion. */
  def bytes(name: String): Array[Byte] = {
    val stream = getClass.getResourceAsStream(s"/connect/golden/$name.b64")
    require(stream != null, s"no golden request named $name")
    try {
      val text = scala.io.Source.fromInputStream(stream, "US-ASCII").mkString.trim
      Base64.getDecoder.decode(text)
    } finally {
      stream.close()
    }
  }

  def verification: DeequVerificationRelation = DeequVerificationRelation.parseFrom(bytes("verification"))

  def analysis: DeequAnalysisRelation = DeequAnalysisRelation.parseFrom(bytes("analysis"))

  def columnProfiler: DeequColumnProfilerRelation =
    DeequColumnProfilerRelation.parseFrom(bytes("column_profiler"))

  def constraintSuggestion: DeequConstraintSuggestionRelation =
    DeequConstraintSuggestionRelation.parseFrom(bytes("constraint_suggestion"))
}
