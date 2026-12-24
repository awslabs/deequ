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

import com.amazon.deequ.{VerificationResult, VerificationSuite}
import com.amazon.deequ.analyzers.DataTypeInstances
import com.amazon.deequ.connect.proto.{KLLParameters => ProtoKLLParameters}
import com.amazon.deequ.analyzers.runners.{AnalysisRunner, AnalyzerContext}
import com.amazon.deequ.checks.Check
import com.amazon.deequ.connect.proto._
import com.amazon.deequ.profiles._
import com.amazon.deequ.suggestions.{ConstraintSuggestionRunner, Rules}
import com.google.gson.GsonBuilder
import com.google.protobuf.{Any => ProtobufAny}
import org.apache.spark.SparkEnv
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.connect.planner.SparkConnectPlanner
import org.apache.spark.sql.connect.plugin.RelationPlugin
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.slf4j.LoggerFactory

import scala.collection.JavaConverters._

/**
 * Spark Connect RelationPlugin for Deequ.
 *
 * The `Any`'s type URL identifies the request and its wire-format version
 * (`com.amazon.deequ.connect.v1`). Extension types outside Deequ's namespace
 * are declined so other plugins can handle them; Deequ types this jar doesn't
 * know fail with an error saying which side to upgrade.
 *
 * Register this plugin with:
 * --conf spark.connect.extensions.relation.classes=com.amazon.deequ.connect.DeequRelationPlugin
 */
class DeequRelationPlugin extends RelationPlugin {

  private val logger = LoggerFactory.getLogger(classOf[DeequRelationPlugin])

  override def transform(
      relation: ProtobufAny,
      planner: SparkConnectPlanner): Option[LogicalPlan] = {

    logger.debug("Received relation with type_url={}", relation.getTypeUrl)

    if (relation.is(classOf[DeequVerificationRelation])) {
      logger.debug("Handling verification request")
      return Some(handleVerification(unpackRequest(relation, classOf[DeequVerificationRelation]), planner))
    }

    if (relation.is(classOf[DeequAnalysisRelation])) {
      logger.debug("Handling analysis request")
      return Some(handleAnalysis(unpackRequest(relation, classOf[DeequAnalysisRelation]), planner))
    }

    if (relation.is(classOf[DeequColumnProfilerRelation])) {
      logger.debug("Handling column profiler request")
      return Some(handleColumnProfiler(unpackRequest(relation, classOf[DeequColumnProfilerRelation]), planner))
    }

    if (relation.is(classOf[DeequConstraintSuggestionRelation])) {
      logger.debug("Handling constraint suggestion request")
      return Some(handleConstraintSuggestion(
        unpackRequest(relation, classOf[DeequConstraintSuggestionRelation]), planner))
    }

    // A Deequ message this server doesn't know, e.g. from a client on a different
    // wire-format version. Fail with a clear message instead of declining, which
    // would surface as Spark's generic "No handler found for extension".
    val typeName = relation.getTypeUrl.substring(relation.getTypeUrl.lastIndexOf('/') + 1)
    if (typeName.startsWith(DeequRelationPlugin.SupportedPackage + ".")) {
      throw new IllegalArgumentException(
        s"Unsupported Deequ request type $typeName: the Deequ jar on the Spark Connect " +
          "server is older than the client. Upgrade the server's Deequ jar.")
    }
    if (typeName.startsWith(DeequRelationPlugin.DeequTypePrefix)) {
      throw new IllegalArgumentException(
        s"Unsupported Deequ request type $typeName. This Deequ jar handles " +
          s"${DeequRelationPlugin.SupportedPackage}.*; use pydeequ and Deequ versions that " +
          "share a wire format.")
    }

    None
  }

  /**
   * Unpack a Deequ request and reject payloads this server can't fully honor:
   * bytes that don't parse, and fields it doesn't know. proto3 would otherwise
   * drop unknown fields silently, so a newer client's option would be ignored.
   */
  private[connect] def unpackRequest[T <: com.google.protobuf.Message](
      relation: ProtobufAny,
      clazz: Class[T]): T = {
    val msg = try {
      relation.unpack(clazz)
    } catch {
      case e: com.google.protobuf.InvalidProtocolBufferException =>
        throw new IllegalArgumentException(
          s"Malformed Deequ request (${clazz.getSimpleName}): ${e.getMessage}", e)
    }
    DeequRelationPlugin.requireNoUnknownFields(msg, clazz.getSimpleName)
    msg
  }

  /**
   * Handle a verification request - run checks and return results as DataFrame.
   */
  private def handleVerification(
      req: DeequVerificationRelation,
      planner: SparkConnectPlanner): LogicalPlan = {

    val spark = planner.sessionHolder.session

    // Get the input DataFrame from the serialized relation
    val inputDf = deserializeInputRelation(req.getInputRelation, planner)

    // Build Check objects from protobuf messages
    val checks = req.getChecksList.asScala.map(CheckBuilder.build).toList

    // Run verification
    val result = VerificationSuite().onData(inputDf).addChecks(checks).run()

    // Convert result to DataFrame, in request order
    verificationResultToDataFrame(spark, result, checks).queryExecution.logical
  }

  /**
   * Handle an analysis request - run analyzers and return metrics as DataFrame.
   */
  private def handleAnalysis(
      req: DeequAnalysisRelation,
      planner: SparkConnectPlanner): LogicalPlan = {

    val spark = planner.sessionHolder.session

    // Get the input DataFrame
    val inputDf = deserializeInputRelation(req.getInputRelation, planner)

    // Build analyzers from protobuf messages
    val analyzers = req.getAnalyzersList.asScala.map(AnalyzerBuilder.build).toSeq

    // Run analysis
    val analysisResult = AnalysisRunner.onData(inputDf).addAnalyzers(analyzers).run()

    // Convert result to DataFrame
    analyzerContextToDataFrame(spark, analysisResult, analyzers).queryExecution.logical
  }

  /**
   * Deserialize the input relation bytes to a DataFrame.
   */
  private def deserializeInputRelation(
      inputRelationBytes: com.google.protobuf.ByteString,
      planner: SparkConnectPlanner): DataFrame = {

    if (inputRelationBytes.isEmpty) {
      throw new IllegalArgumentException("input_relation is required: set it to the serialized input DataFrame plan")
    }
    val relation = try {
      // Parse with the same recursion limit Spark Connect uses for requests;
      // parseFrom(byte[]) would cap nesting at protobuf's default of 100.
      val in = org.sparkproject.connect.protobuf.CodedInputStream.newInstance(inputRelationBytes.toByteArray)
      in.setRecursionLimit(SparkEnv.get.conf.getInt(DeequRelationPlugin.RecursionLimitConf, 1024))
      val parsed = org.apache.spark.connect.proto.Relation.parseFrom(in)
      in.checkLastTagWas(0)
      parsed
    } catch {
      case e: Exception if DeequRelationPlugin.isProtobufParseError(e) =>
        throw new IllegalArgumentException(
          s"input_relation is not a valid serialized spark.connect.Relation: ${e.getMessage}", e)
    }

    // Use the planner to transform the relation to a logical plan
    val logicalPlan = planner.transformRelation(relation)

    // Create DataFrame from logical plan
    val spark = planner.sessionHolder.session
    val qe = spark.sessionState.executePlan(logicalPlan)
    qe.assertAnalyzed()
    new DataFrame(spark, qe.analyzed, ExpressionEncoder(qe.analyzed.schema))
  }

  /**
   * Convert VerificationResult to a DataFrame with check results.
   */
  private[connect] def verificationResultToDataFrame(
      spark: SparkSession,
      result: VerificationResult,
      checksInOrder: Seq[Check] = Seq.empty): DataFrame = {

    import spark.implicits._

    // result.checkResults is a Map, so emit rows in the order the checks were requested.
    val ordered = if (checksInOrder.isEmpty) {
      result.checkResults.toSeq
    } else {
      checksInOrder.flatMap(check => result.checkResults.get(check).map(check -> _))
    }

    val checkResults = ordered.flatMap { case (check, checkResult) =>
      checkResult.constraintResults.map { constraintResult =>
        (
          check.description,
          check.level.toString,
          checkResult.status.toString,
          constraintResult.constraint.toString,
          constraintResult.status.toString,
          constraintResult.message.getOrElse(""),
          constraintResult.metric
            .flatMap(_.value.toOption)
            .collect { case d: Double => d }
        )
      }
    }.toSeq

    checkResults.toDF(
      "check",
      "check_level",
      "check_status",
      "constraint",
      "constraint_status",
      "constraint_message",
      "metric_value"
    )
  }

  /**
   * Convert AnalyzerContext to a DataFrame with metrics.
   */
  private[connect] def analyzerContextToDataFrame(
      spark: SparkSession,
      context: AnalyzerContext,
      analyzersInOrder: Seq[AnalyzerBuilder.DeequAnalyzer] = Seq.empty): DataFrame = {

    import spark.implicits._

    // Flatten all metrics (converts HistogramMetric, KLLMetric, etc. to
    // DoubleMetrics) then extract the Double values. Failed metrics
    // (DoubleMetric.value: Try[Double]) carry their exception via the
    // `error_message` column - symmetric with the verification path's
    // `constraint_message`. value is NaN whenever an error is set.
    // context.metricMap is a Map, so emit rows in the order the analyzers were requested.
    val requested = analyzersInOrder.distinct
    val ordered = requested.flatMap(a => context.metricMap.get(a).map(a -> _)) ++
      context.metricMap.toSeq.filterNot { case (a, _) => requested.contains(a) }

    val metrics = ordered.flatMap { case (analyzer, metric) =>
      metric.flatten().map { doubleMetric =>
        val (value, errorMessage) = doubleMetric.value match {
          case scala.util.Success(v) => (v, "")
          case scala.util.Failure(t) => (Double.NaN, t.getMessage)
        }
        (
          analyzer.toString,
          doubleMetric.entity.toString,
          doubleMetric.instance,
          doubleMetric.name,
          value,
          errorMessage
        )
      }
    }

    metrics.toDF(
      "analyzer",
      "entity",
      "instance",
      "name",
      "value",
      "error_message"
    )
  }

  /**
   * Handle a column profiler request - profile columns and return results as DataFrame.
   */
  private def handleColumnProfiler(
      req: DeequColumnProfilerRelation,
      planner: SparkConnectPlanner): LogicalPlan = {

    val spark = planner.sessionHolder.session
    val inputDf = deserializeInputRelation(req.getInputRelation, planner)

    // Build profiler runner
    var profilerRunner = ColumnProfilerRunner().onData(inputDf)

    // Restrict to columns if specified
    val restrictToColumns = req.getRestrictToColumnsList.asScala.toSeq
    if (restrictToColumns.nonEmpty) {
      profilerRunner = profilerRunner.restrictToColumns(restrictToColumns)
    }

    // Set histogram threshold (only when the client set it)
    if (req.hasLowCardinalityHistogramThreshold) {
      profilerRunner = profilerRunner
        .withLowCardinalityHistogramThreshold(req.getLowCardinalityHistogramThreshold)
    }

    // Enable KLL profiling if requested; clients send concrete parameters.
    if (req.getEnableKllProfiling) {
      profilerRunner = profilerRunner.withKLLProfiling()
      if (!req.hasKllParameters) {
        throw new IllegalArgumentException(
          "enable_kll_profiling=true requires kll_parameters to be set")
      }
      profilerRunner = profilerRunner.setKLLParameters(Some(toKLLParameters(req.getKllParameters)))
    }

    // Set predefined types if provided
    val predefinedTypes = req.getPredefinedTypesMap.asScala.toMap
    if (predefinedTypes.nonEmpty) {
      val typeMap = predefinedTypes.map { case (col, typeName) =>
        col -> parseDataType(typeName)
      }
      profilerRunner = profilerRunner.setPredefinedTypes(typeMap)
    }

    // Run profiler
    val profiles = profilerRunner.run()

    // Convert to DataFrame
    columnProfilesToDataFrame(spark, profiles).queryExecution.logical
  }

  /**
   * Handle a constraint suggestion request - generate suggestions and return as DataFrame.
   */
  private def handleConstraintSuggestion(
      req: DeequConstraintSuggestionRelation,
      planner: SparkConnectPlanner): LogicalPlan = {

    val spark = planner.sessionHolder.session
    val inputDf = deserializeInputRelation(req.getInputRelation, planner)

    // Build suggestion runner
    var suggestionRunner = ConstraintSuggestionRunner().onData(inputDf)

    // Add constraint rules (ConstraintRuleSet maps 1:1 to the bundles in Rules)
    req.getConstraintRulesList.asScala.foreach { rule =>
      suggestionRunner = suggestionRunner.addConstraintRules(rulesFromProto(rule))
    }

    // Restrict to columns if specified
    val restrictToColumns = req.getRestrictToColumnsList.asScala.toSeq
    if (restrictToColumns.nonEmpty) {
      suggestionRunner = suggestionRunner.restrictToColumns(restrictToColumns)
    }

    // Set histogram threshold (only when the client set it)
    if (req.hasLowCardinalityHistogramThreshold) {
      suggestionRunner = suggestionRunner
        .withLowCardinalityHistogramThreshold(req.getLowCardinalityHistogramThreshold)
    }

    // Set predefined types if provided
    val predefinedTypes = req.getPredefinedTypesMap.asScala.toMap
    if (predefinedTypes.nonEmpty) {
      val typeMap = predefinedTypes.map { case (col, typeName) =>
        col -> parseDataType(typeName)
      }
      suggestionRunner = suggestionRunner.setPredefinedTypes(typeMap)
    }

    // Set train/test split - presence-checked so seed=0 is a legal user choice.
    if (req.hasTestsetSplitRandomSeed && !req.hasTestsetRatio) {
      throw new IllegalArgumentException(
        "testset_split_random_seed requires testset_ratio: the seed only applies to the train/test split")
    }
    if (req.hasTestsetRatio) {
      val seed = if (req.hasTestsetSplitRandomSeed) Some(req.getTestsetSplitRandomSeed) else None
      suggestionRunner = suggestionRunner.useTrainTestSplitWithTestsetRatio(req.getTestsetRatio, seed)
    }

    // Run suggestion analysis
    val result = suggestionRunner.run()

    // Convert to DataFrame
    constraintSuggestionsToDataFrame(spark, result).queryExecution.logical
  }

  /**
   * Map a `ConstraintRuleSet` enum value to the corresponding Deequ rule bundle.
   * Closed-set match - UNSPECIFIED is rejected because the schema's enum
   * always carries an explicit non-default variant under correct client use.
   */
  private def rulesFromProto(
      rule: ConstraintRuleSet)
    : Seq[com.amazon.deequ.suggestions.rules.ConstraintRule[ColumnProfile]] = rule match {
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_DEFAULT => Rules.DEFAULT
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_STRING => Rules.STRING
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_NUMERICAL => Rules.NUMERICAL
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_COMMON => Rules.COMMON
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_EXTENDED => Rules.EXTENDED
    case ConstraintRuleSet.CONSTRAINT_RULE_SET_UNSPECIFIED | _ =>
      throw new IllegalArgumentException(
        s"Unspecified or unknown ConstraintRuleSet: $rule")
  }

  /**
   * Map a wire `ProtoKLLParameters` to the Deequ `KLLParameters` case class.
   * All three fields are required by the schema (proto3 scalars, no
   * `optional`); the server validates that they are positive - proto3's
   * implicit default of 0 is not a meaningful KLL parameter, so a zero
   * here means the client failed to populate concrete values.
   */
  private def toKLLParameters(p: ProtoKLLParameters): com.amazon.deequ.analyzers.KLLParameters = {
    // `!(x > 0.0)` also rejects NaN, which `x <= 0.0` would let through.
    if (p.getSketchSize <= 0 || !(p.getShrinkingFactor > 0.0) || p.getNumberOfBuckets <= 0) {
      throw new IllegalArgumentException(
        s"KLLParameters must have positive sketch_size, shrinking_factor, and " +
          s"number_of_buckets (got ${p.getSketchSize}, ${p.getShrinkingFactor}, " +
          s"${p.getNumberOfBuckets}). Client must populate concrete values when " +
          "enable_kll_profiling is true.")
    }
    com.amazon.deequ.analyzers.KLLParameters(
      p.getSketchSize, p.getShrinkingFactor, p.getNumberOfBuckets)
  }

  /**
   * Parse a `predefined_types` value to a Deequ `DataTypeInstances`. Unknown
   * values are rejected with an actionable error rather than coerced to
   * `Unknown` - a typo like "strring" should surface as a client-side bug,
   * not a silent profile-with-Unknown-type.
   */
  private[connect] def parseDataType(typeName: String): DataTypeInstances.Value = {
    typeName.toLowerCase(Locale.ROOT) match {
      case "string" => DataTypeInstances.String
      case "integral" | "integer" | "int" | "long" => DataTypeInstances.Integral
      case "fractional" | "double" | "float" => DataTypeInstances.Fractional
      case "boolean" | "bool" => DataTypeInstances.Boolean
      case "unknown" => DataTypeInstances.Unknown
      case _ =>
        throw new IllegalArgumentException(
          s"Unknown predefined_types value: '$typeName'. Supported values: String, Integral, " +
            "Fractional, Boolean, Unknown, and the aliases Integer, Int, Long, Double, Float, Bool")
    }
  }

  /**
   * Convert ColumnProfiles to a DataFrame.
   */
  private[connect] def columnProfilesToDataFrame(
      spark: SparkSession,
      profiles: ColumnProfiles): DataFrame = {

    import spark.implicits._

    // KLL bucket bounds and percentiles can be NaN or +/-Infinity.
    val gson = new GsonBuilder().serializeSpecialFloatingPointValues().create()

    val rows = profiles.profiles.values.map { profile =>
      val typeCounts = if (profile.typeCounts.nonEmpty) {
        Some(gson.toJson(profile.typeCounts.asJava))
      } else {
        None
      }

      val histogram = profile.histogram.map { hist =>
        gson.toJson(hist.values.map { case (k, v) =>
          Map("value" -> k, "count" -> v.absolute, "ratio" -> v.ratio).asJava
        }.toSeq.asJava)
      }

      // Extract numeric-specific fields
      val (mean, min, max, sum, stdDev, kllBuckets, approxPercentiles) = profile match {
        case np: NumericColumnProfile =>
          val kll = np.kll.map { kllDist =>
            gson.toJson(kllDist.buckets.map { bucket =>
              Map("low" -> bucket.lowValue, "high" -> bucket.highValue, "count" -> bucket.count).asJava
            }.asJava)
          }
          val percentiles = np.approxPercentiles.map { p =>
            gson.toJson(p.asJava)
          }
          (np.mean, np.minimum, np.maximum, np.sum, np.stdDev, kll, percentiles)
        case _ =>
          (None, None, None, None, None, None, None)
      }

      (
        profile.column,
        profile.completeness,
        profile.approximateNumDistinctValues,
        profile.dataType.toString,
        profile.isDataTypeInferred,
        typeCounts.orNull,
        histogram.orNull,
        mean.map(java.lang.Double.valueOf).orNull,
        min.map(java.lang.Double.valueOf).orNull,
        max.map(java.lang.Double.valueOf).orNull,
        sum.map(java.lang.Double.valueOf).orNull,
        stdDev.map(java.lang.Double.valueOf).orNull,
        approxPercentiles.orNull,
        kllBuckets.orNull
      )
    }.toSeq

    rows.toDF(
      "column",
      "completeness",
      "approx_distinct_values",
      "data_type",
      "is_data_type_inferred",
      "type_counts",
      "histogram",
      "mean",
      "minimum",
      "maximum",
      "sum",
      "std_dev",
      "approx_percentiles",
      "kll_buckets"
    )
  }

  /**
   * Convert ConstraintSuggestionResult to a DataFrame.
   */
  private[connect] def constraintSuggestionsToDataFrame(
      spark: SparkSession,
      result: com.amazon.deequ.suggestions.ConstraintSuggestionResult): DataFrame = {

    import spark.implicits._

    // Flatten all suggestions. NOTE: `constraintSuggestions` is a Map keyed by
    // column name (built via groupBy in ConstraintSuggestionRunner), so its
    // iteration order is hash-based and DOES NOT match the original
    // construction order that built the verification check. Pairing by index
    // would silently associate the wrong evaluation results.
    val allSuggestions = result.constraintSuggestions.values.flatten.toSeq

    // Build a Constraint-keyed lookup of evaluation results so each suggestion
    // joins to the result for its own constraint, regardless of iteration
    // order. ConstraintSuggestionRunner adds suggestions' Constraint instances
    // by reference into the verification Check, so object identity is stable.
    val evaluationByConstraint: Map[com.amazon.deequ.constraints.Constraint,
        (String, Option[Double])] =
      result.verificationResult.flatMap { verificationResult =>
        verificationResult.checkResults.values.headOption.map { checkResult =>
          checkResult.constraintResults.map { cr =>
            val maybeDouble: Option[Double] = cr.metric
              .flatMap(_.value.toOption)
              .collect { case d: Double => d }
            cr.constraint -> (cr.status.toString, maybeDouble)
          }.toMap
        }
      }.getOrElse(Map.empty)

    val rows = allSuggestions.map { suggestion =>
      val (evaluationStatus, evaluationMetricValue): (String, java.lang.Double) =
        evaluationByConstraint.get(suggestion.constraint) match {
          case Some((status, valueOpt)) =>
            (status, valueOpt.map(java.lang.Double.valueOf).orNull)
          case None =>
            (null, null)
        }

      (
        suggestion.columnName,
        suggestion.constraint.toString,
        suggestion.currentValue,
        suggestion.description,
        suggestion.suggestingRule.toString,
        suggestion.codeForConstraint,
        evaluationStatus,
        evaluationMetricValue
      )
    }

    rows.toDF(
      "column_name",
      "constraint_name",
      "current_value",
      "description",
      "suggesting_rule",
      "code_for_constraint",
      "evaluation_status",
      "evaluation_metric_value"
    )
  }
}

object DeequRelationPlugin {

  private[connect] val SupportedPackage = "com.amazon.deequ.connect.v1"
  private[connect] val DeequTypePrefix = "com.amazon.deequ.connect."

  // Read by name: SparkConf.get(ConfigEntry) is private[spark].
  private[connect] val RecursionLimitConf = "spark.connect.grpc.marshallerRecursionLimit"

  /**
   * Spark's Relation classes use Spark's relocated protobuf, so match the
   * parse exception (and its subclasses) by name rather than by type.
   */
  private[connect] def isProtobufParseError(e: Throwable): Boolean =
    Iterator.iterate[Class[_]](e.getClass)(_.getSuperclass)
      .takeWhile(_ != null)
      .exists(_.getSimpleName == "InvalidProtocolBufferException")

  /**
   * Fail if `msg`, or any message nested in it, carries fields this server's
   * schema doesn't define. `path` names the location for the error message.
   */
  private[connect] def requireNoUnknownFields(msg: com.google.protobuf.Message, path: String): Unit = {
    if (!msg.getUnknownFields.asMap.isEmpty) {
      val fields = msg.getUnknownFields.asMap.keySet.asScala.mkString(", ")
      throw new IllegalArgumentException(
        s"Request field(s) $fields at $path are not supported by this Deequ version; upgrade " +
          "the Deequ jar on the Spark Connect server to match the client")
    }
    msg.getAllFields.asScala.foreach { case (field, value) =>
      if (field.getJavaType == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.ENUM) {
        // proto3 keeps an unknown enum number in the field (index -1), not in the unknown fields.
        val values = value match {
          case list: java.util.List[_] => list.asScala.toSeq
          case v => Seq(v)
        }
        values.collect { case v: com.google.protobuf.Descriptors.EnumValueDescriptor if v.getIndex < 0 => v }
          .headOption.foreach { v =>
            throw new IllegalArgumentException(
              s"Request value ${v.getNumber} for $path.${field.getName} is not supported by this Deequ " +
                "version; upgrade the Deequ jar on the Spark Connect server to match the client")
          }
      }
      if (field.getJavaType == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
        val name = s"$path.${field.getName}"
        value match {
          case list: java.util.List[_] =>
            list.asScala.zipWithIndex.foreach { case (m, i) =>
              requireNoUnknownFields(m.asInstanceOf[com.google.protobuf.Message], s"$name[$i]")
            }
          case m: com.google.protobuf.Message => requireNoUnknownFields(m, name)
        }
      }
    }
  }
}
