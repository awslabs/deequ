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

import com.amazon.deequ.checks.{Check, CheckLevel, CheckWithLastConstraintFilterable}
import com.amazon.deequ.connect.proto.{
  CheckLevel => ProtoCheckLevel,
  Check => ProtoCheck,
  Constraint => ProtoConstraint,
  Predicate => ProtoPredicate
}

import scala.collection.JavaConverters._
import scala.util.matching.Regex

/**
 * Builds Deequ Check objects from the protobuf `Check` message.
 *
 * Each constraint is encoded as a `oneof` arm on `Constraint`, with one arm
 * per builder method on `Check`. A body this server doesn't recognize is
 * rejected with an IllegalArgumentException; the schema lives in
 * `src/main/protobuf/verification.proto`.
 */
object CheckBuilder {

  def build(msg: ProtoCheck): Check = {
    val level = msg.getLevel match {
      case ProtoCheckLevel.CHECK_LEVEL_ERROR => CheckLevel.Error
      case ProtoCheckLevel.CHECK_LEVEL_WARNING => CheckLevel.Warning
      case ProtoCheckLevel.CHECK_LEVEL_UNSPECIFIED =>
        throw new IllegalArgumentException(
          "CheckLevel is unspecified; client must set it to CHECK_LEVEL_ERROR " +
            "or CHECK_LEVEL_WARNING")
      case other =>
        throw new IllegalArgumentException(s"Unknown CheckLevel: $other")
    }

    msg.getConstraintsList.asScala.foldLeft(Check(level, msg.getDescription)) {
      (acc, constraint) => addConstraint(acc, constraint)
    }
  }

  private def addConstraint(check: Check, c: ProtoConstraint): Check = {
    val hint = optString(c.getHint)
    val where = optString(c.getWhere)

    import ProtoConstraint.BodyCase._
    c.getBodyCase match {

      // ---- Completeness -----------------------------------------------------
      case IS_COMPLETE =>
        applyFilter(check.isComplete(c.getIsComplete.getColumn, hint), where)

      case HAS_COMPLETENESS =>
        val s = c.getHasCompleteness
        applyFilter(check.hasCompleteness(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case ARE_COMPLETE =>
        applyFilter(check.areComplete(columnsOf(c.getAreComplete.getColumnsList, "are_complete"), hint), where)

      case HAVE_COMPLETENESS =>
        val s = c.getHaveCompleteness
        applyFilter(
          check.haveCompleteness(
            columnsOf(s.getColumnsList, "have_completeness"), doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Size -------------------------------------------------------------
      case HAS_SIZE =>
        applyFilter(check.hasSize(longAssertion(c.getHasSize.getAssertion), hint), where)

      // ---- Uniqueness / distinctness ---------------------------------------
      case IS_UNIQUE =>
        applyFilter(check.isUnique(c.getIsUnique.getColumn, hint), where)

      case HAS_UNIQUENESS =>
        val s = c.getHasUniqueness
        applyFilter(
          check.hasUniqueness(columnsOf(s.getColumnsList, "has_uniqueness"), doubleAssertion(s.getAssertion), hint),
          where)

      case ARE_UNIQUE =>
        applyFilter(check.areUnique(columnsOf(c.getAreUnique.getColumnsList, "are_unique"), hint), where)

      case IS_PRIMARY_KEY =>
        val s = c.getIsPrimaryKey
        val additional = s.getAdditionalColumnsList.asScala.toList
        applyFilter(check.isPrimaryKey(s.getColumn, hint, additional: _*), where)

      case HAS_DISTINCTNESS =>
        val s = c.getHasDistinctness
        applyFilter(
          check.hasDistinctness(columnsOf(s.getColumnsList, "has_distinctness"), doubleAssertion(s.getAssertion), hint),
          where)

      case HAS_UNIQUE_VALUE_RATIO =>
        val s = c.getHasUniqueValueRatio
        applyFilter(
          check.hasUniqueValueRatio(
            columnsOf(s.getColumnsList, "has_unique_value_ratio"), doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Statistical ------------------------------------------------------
      case HAS_MIN =>
        val s = c.getHasMin
        applyFilter(check.hasMin(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case HAS_MAX =>
        val s = c.getHasMax
        applyFilter(check.hasMax(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case HAS_MEAN =>
        val s = c.getHasMean
        applyFilter(check.hasMean(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case HAS_SUM =>
        val s = c.getHasSum
        applyFilter(check.hasSum(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case HAS_STANDARD_DEVIATION =>
        val s = c.getHasStandardDeviation
        applyFilter(check.hasStandardDeviation(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      // ---- Length -----------------------------------------------------------
      case HAS_MIN_LENGTH =>
        val s = c.getHasMinLength
        applyFilter(check.hasMinLength(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case HAS_MAX_LENGTH =>
        val s = c.getHasMaxLength
        applyFilter(check.hasMaxLength(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      // ---- Quantile ---------------------------------------------------------
      case HAS_APPROX_QUANTILE =>
        val s = c.getHasApproxQuantile
        if (!s.hasQuantile) {
          throw new IllegalArgumentException(
            "QuantileAssertionSpec.quantile is required")
        }
        applyFilter(
          check.hasApproxQuantile(s.getColumn, s.getQuantile, doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Information theory ----------------------------------------------
      case HAS_ENTROPY =>
        val s = c.getHasEntropy
        applyFilter(check.hasEntropy(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      // ---- Correlation ------------------------------------------------------
      case HAS_CORRELATION =>
        val s = c.getHasCorrelation
        applyFilter(
          check.hasCorrelation(s.getColumnA, s.getColumnB, doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Pattern matching -------------------------------------------------
      case HAS_PATTERN =>
        val s = c.getHasPattern
        applyFilter(
          check.hasPattern(s.getColumn, new Regex(s.getRegex), doubleAssertion(s.getAssertion), hint = hint),
          where)

      case CONTAINS_CREDIT_CARD_NUMBER =>
        val s = c.getContainsCreditCardNumber
        applyFilter(
          check.containsCreditCardNumber(s.getColumn, doubleAssertion(s.getAssertion), hint),
          where)

      case CONTAINS_EMAIL =>
        val s = c.getContainsEmail
        applyFilter(check.containsEmail(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case CONTAINS_URL =>
        val s = c.getContainsUrl
        applyFilter(check.containsURL(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case CONTAINS_SOCIAL_SECURITY_NUMBER =>
        val s = c.getContainsSocialSecurityNumber
        applyFilter(
          check.containsSocialSecurityNumber(s.getColumn, doubleAssertion(s.getAssertion), hint),
          where)

      // ---- SQL condition ----------------------------------------------------
      case SATISFIES =>
        val s = c.getSatisfies
        val name = if (s.getConstraintName.isEmpty) "satisfies" else s.getConstraintName
        applyFilter(
          check.satisfies(
            s.getColumnCondition, name, doubleAssertion(s.getAssertion), hint,
            columns = s.getColumnsList.asScala.toList),
          where)

      // ---- Membership -------------------------------------------------------
      case IS_CONTAINED_IN =>
        val s = c.getIsContainedIn
        val allowed = s.getAllowedValuesList.asScala.toArray
        applyFilter(
          check.isContainedIn(s.getColumn, allowed, doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Sign -------------------------------------------------------------
      case IS_NON_NEGATIVE =>
        val s = c.getIsNonNegative
        applyFilter(check.isNonNegative(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      case IS_POSITIVE =>
        val s = c.getIsPositive
        applyFilter(check.isPositive(s.getColumn, doubleAssertion(s.getAssertion), hint), where)

      // ---- Inter-column comparison -----------------------------------------
      case IS_LESS_THAN =>
        val s = c.getIsLessThan
        applyFilter(
          check.isLessThan(s.getColumnA, s.getColumnB, doubleAssertion(s.getAssertion), hint),
          where)

      case IS_LESS_THAN_OR_EQUAL_TO =>
        val s = c.getIsLessThanOrEqualTo
        applyFilter(
          check.isLessThanOrEqualTo(s.getColumnA, s.getColumnB, doubleAssertion(s.getAssertion), hint),
          where)

      case IS_GREATER_THAN =>
        val s = c.getIsGreaterThan
        applyFilter(
          check.isGreaterThan(s.getColumnA, s.getColumnB, doubleAssertion(s.getAssertion), hint),
          where)

      case IS_GREATER_THAN_OR_EQUAL_TO =>
        val s = c.getIsGreaterThanOrEqualTo
        applyFilter(
          check.isGreaterThanOrEqualTo(s.getColumnA, s.getColumnB, doubleAssertion(s.getAssertion), hint),
          where)

      // ---- Cardinality estimation ------------------------------------------
      case HAS_APPROX_COUNT_DISTINCT =>
        val s = c.getHasApproxCountDistinct
        applyFilter(
          check.hasApproxCountDistinct(s.getColumn, doubleAssertion(s.getAssertion), hint),
          where)

      case BODY_NOT_SET =>
        if (!c.getUnknownFields.asMap.isEmpty) {
          throw new IllegalArgumentException(
            "Constraint type is not supported by this Deequ version; upgrade the Deequ " +
              "jar on the Spark Connect server to match the client")
        }
        throw new IllegalArgumentException(
          "Constraint has no body set; client must populate one of the oneof arms")

      case other =>
        throw new IllegalArgumentException(s"Unsupported constraint type: $other")
    }
  }


  /**
   * Column lists from the wire. Deequ fails obscurely on an empty list for
   * some constraints and treats it as "every column" for grouping analyzers,
   * so reject it with an error naming the arm.
   */
  private def columnsOf(columns: java.util.List[String], arm: String): Seq[String] = {
    if (columns.isEmpty) {
      throw new IllegalArgumentException(s"$arm needs at least one column")
    }
    columns.asScala.toList
  }

  private def optString(s: String): Option[String] =
    if (s == null || s.isEmpty) None else Some(s)

  private def applyFilter(
      checkWithConstraint: CheckWithLastConstraintFilterable,
      where: Option[String]): Check = where match {
    case Some(filter) => checkWithConstraint.where(filter)
    case None => checkWithConstraint
  }

  /**
   * `x => Boolean` predicate for Double metrics, dispatched on the Predicate's
   * `body` oneof (Comparison or Range).
   */
  private def doubleAssertion(pred: ProtoPredicate): Double => Boolean = {
    pred.getBodyCase match {
      case ProtoPredicate.BodyCase.COMPARISON =>
        val cmp = pred.getComparison
        compareDouble(cmp.getOp, cmp.getValue)
      case ProtoPredicate.BodyCase.RANGE =>
        val r = pred.getRange
        (x: Double) => x >= r.getLower && x <= r.getUpper
      case _ =>
        throw new IllegalArgumentException("Predicate is missing or has no body set")
    }
  }

  /**
   * Long-valued metrics (hasSize) compare against the same double thresholds,
   * so a bound like `< 10.5` keeps its meaning.
   */
  private def longAssertion(pred: ProtoPredicate): Long => Boolean = {
    val asDouble = doubleAssertion(pred)
    (x: Long) => asDouble(x.toDouble)
  }

  private def compareDouble(
      op: ProtoPredicate.CompareOp, value: Double): Double => Boolean = op match {
    case ProtoPredicate.CompareOp.COMPARE_OP_EQ => (x: Double) => x == value
    case ProtoPredicate.CompareOp.COMPARE_OP_NE => (x: Double) => x != value
    case ProtoPredicate.CompareOp.COMPARE_OP_GT => (x: Double) => x > value
    case ProtoPredicate.CompareOp.COMPARE_OP_GE => (x: Double) => x >= value
    case ProtoPredicate.CompareOp.COMPARE_OP_LT => (x: Double) => x < value
    case ProtoPredicate.CompareOp.COMPARE_OP_LE => (x: Double) => x <= value
    case other =>
      throw new IllegalArgumentException(s"Unsupported comparison operator: $other")
  }
}
