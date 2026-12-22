/**
 * Copyright 2026 Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"). You may not
 * use this file except in compliance with the License. A copy of the License
 * is located at
 *
 * http://aws.amazon.com/apache2.0/
 *
 * or in the "license" file accompanying this file. This file is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 *
 */

package com.amazon.deequ.dqdl

import com.amazon.deequ.SparkContextSpec
import com.amazon.deequ.utils.FixtureSupport
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class EvaluateDataQualitySpec extends AnyWordSpec with Matchers with SparkContextSpec with FixtureSupport {

  "DQDL ruleset" should {

    "run successfully on a given spark DataFrame" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[RowCount < 10]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      results.schema.fields.map(_.name) should contain allOf(
        "Rule",
        "Outcome",
        "FailureReason",
        "EvaluatedMetrics",
        "EvaluatedRule"
      )
      results.collect().length should be(1)

    }

    "support RowCount rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[RowCount < 10]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.RowCount" -> 4.0)
    }

    "support ColumnCount rule" in withSparkSession { sparkSession =>
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnCount = 3]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 3.0)
    }

    "support ColumnCount rule when failed" in withSparkSession { sparkSession =>
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnCount = 10]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 3.0)
    }

    "support ColumnCount rule with all operators" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("JFK14", 15, "New York", "NY"),
        ("SEA53", 20, "Seattle", "WA")
      ).toDF("Building Code", "Floors", "City", "State")

      val rulesToResultMap: Map[String, Boolean] = Map(
        // Equals
        "ColumnCount = 4" -> true,
        "ColumnCount = 3" -> false,
        "ColumnCount = 5" -> false,
        "ColumnCount = 4.0" -> true,
        "ColumnCount = 4.9" -> false,
        // Not equals
        "ColumnCount != 4" -> false,
        "ColumnCount != 3" -> true,
        "ColumnCount != 5" -> true,
        // Greater than
        "ColumnCount > 3" -> true,
        "ColumnCount > 4" -> false,
        "ColumnCount > 5" -> false,
        "ColumnCount > 3.9" -> true,
        "ColumnCount > 3.01" -> true,
        "ColumnCount > 10" -> false,
        "ColumnCount > 10.0" -> false,
        // Greater than or equal
        "ColumnCount >= 4" -> true,
        "ColumnCount >= 3" -> true,
        "ColumnCount >= 5" -> false,
        "ColumnCount >= 5.554" -> false,
        // Less than
        "ColumnCount < 5" -> true,
        "ColumnCount < 4" -> false,
        "ColumnCount < 3" -> false,
        "ColumnCount < 4.1" -> true,
        // Less than or equal
        "ColumnCount <= 4" -> true,
        "ColumnCount <= 5" -> true,
        "ColumnCount <= 3" -> false,
        "ColumnCount <= 5.2" -> true,
        // Between
        "ColumnCount between 2 and 5" -> true,
        "ColumnCount between 4 and 5" -> false,
        "ColumnCount between 3 and 4" -> false,
        "ColumnCount between 5 and 6" -> false,
        "ColumnCount between 1 and 3" -> false,
        "ColumnCount between 3.9 and 6" -> true,
        "ColumnCount between 2 and 5.4454" -> true,
        "ColumnCount between 3.5 and 4.5" -> true,
        // Not between
        "ColumnCount not between 5 and 6" -> true,
        "ColumnCount not between 4 and 5" -> true,
        "ColumnCount not between 3 and 5" -> false,
        "ColumnCount not between 1 and 10" -> false,
        // Not in
        "ColumnCount not in [1,4]" -> false,
        "ColumnCount not in [10,40]" -> true,
        "ColumnCount not in [1,2,3]" -> true,
        "ColumnCount not in [4]" -> false,
        "ColumnCount not in [1,2,3,5,6]" -> true
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
        row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 4.0)
      }
    }

    "support ColumnCount with empty DataFrame" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq.empty[(String, Int, Double)].toDF("a", "b", "c")
      val ruleset = "Rules=[ColumnCount = 3]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 3.0)
    }

    "support ColumnCount with empty dataset with no columns" in withSparkSession { sparkSession =>
      val schema = org.apache.spark.sql.types.StructType(Seq.empty)
      val df = sparkSession.createDataFrame(
        sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount = 0" -> true,
        "ColumnCount > 0" -> false,
        "ColumnCount >= 0" -> true,
        "ColumnCount < 1" -> true,
        "ColumnCount != 0" -> false
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
        row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 0.0)
      }
    }

    "support ColumnCount with single column" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq("a", "b", "c").toDF("only_col")

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount = 1" -> true,
        "ColumnCount = 0" -> false,
        "ColumnCount > 0" -> true,
        "ColumnCount >= 1" -> true,
        "ColumnCount < 1" -> false,
        "ColumnCount <= 1" -> true,
        "ColumnCount between 0 and 2" -> true,
        "ColumnCount between 2 and 5" -> false
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
      }
    }

    "support ColumnCount with many columns" in withSparkSession { sparkSession =>
      val columns = (1 to 50).map(i => s"col$i")
      val schema = org.apache.spark.sql.types.StructType(
        columns.map(c => org.apache.spark.sql.types.StructField(c, org.apache.spark.sql.types.StringType))
      )
      val df = sparkSession.createDataFrame(
        sparkSession.sparkContext.parallelize(Seq(org.apache.spark.sql.Row(columns.map(_ => "v"): _*))),
        schema
      )

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount = 50" -> true,
        "ColumnCount >= 50" -> true,
        "ColumnCount > 49" -> true,
        "ColumnCount < 51" -> true,
        "ColumnCount between 40 and 60" -> true,
        "ColumnCount between 51 and 100" -> false
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
        row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 50.0)
      }
    }

    "support ColumnCount with all operators against zero-column dataset" in withSparkSession { sparkSession =>
      val schema = org.apache.spark.sql.types.StructType(Seq.empty)
      val df = sparkSession.createDataFrame(
        sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount > 0" -> false,
        "ColumnCount >= 0" -> true,
        "ColumnCount = 0" -> true,
        "ColumnCount != 0" -> false,
        "ColumnCount < 0" -> false,
        "ColumnCount <= 0" -> true
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
      }
    }

    "support ColumnCount with negative thresholds" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b")).toDF("c1", "c2")

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount > -1" -> true,
        "ColumnCount >= -5" -> true,
        "ColumnCount > -100" -> true,
        "ColumnCount != -1" -> true,
        "ColumnCount = -1" -> false,
        "ColumnCount < -1" -> false,
        "ColumnCount between -10 and 10" -> true,
        "ColumnCount not between -5 and -1" -> true
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
      }
    }

    "support ColumnCount with large thresholds" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b")).toDF("c1", "c2")

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount < 1000000" -> true,
        "ColumnCount <= 999999999" -> true,
        "ColumnCount > 1000000" -> false,
        "ColumnCount between 0 and 1000000" -> true,
        "ColumnCount not in [1000000, 2000000]" -> true
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
      }
    }

    "support ColumnCount combined with other rules" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "x"),
        ("2", "b", "y")
      ).toDF("id", "name", "code")
      val ruleset = """Rules=[ColumnCount = 3, RowCount = 2, IsComplete "id"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      val rows = results.collect()
      rows.length should be(3)
      rows.foreach { row =>
        row.getAs[String]("Outcome") should be("Passed")
      }
    }

    "support multiple ColumnCount rules in same ruleset" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b", "c", "d")).toDF("c1", "c2", "c3", "c4")
      val ruleset = "Rules=[ColumnCount >= 3, ColumnCount <= 5, ColumnCount between 2 and 6]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val rows = results.collect()
      rows.length should be(3)
      rows.foreach { row =>
        row.getAs[String]("Outcome") should be("Passed")
        row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 4.0)
      }
    }

    "support ColumnCount with DataFrame containing null values" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (Some("a"), None, Some("c")),
        (None, Some("b"), None)
      ).toDF("c1", "c2", "c3")
      val ruleset = "Rules=[ColumnCount = 3]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 3.0)
    }

    "support ColumnCount with different column types" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("str", 1, 1.5, true, java.sql.Date.valueOf("2024-01-01"))
      ).toDF("string_col", "int_col", "double_col", "bool_col", "date_col")
      val ruleset = "Rules=[ColumnCount = 5]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Dataset.*.ColumnCount" -> 5.0)
    }

    "support ColumnCount with special column names" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b", "c")).toDF("col with space", "col-with-dash", "col.with.dot")
      val ruleset = "Rules=[ColumnCount = 3]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnCount at exact boundary values" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b", "c", "d")).toDF("c1", "c2", "c3", "c4")

      val rulesToResultMap: Map[String, Boolean] = Map(
        "ColumnCount between 4 and 4" -> false,
        "ColumnCount between 3 and 5" -> true,
        "ColumnCount between 4 and 5" -> false,
        "ColumnCount between 3 and 4" -> false,
        "ColumnCount not between 4 and 4" -> true,
        "ColumnCount >= 4" -> true,
        "ColumnCount <= 4" -> true,
        "ColumnCount > 4" -> false,
        "ColumnCount < 4" -> false
      )

      rulesToResultMap.foreach { case (rule, expectedOutcome) =>
        val ruleset = s"Rules=[$rule]"
        val results = EvaluateDataQuality.process(df, ruleset)
        val row = results.collect()(0)
        val actualOutcome = row.getAs[String]("Outcome") == "Passed"
        withClue(s"Rule '$rule' expected $expectedOutcome but got $actualOutcome: ") {
          actualOutcome should be(expectedOutcome)
        }
      }
    }

    "support ColumnCount rule with FailureReason on failure" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b")).toDF("c1", "c2")
      val ruleset = "Rules=[ColumnCount = 10]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      val failureReason = row.getAs[String]("FailureReason")
      failureReason should not be null
      failureReason should not be empty
    }

    "support ColumnCount rule populates EvaluatedRule field" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(("a", "b")).toDF("c1", "c2")
      val ruleset = "Rules=[ColumnCount = 2]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[String]("FailureReason") should be(null)
    }

    "support Completeness rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[Completeness \"item\" > 0.8]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Column.item.Completeness" -> 1.0)
    }

    "support IsComplete rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[IsComplete \"item\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Column.item.Completeness" -> 1.0)
    }

    "support Uniqueness rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[Uniqueness \"item\" = 1.0]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Column.item.Uniqueness" -> 1.0)
    }

    "support IsUnique rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[IsUnique \"item\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain("Column.item.Uniqueness" -> 1.0)
    }

    "support ColumnCorrelation rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnCorrelation \"att2\" \"att3\" > 0.8]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Multicolumn.att2,att3.ColumnCorrelation")
      // check the correlation value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head * 100).toInt should be(99)
    }

    "support DistinctValuesCount rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[DistinctValuesCount \"att2\" = 4]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.DistinctValuesCount")
      // check the metric value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head).toInt should be(4)
    }

    "support Entropy rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[Entropy \"att2\" > 1]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Entropy")
      // check the metric value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head * 100).toInt should be(124)
    }

    "support Mean rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[Mean \"att2\" = 3]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Mean")
      // check the metric value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head).toInt should be(3)
    }

    "support StandardDeviation rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[StandardDeviation \"att2\" > 3]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.StandardDeviation")
      // check the metric value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head * 100).toInt should be(305)
    }

    // TODO: Enable DQDL tests for Variance, Range, InterquartileRange, ZerosCount, Skewness, Kurtosis

    "support DuplicateRowCount rule with explicit columns" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount "item" "att1" "att2" = 2]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support DuplicateRowCount rule with a single column" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount "item" = 2]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should
        be(Map("Column.item.DuplicateRowCount" -> 2.0))
    }

    "support DuplicateRowCount rule failure with explicit columns" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount "item" "att1" "att2" = 0]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support DuplicateRowCount rule without columns (all columns)" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount = 2]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support DuplicateRowCount with less-than operator" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount < 10]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support DuplicateRowCount with between operator" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        ("1", "a", "c"),
        ("2", "a", "c"),
        ("1", "a", "c"),
        ("3", "b", "d")
      ).toDF("item", "att1", "att2")
      val ruleset = """Rules=[DuplicateRowCount between 0 and 10]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support Sum rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[Sum \"att2\" = 18]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Sum")
      // check the metric value
      row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head.toInt should be(18)
    }

    "support UniqueValueRatio rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[UniqueValueRatio \"att2\" > 0.7]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      // check the metric name
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.UniqueValueRatio")
      // check the metric value
      (row.getAs[Map[String, Double]]("EvaluatedMetrics").values.toSeq.head * 100).toInt should be(75)
    }

    "support CustomSql rule when Passed" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)
      df.createOrReplaceTempView("primary")

      val ruleset = "Rules=[CustomSql \"select count(*) from primary\" > 0, " +
        "CustomSql \"select count(*) from primary where att1 > 1 \" = 5, " +
        "CustomSql \"select count(*) from primary where att1 > 1 \" between 0 and 6]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      val rows = resultDf.collect()
      rows.foreach { row =>
        row.getAs[String]("Outcome") should be("Passed")
        row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Dataset.*.CustomSQL")
        row.getAs[Map[String, Double]]("EvaluatedMetrics").seq.size should be(1)
      }

    }

    "support CustomSql rule when Failed" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      df.createOrReplaceTempView("primary")

      val ruleset = "Rules=[CustomSql \"select count(*) from primary\" > 4]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      resultDf.collect()(0).getAs[String]("Outcome") should be("Failed")
      resultDf.collect()(0).getAs[String]("FailureReason") should
        be("Value: 4.0 does not meet the constraint requirement!")
    }

    "support both types: deequ and custom rules" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      df.createOrReplaceTempView("primary")
      val ruleset = "Rules=[RowCount < 10, CustomSql \"select count(*) from primary\" > 0]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      resultDf.collect()(0).getAs[String]("Outcome") should be("Passed")
      resultDf.collect()(1).getAs[String]("Outcome") should be("Passed")
    }

    "support IsPrimaryKey rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)

      val ruleset = "Rules=[IsPrimaryKey \"item\"]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = resultDf.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").seq.size should be(2)
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.item.Uniqueness")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.item.Completeness")
    }

    "support IsPrimaryKey rule when failed" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)

      val ruleset = "Rules=[IsPrimaryKey \"att2\"]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = resultDf.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").seq.size should be(2)
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Uniqueness")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Completeness")
    }

    "support IsPrimaryKey rule with where clause" in withSparkSession { sparkSession =>
      // given
      val df = getDfWithNumericValues(sparkSession)

      val ruleset = "Rules=[IsPrimaryKey \"att2\" where \"att1 > 2\"]"

      // when
      val resultDf = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = resultDf.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").seq.size should be(2)
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Uniqueness")
      row.getAs[Map[String, Double]]("EvaluatedMetrics").keys should contain("Column.att2.Completeness")
    }

    "support ColumnLength rule with GREATER_THAN" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" > 0]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.item.MinimumLength"
    }

    "support ColumnLength rule with GREATER_THAN when failed" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" > 5]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.item.MinimumLength"
    }

    "support ColumnLength rule with LESS_THAN" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" < 10]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.item.MaximumLength"
    }

    "support ColumnLength rule with BETWEEN" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" between 0 and 10]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.item.MinimumLength"
      metrics should contain key "Column.item.MaximumLength"
    }

    "support ColumnLength rule with EQUALS" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" = 1]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.item.MinimumLength"
      metrics should contain key "Column.item.MaximumLength"
    }

    "support ColumnLength rule with IN" in withSparkSession { sparkSession =>
      // given
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" in [1]]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.item.LengthCompliance"
    }

    "support ColumnLength rule with NOT IN" in withSparkSession { sparkSession =>
      // given
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" not in [7]]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.item.LengthCompliance"
    }

    "fail ColumnLength NOT_EQUALS when a row that is neither shortest nor longest has that length" in
      withSparkSession { sparkSession =>
      // given: lengths 1, 3, 5; the minimum and maximum lengths are both != 3
      import sparkSession.implicits._
      val df = Seq("a", "abc", "abcde").toDF("item")
      val ruleset = "Rules=[ColumnLength \"item\" != 3]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics("Column.item.LengthCompliance") shouldBe (2.0 / 3.0) +- 0.001
    }

    "pass ColumnLength NOT_EQUALS when no row has that length" in withSparkSession { sparkSession =>
      // given
      import sparkSession.implicits._
      val df = Seq("a", "abc", "abcde").toDF("item")
      val ruleset = "Rules=[ColumnLength \"item\" != 4]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics("Column.item.LengthCompliance") shouldBe 1.0
    }

    "evaluate ColumnLength NOT_EQUALS the same as NOT IN with one value" in withSparkSession { sparkSession =>
      // given
      import sparkSession.implicits._
      val df = Seq(Some("a"), Some("abc"), None, Some("abcde")).toDF("item")
      val notEquals = EvaluateDataQuality.process(df, "Rules=[ColumnLength \"item\" != 3]").collect()(0)
      val notIn = EvaluateDataQuality.process(df, "Rules=[ColumnLength \"item\" not in [3]]").collect()(0)

      // then
      notEquals.getAs[String]("Outcome") should be(notIn.getAs[String]("Outcome"))
      notEquals.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.item.LengthCompliance") shouldBe
        notIn.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.item.LengthCompliance")
    }

    "treat NULL as length 0 for ColumnLength IN, NOT IN and NOT_EQUALS" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val datasets = Map(
        "empty, ab, abc" -> Seq(Some(""), Some("ab"), Some("abc")).toDF("item"),
        "ab, abc" -> Seq(Some("ab"), Some("abc")).toDF("item"),
        "ab, NULL" -> Seq(Some("ab"), None).toDF("item")
      )
      // (dataset, condition, expected outcome, expected LengthCompliance)
      val cases = Seq(
        ("empty, ab, abc", "!= 0", "Failed", 2.0 / 3.0),
        ("empty, ab, abc", "not in [0]", "Failed", 2.0 / 3.0),
        ("empty, ab, abc", "not in [0, 3]", "Failed", 1.0 / 3.0),
        ("empty, ab, abc", "not in [3]", "Failed", 2.0 / 3.0),
        ("empty, ab, abc", "in [0, 2]", "Failed", 2.0 / 3.0),
        ("ab, abc", "!= 0", "Passed", 1.0),
        ("ab, abc", "not in [0]", "Passed", 1.0),
        ("ab, abc", "not in [0, 3]", "Failed", 0.5),
        ("ab, abc", "not in [3]", "Failed", 0.5),
        ("ab, abc", "in [0, 2]", "Failed", 0.5),
        ("ab, NULL", "!= 0", "Failed", 0.5),
        ("ab, NULL", "not in [0]", "Failed", 0.5),
        ("ab, NULL", "not in [0, 3]", "Failed", 0.5),
        ("ab, NULL", "not in [3]", "Passed", 1.0),
        ("ab, NULL", "in [0, 2]", "Passed", 1.0),
        ("ab, NULL", "in [2]", "Failed", 0.5)
      )

      cases.foreach { case (dataset, condition, expectedOutcome, expectedCompliance) =>
        withClue(s"""[$dataset] ColumnLength "item" $condition: """) {
          val row = EvaluateDataQuality
            .process(datasets(dataset), s"""Rules=[ColumnLength "item" $condition]""")
            .collect()(0)
          row.getAs[String]("Outcome") should be(expectedOutcome)
          row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.item.LengthCompliance") shouldBe
            expectedCompliance +- 0.001
        }
      }
    }

    "treat NULL as length 0 for ColumnLength NOT BETWEEN" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val datasets = Map(
        "abc, abcdefg" -> Seq(Some("abc"), Some("abcdefg")).toDF("item"),
        "abcdefg, NULL" -> Seq(Some("abcdefg"), None).toDF("item"),
        "empty, abcdefg" -> Seq(Some(""), Some("abcdefg")).toDF("item"),
        "abc, NULL" -> Seq(Some("abc"), None).toDF("item")
      )
      // (dataset, condition, expected outcome, expected LengthCompliance)
      val cases = Seq(
        ("abc, abcdefg", "not between 0 and 5", "Failed", 0.5),
        ("abc, abcdefg", "not between 1 and 5", "Failed", 0.5),
        ("abc, abcdefg", "not between 3 and 5", "Passed", 1.0),
        ("abcdefg, NULL", "not between 0 and 5", "Passed", 1.0),
        ("abcdefg, NULL", "not between 1 and 5", "Passed", 1.0),
        ("empty, abcdefg", "not between 0 and 5", "Passed", 1.0),
        ("abc, NULL", "not between 2 and 5", "Failed", 0.5),
        ("abc, NULL", "not between -1 and 5", "Failed", 0.0),
        ("abc, NULL", "not between -3 and 0", "Passed", 1.0)
      )

      cases.foreach { case (dataset, condition, expectedOutcome, expectedCompliance) =>
        withClue(s"""[$dataset] ColumnLength "item" $condition: """) {
          val row = EvaluateDataQuality
            .process(datasets(dataset), s"""Rules=[ColumnLength "item" $condition]""")
            .collect()(0)
          row.getAs[String]("Outcome") should be(expectedOutcome)
          row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.item.LengthCompliance") shouldBe
            expectedCompliance +- 0.001
        }
      }
    }

    "support ColumnLength NOT BETWEEN with where clause" in withSparkSession { sparkSession =>
      // given: the only row inside the range is filtered out by the where clause
      import sparkSession.implicits._
      val df = Seq(("abc", 1), ("abcdefg", 2)).toDF("item", "val1")
      val ruleset = "Rules=[ColumnLength \"item\" not between 0 and 5 where \"val1 != 1\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnLength NOT_EQUALS with where clause" in withSparkSession { sparkSession =>
      // given: the only length-3 row is filtered out by the where clause
      import sparkSession.implicits._
      val df = Seq(("a", 1), ("abc", 2), ("abcde", 3)).toDF("item", "val1")
      val ruleset = "Rules=[ColumnLength \"item\" != 3 where \"val1 != 2\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnLength rule with where clause" in withSparkSession { sparkSession =>
      // given
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" < 4 where \"val1 < 4\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.item.MaximumLength"
    }

    "support ColumnLength rule between with where clause" in withSparkSession { sparkSession =>
      // given
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)
      val ruleset = "Rules=[ColumnLength \"item\" between 1 and 4 where \"val1 > 1 and val1 < 4\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.item.MaximumLength"
    }

    "support ColumnExists rule" in withSparkSession { sparkSession =>
      // given
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)
      val ruleset = "Rules=[ColumnExists \"item\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Dataset.item.ColumnExists"
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain value 1.0
    }

    "support ColumnExists rule fail" in withSparkSession { sparkSession =>
      // given
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)
      val ruleset = "Rules=[ColumnExists \"sampom\"]"

      // when
      val results = EvaluateDataQuality.process(df, ruleset)

      // then
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Dataset.sampom.ColumnExists"
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain value 0.0
    }

    "support multiple ColumnExists rule" in withSparkSession { sparkSession =>
      val df = getDfCompleteAndInCompleteColumnsAndVarLengthStrings(sparkSession)

      val testOutcomes = Map(
        "sampom" -> 0.0,
        "item" -> 1.0,
        "val1" -> 1.0,
        "pomerantz" -> 0.0
      )

      testOutcomes.foreach { case (columnName, expectedMetric) =>
        val ruleset = s"""Rules=[ColumnExists "$columnName"]"""
        val results = EvaluateDataQuality.process(df, ruleset)
        val metrics = results.collect()(0).getAs[Map[String, Double]]("EvaluatedMetrics")
        metrics should contain key s"Dataset.$columnName.ColumnExists"
        metrics should contain value expectedMetric
      }
    }

    "support ColumnValues numeric GREATER_THAN" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" > 0]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues numeric LESS_THAN" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" < 10]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues numeric BETWEEN" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" between 0 and 7]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues numeric IN" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" in [1, 2, 3, 4, 5, 6]]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues numeric NOT IN" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" not in [100, 200]]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues string IN" in withSparkSession { sparkSession =>
      val df = getDfFull(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" in [\"a\", \"b\"]]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues string IN with NULL keyword" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"attNull\" in [5, 6, 7, NULL]]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues when failed" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = "Rules=[ColumnValues \"att1\" > 100]"
      val results = EvaluateDataQuality.process(df, ruleset)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support RowCountMatch rule" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("1", "Alice"),
        ("2", "Bob"),
        ("3", "Charlie"),
        ("4", "Joshua Z")
      ).toDF("id", "name")

      val referenceDF = Seq(
        ("1", "Dave"),
        ("2", "Eve"),
        ("3", "Frank"),
        ("4", "Grace"),
        ("5", "Henry"),
        ("6", "Ivy"),
        ("7", "Jack")
      ).toDF("id", "name")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[RowCountMatch "ref" >= 0.5]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Dataset.ref.RowCountMatch"
      metrics("Dataset.ref.RowCountMatch") should be(4.0 / 7.0 +- 0.01)
    }

    "support RowCountMatch rule with between" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("1", "Alice"),
        ("2", "Bob"),
        ("3", "Charlie"),
        ("4", "Joshua Z")
      ).toDF("id", "name")

      val referenceDF = Seq(
        ("1", "Dave"),
        ("2", "Eve"),
        ("3", "Frank"),
        ("4", "Grace"),
        ("5", "Henry"),
        ("6", "Ivy"),
        ("7", "Jack")
      ).toDF("id", "name")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[RowCountMatch "ref" between 0.5 and 0.6]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support RowCountMatch rule with not between" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("1", "Alice"),
        ("2", "Joshua Z")
      ).toDF("id", "name")

      val referenceDF = Seq(
        ("1", "Bob"),
        ("2", "Charlie"),
        ("3", "Dave"),
        ("4", "Eve")
      ).toDF("id", "name")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[RowCountMatch "ref" not between 0.8 and 0.9]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support RowCountMatch rule when failed" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(("1", "a"), ("2", "b")).toDF("id", "value")
      val referenceDF = Seq(("1", "a"), ("2", "b"), ("3", "c"), ("4", "d")).toDF("id", "value")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[RowCountMatch "ref" = 1.0]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not meet the constraint requirement")
    }

    "support RowCountMatch rule when reference not found" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(("1", "a")).toDF("id", "value")
      val ruleset = """Rules=[RowCountMatch "missing" >= 0.5]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found in additional data sources")
    }

    "support SchemaMatch rule" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("California", "CA", 1),
        ("New York", "NY", 2),
        ("New Jersey", "NJ", 3)
      ).toDF("State Name", "State Abbreviation", "ID")

      val referenceDF = Seq(
        ("California", "CA", "extra"),
        ("New York", "NY", "column"),
        ("New Jersey", "NJ", "here")
      ).toDF("State Name", "State Abbreviation", "Description")

      val referenceDatasetAlias = "ref"
      val additionalDataSources = Map(referenceDatasetAlias -> referenceDF)

      // Schema has 2 matching columns out of 3 = 0.666...
      val rulesToResultMap: Map[String, Boolean] = Map(
        s"""SchemaMatch "$referenceDatasetAlias" = 1.0""" -> false,
        s"""SchemaMatch "$referenceDatasetAlias" != 1.0""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" > 0.65""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" >= 0.67""" -> false,
        s"""SchemaMatch "$referenceDatasetAlias" < 0.7""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" <= 0.67""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" between 0.6 and 0.7""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" not between 0.7 and 0.9""" -> true,
        s"""SchemaMatch "$referenceDatasetAlias" not between 0.1 and 0.6""" -> true
      )

      rulesToResultMap.foreach { case (rule, expected) =>
        val results = EvaluateDataQuality.process(
          primaryDF,
          s"Rules = [ $rule ]",
          additionalDataSources
        )

        val row = results.collect()(0)
        val actual = row.getAs[String]("Outcome") == "Passed"
        val failureReason = Option(row.getAs[String]("FailureReason")).getOrElse("")
        val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
        val metricValue = metrics.getOrElse(s"Dataset.$referenceDatasetAlias.SchemaMatch", 0.0)

        assert(actual == expected,
          s"Result should be $expected for rule: $rule. " +
            s"Metric value: $metricValue, Failure reason: $failureReason")
      }
    }


    "support ReferentialIntegrity rule" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      // All primary values exist in reference - 100% match
      val primaryDF = Seq("CA", "NY").toDF("state")
      val referenceDF = Seq("CA", "NY", "FL").toDF("state_code")

      val ruleset = """Rules=[ReferentialIntegrity "state" "ref.state_code" > 0.95]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics") should contain key "Column.ref.ReferentialIntegrity"
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.ref.ReferentialIntegrity") should be(1.0)
    }

    "support ReferentialIntegrity rule with partial match" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      // 3 out of 4 match = 75%
      val primaryDF = Seq(
        ("California", "CA"),
        ("New York", "NY"),
        ("New York", "NY"),
        ("Texas", "TX")  // TX not in reference
      ).toDF("State Name", "State Abbreviation")

      val referenceDF = Seq("CA", "NY", "FL").toDF("State Abbreviation")

      val ruleset = """Rules=[ReferentialIntegrity "State Abbreviation" "ref.State Abbreviation" > 0.6]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.ref.ReferentialIntegrity") should be(0.75)
    }

    "support ReferentialIntegrity rule when failed with stricter threshold" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      // 3 out of 4 match = 75%, but threshold is 90%
      val primaryDF = Seq(
        ("California", "CA"),
        ("New York", "NY"),
        ("New York", "NY"),
        ("Texas", "TX")
      ).toDF("State Name", "State Abbreviation")

      val referenceDF = Seq("CA", "NY", "FL").toDF("State Abbreviation")

      val ruleset = """Rules=[ReferentialIntegrity "State Abbreviation" "ref.State Abbreviation" > 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not meet the constraint requirement")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.ref.ReferentialIntegrity") should be(0.75)
    }

    "support ReferentialIntegrity rule with multiple columns" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("Canada", "CA"),    // Incorrect - Canada/CA combo not in reference
        ("New York", "NY")   // Correct
      ).toDF("State Name", "State Abbreviation")

      val referenceDF = Seq(
        ("California", "CA"),
        ("New York", "NY"),
        ("Texas", "TX")
      ).toDF("State Name", "State Abbreviation")

      // 1 out of 2 match = 50%
      val ruleset =
        """Rules=[ReferentialIntegrity "State Name,State Abbreviation" """ +
        """"ref.{State Name,State Abbreviation}" > 0.4]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.ref.ReferentialIntegrity") should be(0.5)
    }

    "support ReferentialIntegrity with different column names" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        ("Seattle", "WA"),
        ("Portland", "OR")
      ).toDF("city", "state")

      val referenceDF = Seq(
        ("Seattle", "WA"),
        ("Portland", "OR"),
        ("Denver", "CO")
      ).toDF("ref_city", "ref_state")

      val ruleset = """Rules=[ReferentialIntegrity "city,state" "ref.{ref_city,ref_state}" = 1.0]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.ref.ReferentialIntegrity") should be(1.0)
    }

    "support ReferentialIntegrity rule when reference not found" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq("CA").toDF("state")
      val ruleset = """Rules=[ReferentialIntegrity "state" "missing.state_code" >= 0.9]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found in additional sources")
    }

    "support ReferentialIntegrity rule when column not found in primary" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(("California", "CA")).toDF("State Name", "State Abbreviation")
      val referenceDF = Seq("CA", "NY").toDF("State Abbreviation")

      val ruleset = """Rules=[ReferentialIntegrity "NonExistentColumn" "ref.State Abbreviation" > 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not exist")
    }

    "support ReferentialIntegrity rule when column not found in reference" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq("CA", "NY").toDF("state")
      val referenceDF = Seq("California", "New York").toDF("state_name")

      val ruleset = """Rules=[ReferentialIntegrity "state" "ref.NonExistentColumn" > 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not exist")
    }

    "support DatasetMatch rule" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY")
      ).toDF("ID", "State Name", "State Abbreviation")

      val referenceDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY")
      ).toDF("ID", "State Name", "State Abbreviation")

      val ruleset = """Rules=[DatasetMatch "ref" "ID" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Dataset.ref.DatasetMatch") should be(1.0)
    }

    "support DatasetMatch rule with different key column names" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, "California"),
        (2, "New York")
      ).toDF("ID", "State")

      val referenceDF = Seq(
        (1, "California"),
        (2, "New York")
      ).toDF("ID_ref", "State")

      val ruleset = """Rules=[DatasetMatch "ref" "ID->ID_ref" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Dataset.ref.DatasetMatch") should be(1.0)
    }

    "support DatasetMatch rule with partial match passes threshold" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY"),
        (3, "New Jersey", "NJ"),
        (4, "Texas", "TX")
      ).toDF("ID", "State Name", "State Abbreviation")

      val referenceDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY"),
        (3, "New Jersey", "NJ"),
        (4, "Texas", "TEX")  // TX != TEX
      ).toDF("ID", "State Name", "State Abbreviation")

      // 3 out of 4 match = 75%
      val ruleset = """Rules=[DatasetMatch "ref" "ID" >= 0.7]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Dataset.ref.DatasetMatch") should be(0.75)
    }

    "support DatasetMatch rule with partial match fails threshold" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY"),
        (3, "New Jersey", "NJ"),
        (4, "Texas", "TX")
      ).toDF("ID", "State Name", "State Abbreviation")

      val referenceDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY"),
        (3, "New Jersey", "NJ"),
        (4, "Texas", "TEX")  // TX != TEX
      ).toDF("ID", "State Name", "State Abbreviation")

      // 3 out of 4 match = 75%, but threshold is 90%
      val ruleset = """Rules=[DatasetMatch "ref" "ID" > 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not meet the constraint requirement")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Dataset.ref.DatasetMatch") should be(0.75)
    }

    "support DatasetMatch rule with match column mappings" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY")
      ).toDF("ID", "State Name", "State Abbreviation")

      val referenceDF = Seq(
        (1, "California", "CA"),
        (2, "New York", "NY")
      ).toDF("ID_ref", "Name", "Abbr")

      val ruleset = """Rules=[DatasetMatch "ref" "ID->ID_ref" "State Name->Name" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support DatasetMatch rule with composite key" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, 1, 100.0),
        (1, 2, 200.0),
        (2, 1, 300.0)
      ).toDF("ID_1", "ID_2", "Amount")

      val referenceDF = Seq(
        (1, 1, 100.0),
        (1, 2, 200.0),
        (2, 1, 300.0)
      ).toDF("ID_ref1", "ID_ref2", "Amount")

      val ruleset = """Rules=[DatasetMatch "ref" "ID_1->ID_ref1,ID_2->ID_ref2" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Dataset.ref.DatasetMatch") should be(1.0)
    }

    "support DatasetMatch rule with composite key and match columns" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        (1, 1, 100.0),
        (1, 2, 200.0),
        (2, 1, 300.0)
      ).toDF("ID_1", "ID_2", "Amount1")

      val referenceDF = Seq(
        (1, 1, 100.0),
        (1, 2, 200.0),
        (2, 1, 999.0)  // Amount differs
      ).toDF("ID_ref1", "ID_ref2", "Amount2")

      // 2 out of 3 match = 66.7%
      val ruleset = """Rules=[DatasetMatch "ref" "ID_1->ID_ref1,ID_2->ID_ref2" "Amount1->Amount2" >= 0.6]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support DatasetMatch rule when reference not found" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq((1, "CA")).toDF("ID", "state")
      val ruleset = """Rules=[DatasetMatch "missing" "ID" >= 0.9]"""

      val results = EvaluateDataQuality.process(primaryDF, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found in additional sources")
    }

    "support DatasetMatch rule when key column not found" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq((1, "CA")).toDF("ID", "state")
      val referenceDF = Seq((1, "CA")).toDF("ID_ref", "state")

      val ruleset = """Rules=[DatasetMatch "ref" "ID" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("key columns were not found")
    }

    "support DatasetMatch rule when match column not found in primary" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq((1, "CA")).toDF("ID", "state")
      val referenceDF = Seq((1, "CA")).toDF("ID", "amount")

      val ruleset = """Rules=[DatasetMatch "ref" "ID" "missing->amount" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found")
    }

    "support DatasetMatch rule when match column not found in reference" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq((1, "CA")).toDF("ID", "state")
      val referenceDF = Seq((1, "CA")).toDF("ID", "other")

      val ruleset = """Rules=[DatasetMatch "ref" "ID" "state->missing" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found")
    }

    "support DatasetMatch rule when non-key columns do not match" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      // Primary has "state", reference has "other" - different non-key column names
      // When no match cols provided, it tries to match primary's non-key cols in reference
      val primaryDF = Seq((1, "CA")).toDF("ID", "state")
      val referenceDF = Seq((1, "NY")).toDF("ID", "other")

      val ruleset = """Rules=[DatasetMatch "ref" "ID" >= 0.9]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found")
    }


    "support ColumnNamesMatchPattern - pattern 'col_.*' matches all columns" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b")).toDF("col_one", "col_two")

        val results = EvaluateDataQuality.process(df, """Rules=[ColumnNamesMatchPattern "col_.*"]""")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Passed")
        val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
        metrics("Dataset.*.ColumnNamesPatternMatchRatio") should be(1.0)
      }

    "support ColumnNamesMatchPattern - pattern 'col_.*' fails for 'other'" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b", "c")).toDF("col_one", "col_two", "other")

        val results = EvaluateDataQuality.process(df, """Rules=[ColumnNamesMatchPattern "col_.*"]""")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Failed")
        row.getAs[String]("FailureReason") should include("other")
      }

    "support ColumnNamesMatchPattern - pattern 'Province.*' matches zero columns" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b")).toDF("State Name", "State Abbreviation")

        val results = EvaluateDataQuality.process(df, """Rules=[ColumnNamesMatchPattern "Province.*"]""")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Failed")
        val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
        metrics("Dataset.*.ColumnNamesPatternMatchRatio") should be(0.0)
      }

    "support ColumnNamesMatchPattern - pattern 'Building[\\s|_|\\.]Code'" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b", "c")).toDF("Building Code", "Building_Code", "Building.Code")

        val rule = "ColumnNamesMatchPattern \"Building[\\s|_|\\.]Code\""
        val results = EvaluateDataQuality.process(df, s"Rules = [ $rule ]")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Passed")
        val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
        metrics("Dataset.*.ColumnNamesPatternMatchRatio") should be(1.0)
      }

    "support ColumnNamesMatchPattern - pattern 'Building\\s*Code' partial match" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b", "c")).toDF("Building Code", "Building_Code", "Building.Code")

        val rule = "ColumnNamesMatchPattern \"Building\\s*Code\""
        val results = EvaluateDataQuality.process(df, s"Rules = [ $rule ]")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Failed")
        row.getAs[String]("FailureReason") should include("Building_Code")
        row.getAs[String]("FailureReason") should include("Building.Code")
      }

    "support ColumnNamesMatchPattern - invalid regex throws IllegalArgumentException" in
      withSparkSession { sparkSession =>
        import sparkSession.implicits._
        val df = Seq(("a", "b")).toDF("col_one", "col_two")

        val rule = """ColumnNamesMatchPattern "[invalid(""""
        val ex = the [IllegalArgumentException] thrownBy {
          EvaluateDataQuality.process(df, s"Rules = [ $rule ]")
        }
        ex.getMessage should include("Invalid regex pattern")
        ex.getMessage should include("[invalid(")
      }

    "support ColumnNamesMatchPattern - empty dataframe returns Passed with NaN metric" in
      withSparkSession { sparkSession =>
        val df = sparkSession.createDataFrame(
          sparkSession.sparkContext.emptyRDD[org.apache.spark.sql.Row],
          org.apache.spark.sql.types.StructType(Seq())
        )

        val results = EvaluateDataQuality.process(df, """Rules=[ColumnNamesMatchPattern "col_.*"]""")

        val row = results.collect()(0)
        row.getAs[String]("Outcome") should be("Passed")
        val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
        metrics("Dataset.*.ColumnNamesPatternMatchRatio").isNaN should be(true)
      }

    "evaluate simple AND composite rule" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(Mean "att2" > 0) and (Sum "att3" > 0)]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[String]("FailureReason") should be(null)
    }

    "evaluate simple OR composite rule with one passing" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(Mean "att2" > 10) or (Sum "att3" > 0)]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "evaluate nested composite rule" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(RowCount > 0) or ((IsComplete "att2") and (IsUnique "att2"))]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "evaluate composite rule with AND failure" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(Mean "att2" > 100) and (Sum "att3" > 100)]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should not be null
    }

    "evaluate composite rule with OR failure" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(Mean "att2" > 100) or (Sum "att3" > 100)]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should not be null
    }

    "collect metrics from all nested rules in composite" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[(Mean "att2" > 0) and (Sum "att3" > 0)]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.att2.Mean"
      metrics should contain key "Column.att3.Sum"
    }

    "evaluate complex nested composite rule" in withSparkSession { sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val ruleset = """Rules=[((RowCount > 0) and (ColumnCount = 4)) or ((Mean "att2" > 0) and (Sum "att3" > 0))]"""

      val results = EvaluateDataQuality.process(df, ruleset)

      results.count() should be(1)
      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support AggregateMatch rule with sum on same dataset" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(
        (100.0, 100.0),
        (200.0, 200.0),
        (300.0, 300.0)
      ).toDF("colA", "colB")

      val ruleset = """Rules=[AggregateMatch "sum(colA)" "sum(colB)" = 1.0]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.colA,colB.AggregateMatch"
      metrics("Column.colA,colB.AggregateMatch") should be(1.0)
    }

    "support AggregateMatch rule with sum across datasets" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(100.0, 200.0).toDF("amount")
      val referenceDF = Seq(150.0, 250.0).toDF("amount")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(ref.amount)" > 0.7]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.amount.AggregateMatch"
      metrics("Column.amount.AggregateMatch") should be(0.75 +- 0.01)
    }

    "support AggregateMatch rule with avg" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(
        (10.0, 20.0),
        (20.0, 40.0),
        (30.0, 60.0)
      ).toDF("colA", "colB")

      val ruleset = """Rules=[AggregateMatch "avg(colA)" "avg(colB)" = 0.5]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics("Column.colA,colB.AggregateMatch") should be(0.5)
    }

    "support AggregateMatch rule with between" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(100.0, 200.0).toDF("amount")
      val referenceDF = Seq(150.0, 250.0).toDF("amount")

      val additionalDataSources = Map("ref" -> referenceDF)
      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(ref.amount)" between 0.7 and 0.8]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, additionalDataSources)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support AggregateMatch rule when failed" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(
        (100.0, 200.0),
        (100.0, 200.0)
      ).toDF("colA", "colB")

      val ruleset = """Rules=[AggregateMatch "sum(colA)" "sum(colB)" > 0.9]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("does not meet the constraint requirement")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics("Column.colA,colB.AggregateMatch") should be(0.5)
    }

    "support AggregateMatch rule when reference not found" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(100.0).toDF("amount")
      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(missing.amount)" > 0.5]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
      row.getAs[String]("FailureReason") should include("not found")
    }

    "support AggregateMatch rule with same column name" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(100.0, 200.0).toDF("amount")

      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(amount)" = 1.0]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics should contain key "Column.amount.AggregateMatch"
    }

    "support AggregateMatch rule with divide by zero (0/0 = 1.0)" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(0.0).toDF("value")
      val referenceDF = Seq(0.0).toDF("value")

      val ruleset = """Rules=[AggregateMatch "sum(value)" "sum(ref.value)" = 1.0]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
      row.getAs[Map[String, Double]]("EvaluatedMetrics")("Column.value.AggregateMatch") should be(1.0)
    }

    "support AggregateMatch rule with NULL values ignored" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(
        Some(10.0),
        None,
        Some(20.0),
        None
      ).toDF("value")

      val referenceDF = Seq(15.0, 15.0).toDF("value")

      val ruleset = """Rules=[AggregateMatch "avg(value)" "avg(ref.value)" = 1.0]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Passed")
    }

    "support AggregateMatch rule with invalid column name" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(100.0).toDF("amount")

      val ruleset = """Rules=[AggregateMatch "sum(nonexistent)" "sum(amount)" = 1.0]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support AggregateMatch rule with column not found in reference dataset" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(100.0).toDF("amount")
      val referenceDF = Seq(100.0).toDF("other_column")

      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(ref.amount)" > 0.5]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support AggregateMatch rule with empty DataFrame" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq.empty[Double].toDF("amount")
      val referenceDF = Seq(100.0).toDF("amount")

      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(ref.amount)" = 1.0]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support AggregateMatch rule with all NULL values" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val primaryDF = Seq(Option.empty[Double], Option.empty[Double]).toDF("amount")
      val referenceDF = Seq(100.0).toDF("amount")

      val ruleset = """Rules=[AggregateMatch "sum(amount)" "sum(ref.amount)" > 0.5]"""
      val results = EvaluateDataQuality.process(primaryDF, ruleset, Map("ref" -> referenceDF))

      val row = results.collect()(0)
      row.getAs[String]("Outcome") should be("Failed")
    }

    "support ColumnValues date GREATER_THAN" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" > "2022-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date LESS_THAN" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" < "2023-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date BETWEEN" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" between "2022-01-01" and "2022-12-31"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date IN" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-01-05"), (2, "2022-01-05"), (3, "2022-03-15")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" in ["2022-01-05", "2022-03-15"]]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date when failed" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" > "2023-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Failed")
    }

    "support ColumnValues date with typed DateType column" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      import org.apache.spark.sql.functions.col
      import org.apache.spark.sql.types.DateType

      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-07-01")
      ).toDF("id", "order_date").withColumn("order_date", col("order_date").cast(DateType))

      val ruleset = """Rules=[ColumnValues "order_date" >= "2022-02-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date with column name containing spaces" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "Some Date")

      val ruleset = """Rules=[ColumnValues "Some Date" > "2022-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "fail ColumnValues date when column has NULLs" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, Some("2022-02-01")), (2, None), (3, Some("2022-04-01"))
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" > "2022-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Failed")
    }

    "pass ColumnValues date NOT_EQUALS when column has NULLs" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, Some("2022-02-01")), (2, None), (3, Some("2022-04-01"))
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" != "2099-01-01"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date with where clause" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2021-06-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" > "2022-01-01" where "id > 1"]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "support ColumnValues date with dynamic now() expression" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, "2022-02-01"), (2, "2022-03-01"), (3, "2022-04-01")
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" < (now() - 1 days)]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "pass ColumnValues date NOT_IN when column has NULLs" in withSparkSession { sparkSession =>
      import sparkSession.implicits._
      val df = Seq(
        (1, Some("2022-02-01")), (2, None), (3, Some("2022-04-01"))
      ).toDF("id", "order_date")

      val ruleset = """Rules=[ColumnValues "order_date" not in ["2099-01-01"]]"""
      val results = EvaluateDataQuality.process(df, ruleset)
      results.collect()(0).getAs[String]("Outcome") should be("Passed")
    }

    "treat NULL in where clause column as filtered rows" in withSparkSession { sparkSession =>
      import sparkSession.implicits._

      val df = Seq(
        ("1", "USA", "AUS"),  // matches WHERE, predicate passes
        ("2", "GER", "AUS"),  // matches WHERE, predicate fails
        ("3", "USA", null),   // NULL in WHERE col, should be filtered
        ("4", "GER", null),   // NULL in WHERE col, should be filtered
        ("5", "USA", "USA")   // doesn't match WHERE, filtered
      ).toDF("item", "championnationality", "runnerupnationality")

      // Only 2 rows match WHERE (rows 1 and 2), 1 passes predicate -> 50%
      val ruleset =
        """Rules=[ColumnValues "championnationality" in ["USA","AUS"] """ +
        """where "runnerupnationality = 'AUS'"]"""
      val results = EvaluateDataQuality.process(df, ruleset)

      val row = results.collect()(0)
      // Should fail because only 1 of 2 filtered rows passes (50% < 100%)
      row.getAs[String]("Outcome") should be("Failed")
      val metrics = row.getAs[Map[String, Double]]("EvaluatedMetrics")
      metrics("Column.championnationality.ColumnValues.Compliance") should be(0.5)
    }
  }

}
