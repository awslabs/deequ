/**
  * Copyright 2018 Amazon.com, Inc. or its affiliates. All Rights Reserved.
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
  *
  */

package com.amazon.deequ.analyzers.runners

import com.amazon.deequ.SparkContextSpec
import com.amazon.deequ.analyzers._
import com.amazon.deequ.io.DfsUtils
import com.amazon.deequ.metrics.{DoubleMetric, Entity}
import com.amazon.deequ.repository.ResultKey
import com.amazon.deequ.repository.memory.InMemoryMetricsRepository
import com.amazon.deequ.utils.{FixtureSupport, TempFileUtils}
import org.scalatest.PrivateMethodTester
import org.apache.spark.sql.{Column, Row}
import org.apache.spark.sql.functions.udf
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.util.Try


class AnalysisRunnerTests extends AnyWordSpec
  with Matchers
  with SparkContextSpec
  with FixtureSupport
  with PrivateMethodTester {

  "AnalysisRunner" should {

    "propagate an interrupt instead of reporting it as a failed metric" in
      withSparkSession { session =>
        val df = getDfWithNumericValues(session)
        Seq(
          Seq(Size()),
          Seq(Histogram("att1"))
        ).foreach { analyzers =>
          Thread.currentThread().interrupt()
          try {
            withClue(analyzers) {
              an[InterruptedException] should be thrownBy
                AnalysisRunner.onData(df).addAnalyzers(analyzers).run()
            }
          } finally {
            Thread.interrupted()
          }
        }
      }

    "propagate an interrupt raised while metrics are computed or states are saved" in
      withSparkSession { session =>
        val df = getDfWithNumericValues(session)
        val scanShareable = new Uniqueness(Seq("att1")) {
          override def aggregationFunctions(numRows: Long): Seq[Column] =
            throw new InterruptedException
        }
        val scanShareableResult = new Uniqueness(Seq("att1")) {
          override def fromAggregationResult(result: Row, offset: Int, fullColumn: Option[Column])
            : DoubleMetric = throw new InterruptedException
        }
        val interruptedPersister = new StatePersister {
          override def persist[S <: State[_]](analyzer: Analyzer[S, _], state: S): Unit =
            throw new InterruptedException
        }
        val other = new MutualInformation(Seq("att1", "att2")) {
          override def computeMetricFrom(state: Option[FrequenciesAndNumRows]): DoubleMetric =
            throw new InterruptedException
        }

        an[InterruptedException] should be thrownBy
          AnalysisRunner.onData(df).addAnalyzer(scanShareable).run()
        an[InterruptedException] should be thrownBy
          AnalysisRunner.onData(df).addAnalyzer(scanShareableResult).run()
        an[InterruptedException] should be thrownBy
          AnalysisRunner.onData(df).addAnalyzer(other).run()
        an[InterruptedException] should be thrownBy
          AnalysisRunner.run(df, Analysis(Seq(Size())), saveStatesWith = Some(interruptedPersister))
        session.sharedState.cacheManager.isEmpty shouldBe true
      }

    "correctly handle Histograms with binning functions" in withSparkSession { session =>

      val data = getDfWithNumericValues(session)

      val binning = udf { value: Int => value > 2 }

      val analyzer = Histogram("att1", Some(binning))

      val directlyCalculated = analyzer.calculate(data)

      val calculatedViaAnalysis = AnalysisRunner
        .onData(data)
        .addAnalyzer(analyzer)
        .run()
        .metric(analyzer)

      assert(calculatedViaAnalysis.contains(directlyCalculated))
    }

    "join jobs into one for combinable analyzers" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzers =
          Completeness("att1") :: Compliance("rule1", "att1 > 3", columns = List("att1")) ::
          Completeness("att2") :: Compliance("rule1", "att1 > 2", columns = List("att1")) ::
          Compliance("rule1", "att2 > 2", columns = List("att1")) ::
          ApproxQuantile("att2", 0.5) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { _.calculate(df) }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length)
        assert(numCombinedJobs == 1)
        assert(separateResults == runnerResults)
      }

    "join column grouping analyzers, do grouping once and combine analysis" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

          val df = getDfWithNumericValues(sparkSession)

          val analyzers = Entropy("att1") :: Uniqueness("att1") :: Nil

          val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
            val results = analyzers.map { _.calculate(df) }.toSet
            (results, stat.jobCount)
          }

          val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
            val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
            (results, stat.jobCount)
          }

          assert(numSeparateJobs == analyzers.length * 2)
          assert(numCombinedJobs == 2)
          assert(separateResults.toString == runnerResults.toString)
       }

    "join column grouping analyzers also for multi column analyzers" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzers = Distinctness(Seq("att1", "att2")) :: Uniqueness(Seq("att1", "att2")) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { _.calculate(df) }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length * 2)
        assert(numCombinedJobs == 2)
        assert(separateResults.toString == runnerResults.toString)
      }

    "join column grouping analyzers for column analyzers with the same filter condition" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzers = Uniqueness("att1", Some("att3 > 0")) ::
          UniqueValueRatio(Seq("att1"), Some("att3 > 0")) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { analyzer =>
            analyzer.calculate(df, filterCondition = analyzer.filterCondition) }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length * 2)
        assert(numCombinedJobs == 2)
        assert(separateResults.toString == runnerResults.toString)
      }

    "join column grouping analyzers for multi column analyzers with the same filter condition" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzers = Uniqueness(Seq("att1", "att2"), Some("att3 > 0")) ::
          UniqueValueRatio(Seq("att1", "att2"), Some("att3 > 0")) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { analyzer =>
            analyzer.calculate(df, filterCondition = analyzer.filterCondition)
          }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length * 2)
        assert(numCombinedJobs == 2)
        assert(separateResults.toString == runnerResults.toString)
      }

    "does not join column grouping analyzers for column analyzers with different " +
      "filter condition" in withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzers = UniqueValueRatio(Seq("att1")) ::
          Uniqueness("att1", Some("att3 > 0")) ::
          Uniqueness("att1", Some("att3 = 0")) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { analyzer =>
            analyzer.calculate(df, filterCondition = analyzer.filterCondition)
          }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).addAnalyzers(analyzers).run().allMetrics.toSet
          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length * 2)
        assert(numCombinedJobs == analyzers.length * 2)
        // assert(separateResults == runnerResults.toString)
        // Used to be tested with the above line, but adding filters changed the order of the results.
        assert(separateResults.asInstanceOf[Set[DoubleMetric]].size ==
          runnerResults.asInstanceOf[Set[DoubleMetric]].size)
        separateResults.asInstanceOf[Set[DoubleMetric]].foreach( result =>
          assert(runnerResults.toString.contains(result.toString))
        )
      }

    "reuse existing results" in
      withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzerToTestReusingResults = Distinctness(Seq("att1", "att2"))

        val analysisResult = AnalysisRunner
          .onData(df)
          .addAnalyzer(analyzerToTestReusingResults)
          .run()
        val repository = new InMemoryMetricsRepository
        val resultKey = ResultKey(0, Map.empty)
        repository.save(resultKey, analysisResult)

        val analyzers = analyzerToTestReusingResults :: Uniqueness(Seq("att2", "item")) :: Nil

        val (separateResults, numSeparateJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = analyzers.map { _.calculate(df) }.toSet
          (results, stat.jobCount)
        }

        val (runnerResults, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).useRepository(repository)
            .reuseExistingResultsForKey(resultKey).addAnalyzers(analyzers).run()
            .metricMap.values.toSet

          (results, stat.jobCount)
        }

        assert(numSeparateJobs == analyzers.length * 2)
        assert(numCombinedJobs == 2)
        assert(separateResults.toString == runnerResults.toString)
      }

    "fail if specified when the calculation of new metrics would be needed when " +
      "reusing previous results" in withMonitorableSparkSession { (sparkSession, sparkMonitor) =>

        val df = getDfWithNumericValues(sparkSession)

        val analyzerToTestReusingResults = Distinctness(Seq("att1", "att2"))

        val analysisResult = AnalysisRunner
          .onData(df)
          .addAnalyzer(analyzerToTestReusingResults)
          .run()
        val repository = new InMemoryMetricsRepository
        val resultKey = ResultKey(0, Map.empty)
        repository.save(resultKey, analysisResult)

        val analyzers = analyzerToTestReusingResults :: Uniqueness(Seq("item", "att2")) ::
          Size() :: Nil

        val (_, numCombinedJobs) = sparkMonitor.withMonitoringSession { stat =>
          val results = AnalysisRunner.onData(df).useRepository(repository)
            .reuseExistingResultsForKey(resultKey).addAnalyzers(analyzers).run()
            .metricMap.values.toSet

          (results, stat.jobCount)
        }

        assert(numCombinedJobs == 3)

        val exception = intercept[ReusingNotPossibleResultsMissingException] (
          AnalysisRunner
            .onData(df)
            .useRepository(repository)
            .reuseExistingResultsForKey(resultKey, true)
            .addAnalyzers(analyzers)
            .run()
        )

        assert(exception.getMessage == "Could not find all necessary results in the " +
          "MetricsRepository, the calculation of the metrics for these analyzers " +
          "would be needed: Uniqueness(List(item, att2),None,None), Size(None)")
      }

    "save results if specified" in
      withSparkSession { sparkSession =>

        val df = getDfWithNumericValues(sparkSession)

        val repository = new InMemoryMetricsRepository
        val resultKey = ResultKey(0, Map.empty)

        val analyzers = Size() :: Completeness("item") :: Nil

        val analyzerContext = AnalysisRunner.onData(df).useRepository(repository)
          .addAnalyzers(analyzers).saveOrAppendResult(resultKey).run()

        assert(analyzerContext == repository.loadByKey(resultKey).get)
      }

    "only append results to repository without unnecessarily overwriting existing ones" in
      withSparkSession { sparkSession =>

        val df = getDfWithNumericValues(sparkSession)

        val repository = new InMemoryMetricsRepository
        val resultKey = ResultKey(0, Map.empty)

        val analyzers = Size() :: Completeness("item") :: Nil

        val completeAnalyzerContext = AnalysisRunner.onData(df).useRepository(repository)
          .addAnalyzers(analyzers).saveOrAppendResult(resultKey).run()

        // Calculate and save results for first analyzer
        AnalysisRunner.onData(df).useRepository(repository)
          .addAnalyzer(Size()).saveOrAppendResult(resultKey).run()

        // Calculate and append results for second analyzer
        AnalysisRunner.onData(df).useRepository(repository)
          .addAnalyzer(Completeness("item")).saveOrAppendResult(resultKey).run()

        assert(completeAnalyzerContext == repository.loadByKey(resultKey).get)
      }

    "if there are previous results in the repository new results should pre preferred in case of " +
      "conflicts" in withSparkSession { sparkSession =>

      val df = getDfWithNumericValues(sparkSession)

      val repository = new InMemoryMetricsRepository
      val resultKey = ResultKey(0, Map.empty)

      val analyzers = Size() :: Completeness("item") :: Nil

      val expectedAnalyzerContextOnLoadByKey = AnalysisRunner.onData(df).useRepository(repository)
        .addAnalyzers(analyzers).run()

      val resultWhichShouldBeOverwritten = AnalyzerContext(Map(Size() -> DoubleMetric(
        Entity.Dataset, "", "", Try(100.0))))
      repository.save(resultKey, resultWhichShouldBeOverwritten)

      // This should overwrite the previous Size value
      AnalysisRunner.onData(df).useRepository(repository)
        .addAnalyzers(analyzers).saveOrAppendResult(resultKey).run()

      assert(expectedAnalyzerContextOnLoadByKey == repository.loadByKey(resultKey).get)
    }

    "should write output files to specified locations" in withSparkSession { sparkSession =>

      val df = getDfWithNumericValues(sparkSession)

      val analyzers = Size() :: Completeness("item") :: Nil

      val tempDir = TempFileUtils.tempDir("analysisOuput")
      val successMetricsPath = tempDir + "/success-metrics.json"

      AnalysisRunner.onData(df)
        .addAnalyzers(analyzers)
        .useSparkSession(sparkSession)
        .saveSuccessMetricsJsonToPath(successMetricsPath)
        .run()

      DfsUtils.readFromFileOnDfs(sparkSession, successMetricsPath) {
        inputStream => assert(inputStream.read() > 0)
      }
    }

    "should give error for duplicate analyzers" in withSparkSession { sparkSession =>

      val df = getDfWithNumericValues(sparkSession)

      val analyzers = Size() :: Completeness("item") :: Size() :: Nil

      intercept[IllegalArgumentException] {
        AnalysisRunner.onData(df)
          .addAnalyzers(analyzers)
          .useSparkSession(sparkSession)
          .run()
      }
    }

    "should not give error for different analyzers with filtering options" in withSparkSession {
      sparkSession =>
      val df = getDfWithNumericValues(sparkSession)
      val analyzers = Size() :: Size(Some("att1 = 0")) :: Size(Some("att2 > 0")) :: Nil

      noException shouldBe thrownBy {
        AnalysisRunner.onData(df)
          .addAnalyzers(analyzers)
          .useSparkSession(sparkSession)
          .run()
      }
    }

    "not add Size(None) if grouping analyzers are frequency-based only" in withSparkSession { sparkSession =>
      val data = getDfWithNumericValues(sparkSession)

      val freqGroupingAnalyzer = Distinctness(Seq("att1"))
      val analysis = Analysis().addAnalyzer(freqGroupingAnalyzer)

      val computed = AnalysisRunner.run(data, analysis)

      assert(!computed.metricMap.keys.exists(_.isInstanceOf[Size]))
    }

    "produce correct results with column pruning for analyzers without where clauses" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        // These analyzers all declare their columns, so pruning will be active
        val completeness = Completeness("att1")
        val mean = Mean("att1")
        val maximum = Maximum("att2")
        val size = Size()

        val analysis = Analysis()
          .addAnalyzer(completeness)
          .addAnalyzer(mean)
          .addAnalyzer(maximum)
          .addAnalyzer(size)

        val result = AnalysisRunner.run(data, analysis)

        // Compute expected values directly on individual analyzers (no pruning path)
        val expectedCompleteness = completeness.calculate(data)
        val expectedMean = mean.calculate(data)
        val expectedMaximum = maximum.calculate(data)
        val expectedSize = size.calculate(data)

        // Verify pruned results match direct computation exactly
        assert(result.metric(completeness).get.value === expectedCompleteness.value)
        assert(result.metric(mean).get.value === expectedMean.value)
        assert(result.metric(maximum).get.value === expectedMaximum.value)
        assert(result.metric(size).get.value === expectedSize.value)
      }

    "produce correct results when analyzers have where clauses (pruning disabled)" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        val completenessWithWhere = Completeness("att1", Some("att2 > 0"))
        val mean = Mean("att1")

        val analysis = Analysis()
          .addAnalyzer(completenessWithWhere)
          .addAnalyzer(mean)

        val result = AnalysisRunner.run(data, analysis)

        // Verify values match direct computation
        val expectedCompleteness = completenessWithWhere.calculate(data)
        val expectedMean = mean.calculate(data)

        assert(result.metric(completenessWithWhere).get.value === expectedCompleteness.value)
        assert(result.metric(mean).get.value === expectedMean.value)
      }

    "produce correct results when mixing Compliance (unknown columns) with other analyzers" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        val compliance = Compliance("att1 > 0", "att1 > 0", columns = List("att1"))
        val completeness = Completeness("att2")

        val analysis = Analysis()
          .addAnalyzer(compliance)
          .addAnalyzer(completeness)

        val result = AnalysisRunner.run(data, analysis)

        val expectedCompliance = compliance.calculate(data)
        val expectedCompleteness = completeness.calculate(data)

        assert(result.metric(compliance).get.value === expectedCompliance.value)
        assert(result.metric(completeness).get.value === expectedCompleteness.value)
      }

    "produce correct results with only dataset-level analyzers (no column pruning needed)" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        val size = Size()
        val analysis = Analysis().addAnalyzer(size)

        val result = AnalysisRunner.run(data, analysis)

        val expectedSize = size.calculate(data)
        assert(result.metric(size).get.value === expectedSize.value)
      }

    "produce correct results with multi-column analyzers" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        val correlation = Correlation("att1", "att2")
        val completeness = Completeness("att1")

        val analysis = Analysis()
          .addAnalyzer(correlation)
          .addAnalyzer(completeness)

        val result = AnalysisRunner.run(data, analysis)

        val expectedCorrelation = correlation.calculate(data)
        val expectedCompleteness = completeness.calculate(data)

        assert(result.metric(correlation).get.value === expectedCorrelation.value)
        assert(result.metric(completeness).get.value === expectedCompleteness.value)
      }

    "produce correct results when same column is referenced by multiple analyzers" in
      withSparkSession { session =>
        val data = getDfWithNumericValues(session)

        val completeness = Completeness("att1")
        val mean = Mean("att1")
        val minimum = Minimum("att1")

        val analysis = Analysis()
          .addAnalyzer(completeness)
          .addAnalyzer(mean)
          .addAnalyzer(minimum)

        val result = AnalysisRunner.run(data, analysis)

        assert(result.metric(completeness).get.value === completeness.calculate(data).value)
        assert(result.metric(mean).get.value === mean.calculate(data).value)
        assert(result.metric(minimum).get.value === minimum.calculate(data).value)
      }

    "handle column pruning when column name collides with Spark function name" in
      withSparkSession { session =>
        import session.implicits._
        val data = Seq(
          ("setosa", 5),
          ("setosa", 4),
          ("versicolor", 6),
          ("versicolor", 7),
          ("virginica", 6)
        ).toDF("flower_type", "length")

        val completeness = Completeness("length")
        val mean = Mean("length")
        val maximum = Maximum("length")

        val analysis = Analysis()
          .addAnalyzer(completeness)
          .addAnalyzer(mean)
          .addAnalyzer(maximum)

        val result = AnalysisRunner.run(data, analysis)

        assert(result.metric(completeness).get.value.isSuccess)
        assert(result.metric(mean).get.value.isSuccess)
        assert(result.metric(maximum).get.value.get === 7.0)
      }
  }
}
