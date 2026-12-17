package aml.batch

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.collection.immutable.ListMap
import scala.util.Random

class ConfidenceSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private lazy val spark: SparkSession = LocalSpark.session("ConfidenceSpec")

  override def afterAll(): Unit = spark.stop()

  behavior of "Confidence"

  it should "give PR-AUC 1 to a perfect ranking" in {
    Confidence.prAuc(Confidence.rank(Seq(0.9 -> true, 0.8 -> true, 0.2 -> false, 0.1 -> false))) shouldBe 1.0
  }

  // The same two examples are in gnn/tests/test_metrics.py, so Scala and Python are pinned to the same answers.
  it should "give the worked example's PR-AUC, and treat ties as one threshold" in {
    Confidence.prAuc(Confidence.rank(Seq(0.9 -> true, 0.8 -> false, 0.7 -> true, 0.6 -> false))) shouldBe
      (0.5 + 0.5 * (0.5 + 2.0 / 3) / 2) +- 1e-12
    Confidence.prAuc(Confidence.rank(Seq(0.9 -> true, 0.9 -> false, 0.1 -> true))) shouldBe
      (0.25 + 0.5 * (0.5 + 2.0 / 3) / 2) +- 1e-12
  }

  it should "match Spark's evaluator when it has fewer distinct scores than bins, ties included" in {
    val random = new Random(7)
    val rows   = (1 to 2000).map { _ =>
      val positive = random.nextDouble() < 0.05
      val score    = math.round((random.nextDouble() + (if (positive) 0.4 else 0.0)) * 50) / 50.0   // many ties
      (score, positive)
    }
    val session = spark
    import session.implicits._
    val df = rows.map { case (s, p) => (s, if (p) 1 else 0) }.toDF("score", "isLaundering")

    Confidence.prAuc(Confidence.rank(rows)) shouldBe Stage1.prAuc(df) +- 1e-9
  }

  it should "put the bootstrap interval around the estimate, and narrow it with more data" in {
    val random = new Random(3)
    def sample(n: Int) = Confidence.rank((1 to n).map { _ =>
      val positive = random.nextDouble() < 0.1
      (random.nextDouble() + (if (positive) 0.5 else 0.0), positive)
    })
    val small = sample(500)
    val large = sample(20000)
    val ci    = Confidence.bootstrapPrAuc(large, resamples = 100)

    ci.low should be < Confidence.prAuc(large)
    ci.high should be > Confidence.prAuc(large)
    val smallCi = Confidence.bootstrapPrAuc(small, resamples = 100)
    (ci.high - ci.low) should be < (smallCi.high - smallCi.low)
  }

  it should "give the same bootstrap interval for the same seed" in {
    val r = Confidence.rank((1 to 300).map(i => (i.toDouble, i % 7 == 0)))
    Confidence.bootstrapPrAuc(r, resamples = 50, seed = 1) shouldBe Confidence.bootstrapPrAuc(r, resamples = 50, seed = 1)
  }

  it should "give Wilson intervals that match known values" in {
    val ci = Confidence.wilson(84, 100)   // 84 of 100 alerts were laundering
    ci.low shouldBe 0.7558 +- 1e-3
    ci.high shouldBe 0.8991 +- 1e-3
    Confidence.wilson(0, 0) shouldBe Confidence.Interval(0.0, 1.0)
    Confidence.wilson(0, 10).low shouldBe 0.0
  }

  it should "interpolate percentiles" in {
    Confidence.percentile(Vector(1.0, 2.0, 3.0, 4.0, 5.0), 0.5) shouldBe 3.0
    Confidence.percentile(Vector(0.0, 10.0), 0.25) shouldBe 2.5
  }

  behavior of "Results"

  it should "write nested results as JSON, in order, with unwritable numbers as null" in {
    val json = Results.render(ListMap(
      "name" -> "GBT \"best\"", "prAuc" -> 0.26912345678, "alerts" -> 400L, "ok" -> true,
      "missing" -> Double.NaN, "ci" -> Confidence.Interval(0.25, 0.3), "budgets" -> Seq(ListMap("perDay" -> 100)),
      "none" -> None, "empty" -> Seq.empty), 0)

    json shouldBe
      """{
        |  "name": "GBT \"best\"",
        |  "prAuc": 0.269123,
        |  "alerts": 400,
        |  "ok": true,
        |  "missing": null,
        |  "ci": {
        |    "low": 0.25,
        |    "high": 0.3
        |  },
        |  "budgets": [
        |    {
        |      "perDay": 100
        |    }
        |  ],
        |  "none": null,
        |  "empty": []
        |}""".stripMargin
  }
}
