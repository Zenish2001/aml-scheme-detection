package aml.batch

import scala.util.Random

/** How sure each reported number is (decision 60). Plain Scala, no Spark: the test-day scores fit in memory.
  *
  *  - prAuc computes the area under the precision-recall curve the way Spark's BinaryClassificationEvaluator does
  *    (one point per distinct score, starting from recall 0 at the first precision, trapezoids between points), but
  *    exactly: Spark's evaluator groups scores into 1,000 bins once there are more distinct scores than that, which
  *    on the 1.8M test-day scores moves PR-AUC by about 0.005. The two agree whenever there are fewer distinct scores.
  *  - bootstrapPrAuc resamples transactions with Poisson(1) weights, which sorts the scores only once rather than
  *    once per resample, and reports the 2.5th and 97.5th percentiles.
  *  - wilson gives the interval for a share such as precision: caught out of alerts.
  */
object Confidence {

  final case class Interval(low: Double, high: Double)

  /** Scores and labels sorted by score, highest first, ready for repeated PR-AUC calculations. */
  final case class Ranked(scores: Array[Double], positive: Array[Boolean]) {
    require(scores.length == positive.length, "one label per score")
    def size: Int = scores.length
  }

  def rank(scored: Seq[(Double, Boolean)]): Ranked = {
    val sorted = scored.sortBy { case (s, _) => -s }
    Ranked(sorted.map(_._1).toArray, sorted.map(_._2).toArray)
  }

  /** PR-AUC with every transaction counted once. */
  def prAuc(r: Ranked): Double = weightedPrAuc(r, i => 1)

  /** PR-AUC where transaction i counts weight(i) times (0 leaves it out). */
  def weightedPrAuc(r: Ranked, weight: Int => Int): Double = {
    var totalPositive = 0L
    var i = 0
    val w = new Array[Int](r.size)
    while (i < r.size) { w(i) = weight(i); if (r.positive(i)) totalPositive += w(i); i += 1 }
    if (totalPositive == 0) return Double.NaN

    var tp, fp = 0L
    var prevRecall, prevPrecision = 0.0
    var first = true
    var area  = 0.0
    i = 0
    while (i < r.size) {
      val score = r.scores(i)
      while (i < r.size && r.scores(i) == score) {   // every transaction with this score is one threshold
        if (r.positive(i)) tp += w(i) else fp += w(i)
        i += 1
      }
      if (tp + fp > 0) {
        val recall    = tp.toDouble / totalPositive
        val precision = tp.toDouble / (tp + fp)
        if (first) { prevPrecision = precision; first = false }
        area += (recall - prevRecall) * (precision + prevPrecision) / 2
        prevRecall = recall
        prevPrecision = precision
      }
    }
    area
  }

  /** A Poisson(1) draw: how many times one transaction appears in a resample of the same size. */
  private def poisson1(random: Random): Int = {
    val limit = math.exp(-1.0)
    var k = 0
    var p = random.nextDouble()
    while (p > limit) { k += 1; p *= random.nextDouble() }
    k
  }

  /** The 95% bootstrap interval of PR-AUC, from `resamples` resamples of the transactions. */
  def bootstrapPrAuc(r: Ranked, resamples: Int = 200, seed: Long = 42): Interval = {
    val random = new Random(seed)
    val values = (1 to resamples).map { _ =>
      val w = Array.fill(r.size)(poisson1(random))
      weightedPrAuc(r, i => w(i))
    }.filterNot(_.isNaN).sorted
    Interval(percentile(values, 0.025), percentile(values, 0.975))
  }

  /** The value below which `q` of the sorted values fall, interpolating between neighbours. */
  def percentile(sorted: IndexedSeq[Double], q: Double): Double = {
    require(sorted.nonEmpty, "no values")
    val pos   = q * (sorted.size - 1)
    val lower = math.floor(pos).toInt
    val upper = math.min(lower + 1, sorted.size - 1)
    sorted(lower) + (sorted(upper) - sorted(lower)) * (pos - lower)
  }

  /** The 95% Wilson interval for `successes` out of `trials`, such as laundering caught out of alerts raised. */
  def wilson(successes: Long, trials: Long, z: Double = 1.96): Interval =
    if (trials == 0) Interval(0.0, 1.0)
    else {
      val n      = trials.toDouble
      val p      = successes / n
      val centre = (p + z * z / (2 * n)) / (1 + z * z / n)
      val spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
      Interval(math.max(0.0, centre - spread), math.min(1.0, centre + spread))
    }
}
