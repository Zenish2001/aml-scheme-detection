package aml.common

/** How much each input pushed one payment's score up or down: exact Shapley values for the trees (TreeSHAP, the
  * path-dependent algorithm of Lundberg et al., 2018), on the model's log-odds scale. They add up exactly:
  * `baseline + contributions.sum` is the payment's log-odds, where `baseline` is the average over the training
  * payments the trees saw. A missing input is averaged over the training payments that reached each split, so the
  * model needs node covers (ScoringModel.hasCovers; ModelExportMain writes them).
  */
final case class Explanation(baseline: Double, contributions: Array[Double]) {
  def logOdds: Double = baseline + contributions.sum
}

/** One input's share of an explanation, in words. `push` is in log-odds; positive raised the score. */
final case class Driver(feature: String, label: String, value: String, push: Double)

object Explain {

  /** Log-odds = 2 × the trees' margin, as ScoringModel.score's sigmoid uses. */
  private val Scale = 2.0

  def apply(model: ScoringModel, x: Array[Double]): Explanation = {
    require(model.hasCovers, "the model has no node covers: rerun batch/runMain aml.batch.ModelExportMain")
    val phi = new Array[Double](x.length)
    var baseline = 0.0
    model.trees.foreach { t =>
      val w = Scale * t.weight
      baseline += w * expected(t.root)
      tree(t.root, x, phi, w)
    }
    Explanation(baseline, phi)
  }

  /** The tree's average answer over the training payments, weighted by how many reached each leaf. */
  def expected(node: TreeNode): Double = node match {
    case Leaf(v, _) => v
    case n =>
      val (l, r) = children(n)
      (l.cover * expected(l) + r.cover * expected(r)) / n.cover
  }

  private def children(n: TreeNode): (TreeNode, TreeNode) = n match {
    case SplitNode(_, _, l, r, _)    => (l, r)
    case CategoryNode(_, _, l, r, _) => (l, r)
    case leaf: Leaf                  => (leaf, leaf)
  }

  private def featureOf(n: TreeNode): Int = n match {
    case SplitNode(f, _, _, _, _)    => f
    case CategoryNode(f, _, _, _, _) => f
    case _: Leaf                     => -1
  }

  /** The path from the root: which features it splits on, and for each, the fraction of the path's payments that
    * go on without it (zero) and whether this payment does (one), with the permutation weights. */
  private final class Path(size: Int) {
    val feature = new Array[Int](size)
    val zero    = new Array[Double](size)
    val one     = new Array[Double](size)
    val weight  = new Array[Double](size)
    def copyFrom(p: Path, n: Int): Unit = {
      System.arraycopy(p.feature, 0, feature, 0, n); System.arraycopy(p.zero, 0, zero, 0, n)
      System.arraycopy(p.one, 0, one, 0, n); System.arraycopy(p.weight, 0, weight, 0, n)
    }
  }

  private def depthOf(n: TreeNode): Int = n match {
    case _: Leaf => 0
    case _       => val (l, r) = children(n); 1 + math.max(depthOf(l), depthOf(r))
  }

  private def tree(root: TreeNode, x: Array[Double], phi: Array[Double], scale: Double): Unit = {
    val size = depthOf(root) + 2
    recurse(root, x, phi, scale, new Path(size), size, 0, 1.0, 1.0, -1)
  }

  private def extend(p: Path, d: Int, zero: Double, one: Double, feature: Int): Unit = {
    p.feature(d) = feature; p.zero(d) = zero; p.one(d) = one
    p.weight(d) = if (d == 0) 1.0 else 0.0
    var i = d - 1
    while (i >= 0) {
      p.weight(i + 1) += one * p.weight(i) * (i + 1) / (d + 1)
      p.weight(i) = zero * p.weight(i) * (d - i) / (d + 1)
      i -= 1
    }
  }

  private def unwind(p: Path, d: Int, at: Int): Unit = {
    val one = p.one(at); val zero = p.zero(at)
    var next = p.weight(d)
    var i = d - 1
    while (i >= 0) {
      if (one != 0) {
        val tmp = p.weight(i)
        p.weight(i) = next * (d + 1) / ((i + 1) * one)
        next = tmp - p.weight(i) * zero * (d - i) / (d + 1)
      } else p.weight(i) = p.weight(i) * (d + 1) / (zero * (d - i))
      i -= 1
    }
    var j = at
    while (j < d) {
      p.feature(j) = p.feature(j + 1); p.zero(j) = p.zero(j + 1); p.one(j) = p.one(j + 1)
      j += 1
    }
  }

  private def unwoundSum(p: Path, d: Int, at: Int): Double = {
    val one = p.one(at); val zero = p.zero(at)
    var next = p.weight(d)
    var total = 0.0
    var i = d - 1
    while (i >= 0) {
      if (one != 0) {
        val tmp = next * (d + 1) / ((i + 1) * one)
        total += tmp
        next = p.weight(i) - tmp * zero * (d - i) / (d + 1)
      } else total += p.weight(i) / zero * (d + 1) / (d - i)
      i -= 1
    }
    total
  }

  private def recurse(node: TreeNode, x: Array[Double], phi: Array[Double], scale: Double, parent: Path, size: Int,
                      depth: Int, zero: Double, one: Double, feature: Int): Unit = {
    val p = new Path(size)
    p.copyFrom(parent, depth)
    extend(p, depth, zero, one, feature)
    node match {
      case Leaf(value, _) =>
        var i = 1
        while (i <= depth) {
          phi(p.feature(i)) += scale * unwoundSum(p, depth, i) * (p.one(i) - p.zero(i)) * value
          i += 1
        }
      case _ =>
        val (hot, cold) = ScoringModel.branches(node, x)
        val f = featureOf(node)
        var d = depth
        var inZero, inOne = 1.0
        val seen = (0 to d).find(k => p.feature(k) == f)
        seen.foreach { k =>
          inZero = p.zero(k); inOne = p.one(k)
          unwind(p, d, k)
          d -= 1
        }
        recurse(hot, x, phi, scale, p, size, d + 1, hot.cover / node.cover * inZero, inOne, f)
        recurse(cold, x, phi, scale, p, size, d + 1, cold.cover / node.cover * inZero, 0.0, f)
    }
  }

  /** The inputs that pushed this payment's score up most, in words, strongest first. The payment format's one-hot
    * inputs are added together into one, `format`. */
  def drivers(model: ScoringModel, row: Map[String, Any], top: Int = 3): Seq[Driver] = {
    val x = model.vector(row)
    val e = apply(model, x)
    val n = model.numeric.size
    val byFeature = model.numeric.indices.map(i => model.numeric(i) -> e.contributions(i)) :+
      ("format" -> e.contributions.drop(n).sum)
    byFeature.filter(_._2 > 0).sortBy(-_._2).take(top).map { case (f, push) =>
      Driver(f, FeatureWords.label(f), FeatureWords.value(f, row), push)
    }
  }
}

/** The model's inputs in plain words, and each payment's value written for people. Each label is a fixed phrase,
  * so a narrative that names one can be checked against the case (SarCheck). */
object FeatureWords {

  val Labels: Map[String, String] = Map(
    "senderSent24hCount"        -> "how many payments the sender made in the past 24 hours",
    "senderSent24hUsd"          -> "how much the sender paid out in the past 24 hours",
    "senderSent24hMaxUsd"       -> "the sender's largest payment in the past 24 hours",
    "senderSent24hParties"      -> "how many different accounts the sender paid in the past 24 hours",
    "senderRecv24hCount"        -> "how many payments the sender received in the past 24 hours",
    "senderRecv24hUsd"          -> "how much the sender received in the past 24 hours",
    "senderRecv24hMaxUsd"       -> "the largest payment the sender received in the past 24 hours",
    "senderRecv24hParties"      -> "how many different accounts paid the sender in the past 24 hours",
    "senderCurrencies24h"       -> "how many currencies the sender used in the past 24 hours",
    "senderFormats24h"          -> "how many payment methods the sender used in the past 24 hours",
    "receiverSent24hCount"      -> "how many payments the receiver made in the past 24 hours",
    "receiverSent24hUsd"        -> "how much the receiver paid out in the past 24 hours",
    "receiverSent24hMaxUsd"     -> "the receiver's largest payment in the past 24 hours",
    "receiverSent24hParties"    -> "how many different accounts the receiver paid in the past 24 hours",
    "receiverRecv24hCount"      -> "how many payments the receiver received in the past 24 hours",
    "receiverRecv24hUsd"        -> "how much the receiver received in the past 24 hours",
    "receiverRecv24hMaxUsd"     -> "the largest payment the receiver received in the past 24 hours",
    "receiverRecv24hParties"    -> "how many different accounts paid the receiver in the past 24 hours",
    "receiverCurrencies24h"     -> "how many currencies the receiver used in the past 24 hours",
    "receiverFormats24h"        -> "how many payment methods the receiver used in the past 24 hours",
    "isCrossCurrency"           -> "whether the payment changed currency",
    "isSelfTransfer"            -> "whether the sender paid itself",
    "isSameBank"                -> "whether both accounts are at the same bank",
    "isJustUnder10k"            -> "whether the amount was just under $10,000",
    "pairPayments7d"            -> "earlier payments from the sender to the same receiver in the past 7 days",
    "senderMinutesSinceReceived"-> "how soon the sender paid out after last receiving money",
    "senderPassThrough24h"      -> "how much of what the sender received in the past 24 hours it passed on",
    "amountVsSenderAverage24h"  -> "the payment's size against the sender's usual payment",
    "reciprocal7d"              -> "payments from the receiver back to the sender in the past 7 days",
    "cyclePaths7d"              -> "loops the payment closes in the past 7 days",
    "scatterGatherPaths7d"      -> "other go-betweens from the same source to the receiver in the past 7 days",
    "isBitcoin"                 -> "whether the payment was in Bitcoin",
    "senderRecvOtherRail24h"    -> "payments the sender received on the other rail (Bitcoin or bank) in the past 24 hours",
    "amountPaidUsd"             -> "the payment's amount",
    "format"                    -> "the payment method")

  def label(feature: String): String = Labels.getOrElse(feature, feature)

  private def num(row: Map[String, Any], f: String): Option[Double] =
    row.get(f).collect { case n: java.lang.Number => n.doubleValue }

  private def money(x: Double) = "$%,.0f".formatLocal(java.util.Locale.US, x)
  private def count(x: Double) = "%,.0f".formatLocal(java.util.Locale.US, x)

  /** The payment's value of the feature, in words. */
  def value(feature: String, row: Map[String, Any]): String = feature match {
    case "format" => row.get("format").map(String.valueOf).getOrElse("unknown")
    case f if f.startsWith("is") => num(row, f).map(v => if (v > 0) "yes" else "no").getOrElse("unknown")
    case f if f.endsWith("Usd") => num(row, f).map(money).getOrElse("unknown")
    case "senderMinutesSinceReceived" => num(row, feature).map(v => if (v >= 10080) "over a week, or never" else s"${count(v)} minutes").getOrElse("unknown")
    case "amountVsSenderAverage24h" => num(row, feature).map(v => if (v < 0) "no earlier payments" else "%.1f times".formatLocal(java.util.Locale.US, v)).getOrElse("unknown")
    case "senderPassThrough24h" => num(row, feature).map(v => if (v < 0) "nothing received" else "%.0f%%".formatLocal(java.util.Locale.US, v * 100)).getOrElse("unknown")
    case f => num(row, f).map(count).getOrElse("unknown")
  }
}
