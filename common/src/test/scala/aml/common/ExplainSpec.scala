package aml.common

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Random

class ExplainSpec extends AnyFlatSpec with Matchers {

  /** A random tree on `inputs` inputs, with consistent covers (each split's children add up to it). */
  private def randomTree(rng: Random, inputs: Int, depth: Int, cover: Double): TreeNode =
    if (depth == 0 || rng.nextDouble() < 0.2) Leaf(rng.nextGaussian(), cover)
    else {
      val share = 0.1 + 0.8 * rng.nextDouble()
      val (l, r) = (randomTree(rng, inputs, depth - 1, cover * share), randomTree(rng, inputs, depth - 1, cover * (1 - share)))
      if (rng.nextDouble() < 0.2) CategoryNode(rng.nextInt(inputs), Set(1.0), l, r, cover)
      else SplitNode(rng.nextInt(inputs), rng.nextDouble(), l, r, cover)
    }

  /** The tree's expected answer when only the inputs in `known` are known: follow the payment where the split's
    * input is known, and average the two branches by cover where it isn't (the path-dependent value function). */
  private def valueOf(node: TreeNode, x: Array[Double], known: Set[Int]): Double = node match {
    case Leaf(v, _) => v
    case n =>
      val f = n match { case SplitNode(f, _, _, _, _) => f; case CategoryNode(f, _, _, _, _) => f; case _ => -1 }
      val (l, r) = n match { case SplitNode(_, _, l, r, _) => (l, r); case CategoryNode(_, _, l, r, _) => (l, r); case _ => (n, n) }
      if (known(f)) valueOf(ScoringModel.branches(n, x)._1, x, known)
      else (l.cover * valueOf(l, x, known) + r.cover * valueOf(r, x, known)) / n.cover
  }

  /** Shapley values straight from the definition: every subset of the other inputs, weighted. */
  private def bruteForce(model: ScoringModel, x: Array[Double]): Array[Double] = {
    val n = x.length
    def fact(k: Int): Double = (1 to k).foldLeft(1.0)(_ * _)
    def v(s: Set[Int]) = model.trees.map(t => 2.0 * t.weight * valueOf(t.root, x, s)).sum
    Array.tabulate(n) { i =>
      val others = (0 until n).filter(_ != i)
      (0 to others.size).flatMap(k => others.combinations(k)).map { sub =>
        val s = sub.toSet
        fact(s.size) * fact(n - s.size - 1) / fact(n) * (v(s + i) - v(s))
      }.sum
    }
  }

  private def randomModel(seed: Int, inputs: Int = 5): ScoringModel = {
    val rng = new Random(seed)
    ScoringModel((0 until inputs - 2).map(i => s"f$i"), Seq("ACH", "Wire"),
      (1 to 4).map(_ => WeightedTree(0.1 + rng.nextDouble(), randomTree(rng, inputs, 5, 1000.0))))
  }

  behavior of "Explain"

  it should "give exactly the Shapley values, checked against every subset of the inputs" in {
    (1 to 30).foreach { seed =>
      val model = randomModel(seed)
      val rng = new Random(seed * 7)
      val x = Array.fill(5)(if (rng.nextBoolean()) 1.0 else rng.nextDouble())
      Explain(model, x).contributions.zip(bruteForce(model, x)).foreach { case (fast, exact) => fast shouldBe (exact +- 1e-9) }
    }
  }

  it should "add up exactly to the payment's log-odds, the score the model gives" in {
    (1 to 30).foreach { seed =>
      val model = randomModel(seed, inputs = 6)
      val x = Array.tabulate(6)(i => new Random(seed + i).nextDouble())
      Explain(model, x).logOdds shouldBe (2.0 * model.margin(x) +- 1e-9)
    }
  }

  it should "start from the average answer over the training payments" in {
    val tree = SplitNode(0, 0.5, Leaf(-1.0, 300), Leaf(2.0, 100), 400)
    val model = ScoringModel(Seq("a"), Nil, Seq(WeightedTree(1.0, tree)))
    val e = Explain(model, Array(0.9))
    e.baseline shouldBe (2.0 * (-1.0 * 0.75 + 2.0 * 0.25) +- 1e-12)
    e.contributions(0) shouldBe (2.0 * 2.0 - e.baseline +- 1e-12)
  }

  it should "give an input the trees never split on nothing" in {
    val model = ScoringModel(Seq("a", "b"), Nil, Seq(WeightedTree(1.0, SplitNode(0, 0.5, Leaf(-1.0, 3), Leaf(1.0, 1), 4))))
    Explain(model, Array(0.9, 123.0)).contributions(1) shouldBe 0.0
  }

  it should "refuse a model without covers, and say how to get them" in {
    val model = ScoringModel(Seq("a"), Nil, Seq(WeightedTree(1.0, SplitNode(0, 0.5, Leaf(-1.0), Leaf(1.0)))))
    model.hasCovers shouldBe false
    the[IllegalArgumentException] thrownBy Explain(model, Array(1.0)) should have message
      "requirement failed: the model has no node covers: rerun batch/runMain aml.batch.ModelExportMain"
  }

  "Explain.drivers" should "name the inputs that raised the score, in words, with the payment's values, adding up the formats" in {
    val model = ScoringModel(Seq("amountPaidUsd", "pairPayments7d"), Seq("ACH", "Wire"), Seq(
      WeightedTree(1.0, SplitNode(1, 0.5, Leaf(1.0, 10), Leaf(-1.0, 90), 100)),
      WeightedTree(1.0, CategoryNode(2, Set(1.0), Leaf(0.5, 20), Leaf(-0.5, 80), 100)),
      WeightedTree(1.0, SplitNode(0, 5000.0, Leaf(-0.2, 50), Leaf(0.2, 50), 100))))
    val ds = Explain.drivers(model, Map("amountPaidUsd" -> 100.0, "pairPayments7d" -> 0L, "format" -> "ACH"))
    ds.map(_.feature) shouldBe Seq("pairPayments7d", "format")
    ds.head.label shouldBe "earlier payments from the sender to the same receiver in the past 7 days"
    ds.head.value shouldBe "0"
    ds(1).value shouldBe "ACH"
    ds.map(_.push).foreach(_ should be > 0.0)
  }

  "ScoringModel's text" should "keep the covers, and still read a file without them" in {
    val model = randomModel(3)
    ScoringModel.fromText(ScoringModel.toText(model)) shouldBe Right(model)
    ScoringModel.fromText("numeric a\ntree 1.0\nsplit 0 0.5\nleaf -1.0\nleaf 1.0\n").map(_.hasCovers) shouldBe Right(false)
  }

  "FeatureWords" should "have words for every feature the engine computes" in {
    val p = RawPayment(1, 0, "1", "A", "2", "B", 100, "US Dollar", 100, "US Dollar", "ACH")
    // hourOfDay is computed but kept out of the model (decision 24); the other 34 are its inputs.
    val features = FeatureEngine.run(Iterator(p), Map("US Dollar" -> 1.0), Set.empty).next()._2.keySet - "hourOfDay"
    features.size shouldBe 34
    features.filterNot(FeatureWords.Labels.contains) shouldBe empty
  }
}
