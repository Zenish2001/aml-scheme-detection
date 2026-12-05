package aml.batch

import aml.common._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Part 4b.2: one more try at the rule the model misses, "New payee, over $5,000" (decision 54). The model is given
  * as many alerts as the rule raises, so what matters is recall far down the ranking, not at the top, where the
  * Stage 1 model was chosen. Four versions of the model are trained, aimed at that, and compared on the validation
  * day (Sep 6) at the rule's alert count there. Only the version chosen there is measured on the test days.
  *
  * Run it from the sbt shell, after Stage1Main:  batch/runMain aml.batch.RuleRecallMain   (about 30-40 minutes)
  * Another rule from rules/aml.rules can be named:  batch/runMain aml.batch.RuleRecallMain "Rule name"
  */
object RuleRecallMain {

  val DefaultRule = "New payee, over $5,000"

  /** A version of the model: share of normal transactions kept for training, weight of each laundering one,
    * tree depth, number of trees and step size.
    */
  final case class Variant(name: String, normalShare: Double, launderingWeight: Double, depth: Int, trees: Int, step: Double)

  val variants: Seq[Variant] = Seq(
    Variant("Stage 1 as chosen (20% normal)", 0.20, 1.0, 7, 120, 0.1),
    Variant("Every normal transaction", 1.00, 1.0, 7, 120, 0.1),
    Variant("Laundering weighted 5x", 0.20, 5.0, 7, 120, 0.1),
    Variant("Bigger: depth 8, 250 slower trees", 0.20, 1.0, 8, 250, 0.05))

  def main(args: Array[String]): Unit = {
    val ruleName = args.headOption.getOrElse(DefaultRule)
    RuleParser.parseFile(RulesMain.RulesFile) match {
      case Left(error) => println(s"\n${RulesMain.RulesFile} has a mistake, at $error")
      case Right(rules) =>
        rules.find(_.name == ruleName) match {
          case None       => println(s"\nNo rule called \"$ruleName\" in ${RulesMain.RulesFile}")
          case Some(rule) => run(rule)
        }
    }
  }

  /** The model's recall when it raises as many alerts as the rule, on one period. */
  private def atRuleVolume(scored: DataFrame, rule: Stage1.Alerts): Stage1.Alerts = Stage1.topN(scored, rule.alerts)

  private def run(rule: Rule): Unit = {
    val spark = LocalSpark.session("AML rule recall")

    try {
      val all        = Stage1.withLabel(spark.read.parquet(Stage1Main.GraphFolder)).withColumn("period", Stage1.period(col("day")))
      val train      = all.filter(col("period") === "train").cache()
      val validation = all.filter(col("period") === "validation").cache()
      val test       = all.filter(col("period") === "test").cache()
      val numeric    = Stage1.numericFeatures(includeHour = false)
      val condition  = RuleColumns.toColumn(rule.condition)

      val ruleVal  = Stage1.ofRule(validation, condition)
      val ruleTest = Stage1.ofRule(test, condition)
      println(s"\nRule: ${rule.name}  (${Rules.show(rule.condition)})")
      println(f"Validation day: ${ruleVal.alerts}%,d alerts, recall ${ruleVal.recall * 100}%.1f%%, so 2× needs ${2 * ruleVal.recall * 100}%.1f%%")
      println(f"Test days:      ${ruleTest.alerts}%,d alerts, recall ${ruleTest.recall * 100}%.1f%%, so 2× needs ${2 * ruleTest.recall * 100}%.1f%%")

      println("\nOn the validation day (Sep 6), each version given as many alerts as the rule:")
      println("%-36s %10s %8s %13s %9s %8s".format("version", "rows", "PR-AUC", "model recall", "× rule", "minutes"))
      val tried = variants.map { v =>
        val started = System.nanoTime()
        val sample  = Stage1.trainingSample(train, v.normalShare)
          .withColumn("weight", when(col("isLaundering") === 1, lit(v.launderingWeight)).otherwise(lit(1.0)))
          .cache()
        val gbt     = Stage1.gbt(v.trees, v.depth).setStepSize(v.step).setWeightCol("weight")
        val model   = Stage1.pipeline(numeric, gbt).fit(sample)
        val scored  = Stage1.score(model, validation).cache()
        val m       = atRuleVolume(scored, ruleVal)
        val minutes = (System.nanoTime() - started) / 6e10
        println("%-36s %,10d %8.4f %12.1f%% %8.2f× %8.1f".format(
          v.name, sample.count(), Stage1.prAuc(scored), m.recall * 100, m.recall / ruleVal.recall, minutes))
        sample.unpersist()
        scored.unpersist()
        (v, model, m.recall)
      }

      // Chosen on the validation day; the test days are used once, for the chosen version only
      val (chosen, model, _) = tried.maxBy(_._3)
      val scoredTest = Stage1.score(model, test).cache()
      val m          = atRuleVolume(scoredTest, ruleTest)
      val times      = m.recall / ruleTest.recall
      println(s"\nChosen on the validation day: ${chosen.name}")
      println(f"On the test days (Sep 7-10), at the rule's ${ruleTest.alerts}%,d alerts: model recall ${m.recall * 100}%.1f%% " +
        f"against the rule's ${ruleTest.recall * 100}%.1f%%, so ${times}%.2f×: " + (if (times >= 2) "2× met" else "2× not met"))

      // What the model still misses at that volume, to say why
      val cutoff = scoredTest.orderBy(desc("score")).limit(ruleTest.alerts.toInt).agg(min("score")).first().getDouble(0)
      val missed = scoredTest.filter(col("isLaundering") === 1 && col("score") < cutoff).cache()
      val n      = missed.count()
      if (n > 0) {
        def share(c: org.apache.spark.sql.Column): Double = missed.filter(c).count().toDouble / n * 100
        println(f"\nThe $n%,d laundering payments the model still misses at that volume:")
        println(f"  to a payee paid in the 7 days before:  ${share(col("pairPayments7d") > 0)}%5.1f%%")
        println(f"  $$5,000 or less:                        ${share(col("amountPaidUsd") <= 5000)}%5.1f%%")
        println(f"  caught by the rule:                     ${share(condition)}%5.1f%%")
        println("  by scheme:")
        missed.groupBy("scheme").count().orderBy(desc("count")).collect().foreach { r =>
          val scheme = Option(r.getString(0)).filter(_.nonEmpty).getOrElse("(none)")
          println(f"    $scheme%-20s ${r.getLong(1)}%,6d")
        }
      }
    } finally spark.stop()
  }
}
