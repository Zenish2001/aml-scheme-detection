package aml.monitor

import aml.common.{RuleParser, ScoringModel}
import java.io.{File, PrintWriter}
import java.time.{Instant, LocalDate}
import java.util.Locale
import scala.io.{Source => FileSource}
import scala.util.Using

/** Plants one error of each kind into a narrative (a kind's first word is the check that should catch it) that passes, to measure what the checker catches. */
object SarEval {

  def plant(f: SarFacts, text: String): Seq[(String, String)] = {
    val lastDay   = f.dates.toSeq.sorted.lastOption.map(LocalDate.parse).getOrElse(LocalDate.of(2022, 9, 1))
    val otherDay  = Iterator.iterate(lastDay.plusDays(1))(_.plusDays(1)).map(_.toString).find(d => !f.dates(d)).get
    val otherTime = Iterator.from(0).map(m => "%02d:%02d".format(13 + m / 60, 37 + m % 23)).find(t => !f.times(t)).get
    val method    = SarCheck.Methods.map(_._1).find(m => !f.formats(m)).getOrElse("Wire")
    val total     = Sar.money(f.summary.totalUsd)
    val tooMany   = Iterator.from(f.accounts.size + 5).find(n => !f.reasonNumbers(n.toDouble)).get   // a reason may quote a count
    val driver    = SarCheck.DriverPhrases.find(d => !f.drivers(d) && !text.toLowerCase(Locale.ROOT).contains(d.toLowerCase(Locale.ROOT))).get
    Seq(
      "amount"    -> (if (text.contains(total)) text.replace(total, Sar.money(f.summary.totalUsd * 1.37 + 1000)) else text + s" One payment was for ${Sar.money(f.summary.totalUsd * 1.37 + 1000)}."),
      "account"   -> (text + " Account 0999|DEADBEEF0 also received funds."),
      "bank"      -> (text + " The money also passed through bank 99999."),
      "date"      -> (text + s" A further payment was made on $otherDay."),
      "date in words" -> (text + s" Another payment followed on ${java.time.format.DateTimeFormatter.ofPattern("MMMM d, yyyy", Locale.US).format(LocalDate.parse(otherDay))}."),
      "time"      -> (text + s" One payment was made at $otherTime."),
      "count"     -> (text + s" The money moved through $tooMany accounts."),
      "method"    -> (text + s" One payment was sent by $method."),
      "overclaim" -> (text + " This proves the money was laundered."),
      "driver"    -> (text + s" What raised the model's scores most included $driver."))
  }
}

/** Part 8e: SAR narratives from a local model, measured. Replays the test days through the live monitor's model,
  * groups the alerts into cases, and for every case:
  *   1. checks the template narrative against the case's facts (it should always pass);
  *   2. plants one error of each kind into it, and counts how many the checker catches;
  *   3. asks the local model (Ollama, if it's running) for a narrative, and counts how many pass every check.
  * Writes it all to results/sar.json. Free: the model runs on this machine, and without it steps 1 and 2 still run.
  *
  *   monitor/runMain aml.monitor.SarEvalMain                 (every case of HI-Small's test days)
  *   monitor/runMain aml.monitor.SarEvalMain 20              (the 20 largest cases only)
  *   monitor/runMain aml.monitor.SarEvalMain --replay data/replay/LI-Small --sample 100 --out results/sar-heldout.json
  *                                                           (decision 63: 100 cases drawn at random, with seed
  *                                                            HeldOutSeed, from data the prompt was never tuned on)
  * The model is AML_SAR_MODEL (default qwen2.5:7b), served at AML_OLLAMA_URL (default http://127.0.0.1:11434).
  */
object SarEvalMain {

  val Out         = "results/sar.json"
  val HeldOutSeed = 63L   // fixed before the held-out run, like the sample size

  /** Where to read, which cases, and where to write. */
  final case class Options(replay: String = LiveMonitor.DefaultReplay, limit: Option[Int] = None,
                           sample: Option[Int] = None, out: String = Out)

  def options(args: List[String], o: Options = Options()): Either[String, Options] = args match {
    case Nil                                => Right(o)
    case "--replay" :: path :: rest         => options(rest, o.copy(replay = path))
    case "--out" :: path :: rest            => options(rest, o.copy(out = path))
    case "--sample" :: n :: rest if n.toIntOption.exists(_ > 0) => options(rest, o.copy(sample = n.toIntOption))
    case n :: rest if n.toIntOption.exists(_ > 0)               => options(rest, o.copy(limit = n.toIntOption))
    case other :: _                         => Left(s"didn't understand '$other'")
  }

  /** `n` cases drawn at random with a fixed seed, kept in case order; every case if there are fewer. */
  def sample[A](all: Seq[A], n: Int, seed: Long = HeldOutSeed): Seq[A] =
    if (all.size <= n) all
    else new scala.util.Random(seed).shuffle(all.indices.toVector).take(n).sorted.map(all)

  /** A short fingerprint of the prompt's rules, so two runs can show they used the same prompt. */
  def fingerprint(s: String): String =
    java.security.MessageDigest.getInstance("SHA-256").digest(s.getBytes("UTF-8")).take(6).map("%02x".format(_)).mkString

  def main(args: Array[String]): Unit = {
    val opts = options(args.toList) match {
      case Right(o) => o
      case Left(e)  => println(s"\n$e. Use: SarEvalMain [N] [--replay folder] [--sample N] [--out file]"); return
    }
    val loaded = for {
      model    <- ScoringModel.load(LiveMonitor.TreesFile).left.map(e => s"${LiveMonitor.TreesFile}: $e (run ModelExportMain first)")
      settings <- MonitorSettings.load(LiveMonitor.SettingsFile).left.map(e => s"${LiveMonitor.SettingsFile}: $e (run ReplayExportMain first)")
      reasons  <- RuleParser.parseFile(LiveMonitor.ReasonsFile).left.map(e => s"${LiveMonitor.ReasonsFile}: $e")
    } yield Assessor(model, settings, reasons)

    loaded match {
      case Left(error)     => println(s"\nCan't start: $error")
      case Right(assessor) => run(assessor, opts)
    }
  }

  private def q(s: String) = Dashboard.quote(s)
  private def num(x: Double) = if (x.isNaN || x.isInfinite) "null" else "%.4f".formatLocal(Locale.US, x).reverse.dropWhile(_ == '0').dropWhile(_ == '.').reverse
  private def pct(a: Int, b: Int) = if (b == 0) Double.NaN else a * 100.0 / b
  private def percentile(xs: Seq[Double], p: Double) = {
    val s = xs.sorted
    if (s.isEmpty) Double.NaN else s(math.min(s.size - 1, (p * s.size).toInt))
  }

  private def run(assessor: Assessor, opts: Options): Unit = {
    val file = Replay.file(opts.replay)
    println(s"\nReplaying $file to find the cases")
    val alerts = Using.resource(FileSource.fromFile(file, "UTF-8")) { src =>
      val lines = src.getLines()
      val parse = Replay.parser(lines.next())
      lines.map(l => assessor.assess(parse(l))).filter(_.isAlert).toVector
    }
    val all   = CaseKeeper.summarize(alerts).cases
    // Which inputs most often raised an alert's score most, for laundering and normal alerts apart
    def leading(ds: Seq[Decision]) = ds.flatMap(_.drivers.headOption.map(_.label)).groupBy(identity).toSeq
      .map { case (l, xs) => l -> xs.size }.sortBy { case (l, n) => (-n, l) }.take(5)
    val leadJson = Seq("laundering" -> alerts.filter(_.payment.isLaundering), "normal" -> alerts.filterNot(_.payment.isLaundering)).map { case (k, ds) =>
      s"${q(k)}: ${leading(ds).map { case (l, n) => s"""{"label":${q(l)},"alerts":$n}""" }.mkString("[", ",", "]")}"
    }.mkString("{", ", ", "}")
    val cases = opts.sample.fold(opts.limit.fold(all)(all.take))(n => sample(all, n))
    println(f"${alerts.size}%,d alerts in ${all.size}%,d cases; drafting ${cases.size}%,d")
    val facts = cases.map(SarFacts.of)

    // 1 and 2: the template, and the checker against planted errors
    val templateFails = facts.filter(f => SarCheck.check(f.summary.narrative, f).nonEmpty)
    templateFails.take(3).foreach(f => println(s"  template failed for case ${f.summary.caseId}: ${SarCheck.check(f.summary.narrative, f).map(_.detail).mkString("; ")}"))
    val planted = facts.flatMap(f => SarEval.plant(f, f.summary.narrative).map { case (kind, text) =>
      kind -> SarCheck.check(text, f).exists(_.kind == kind.takeWhile(_ != ' '))
    })
    val plantedByKind = planted.groupBy(_._1).toSeq.sortBy(_._1).map { case (k, xs) => (k, xs.count(_._2), xs.size) }
    println(f"Template narratives passing every check: ${facts.size - templateFails.size}%d of ${facts.size}%d")
    println(f"Planted errors caught: ${planted.count(_._2)}%d of ${planted.size}%d")

    // 3: the local model
    val drafter = OllamaDrafter.fromEnv()
    val probe   = drafter.draft("Reply with the single word: ready", "Are you there?")
    val drafts: Seq[(SarFacts, SarDraft)] = probe match {
      case Left(error) =>
        println(s"\nNo local model: $error. Skipping the model's drafts.")
        Nil
      case Right(_) =>
        println(s"\nDrafting with ${drafter.name}:")
        facts.zipWithIndex.map { case (f, i) =>
          val d = SarWriter.write(f, Some(drafter))
          val verdict = if (d.fromModel) "passed" else if (d.problems.nonEmpty) s"failed: ${d.problems.map(_.detail).mkString("; ")}" else d.note.getOrElse("")
          println(f"  ${i + 1}%3d/${facts.size}%d case ${f.summary.caseId}%3d (${f.summary.payments}%3d payments) ${d.millis / 1000.0}%5.1f s  $verdict")
          f -> d
        }
    }
    val answered = drafts.filter { case (_, d) => d.fromModel || d.rejected.nonEmpty }
    val passed   = answered.count(_._2.fromModel)
    val failures = answered.flatMap(_._2.problems.map(_.kind)).groupBy(identity).toSeq.map { case (k, xs) => k -> xs.size }.sortBy(-_._2)
    val seconds  = answered.map(_._2.millis / 1000.0)
    val words    = answered.filter(_._2.fromModel).map(_._2.text.split("\\s+").length.toDouble)
    if (drafts.nonEmpty)
      println(f"\nThe model's drafts passing every check: $passed%d of ${answered.size}%d (${pct(passed, answered.size)}%.0f%%); " +
        f"median ${percentile(seconds, 0.5)}%.1f s a draft")

    // results/sar.json
    val modelJson =
      if (drafts.isEmpty) s"""{"name":${q(drafter.name)},"available":false,"why":${q(probe.left.getOrElse(""))}}"""
      else {
        val examples = drafts.collect { case (f, d) if d.fromModel => f -> d }.take(3).map { case (f, d) =>
          s"""{"case":${f.summary.caseId},"scheme":${q(f.summary.scheme)},"payments":${f.summary.payments},"narrative":${q(d.text)}}"""
        }.mkString("[", ",", "]")
        val rejected = drafts.collect { case (f, d) if d.rejected.nonEmpty => f -> d }.take(3).map { case (f, d) =>
          s"""{"case":${f.summary.caseId},"narrative":${q(d.rejected.get)},"problems":${d.problems.map(p => q(p.detail)).mkString("[", ",", "]")}}"""
        }.mkString("[", ",", "]")
        s"""{"name":${q(drafter.name)},"available":true,"settings":{"temperature":0,"seed":42},""" +
          s""""drafted":${answered.size},"passedEveryCheck":$passed,"passRate":${num(pct(passed, answered.size) / 100)},""" +
          s""""unanswered":${drafts.size - answered.size},""" +
          s""""failedChecks":${failures.map { case (k, n) => s"${q(k)}:$n" }.mkString("{", ",", "}")},""" +
          s""""secondsPerDraft":{"median":${num(percentile(seconds, 0.5))},"p95":${num(percentile(seconds, 0.95))}},""" +
          s""""wordsMedian":${num(percentile(words, 0.5))},"examples":$examples,"rejectedExamples":$rejected}"""
      }
    val json =
      s"""{
         |  "run": {"finishedAt": ${q(Instant.now().toString)}, "replay": ${q(opts.replay)}, "selection": ${q(opts.sample.fold(opts.limit.fold("every case")(n => s"the $n largest cases"))(n => s"$n cases at random, seed $HeldOutSeed"))}, "promptFingerprint": ${q(fingerprint(SarPrompt.System))}},
         |  "cases": {"all": ${all.size}, "drafted": ${cases.size}, "alerts": ${alerts.size}},
         |  "checks": ${q("every account, bank, amount, date, time, count, payment method and model driver must be in the case; the total and the dates must be given; no claims of proof; plain paragraphs of 25 to 400 words")},
         |  "explained": ${q(if (assessor.explains) "every alert, with the inputs that raised its score most (decision 64)" else "no: the model file has no node covers")},
         |  "topDriverOfAlerts": $leadJson,
         |  "template": {"passedEveryCheck": ${facts.size - templateFails.size}, "of": ${facts.size}},
         |  "plantedErrors": {"caught": ${planted.count(_._2)}, "of": ${planted.size}, "byKind": ${plantedByKind.map { case (k, c, n) => s"""${q(k)}: {"caught": $c, "of": $n}""" }.mkString("{", ", ", "}")}},
         |  "model": $modelJson
         |}
         |""".stripMargin
    Option(new File(opts.out).getParentFile).foreach(_.mkdirs())
    Using.resource(new PrintWriter(opts.out, "UTF-8"))(_.print(json))
    println(s"\nSaved ${opts.out}")
  }
}
