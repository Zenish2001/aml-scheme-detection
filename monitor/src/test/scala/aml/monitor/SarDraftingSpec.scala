package aml.monitor

import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicReference
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SarDraftingSpec extends AnyFlatSpec with Matchers {

  private def alert(id: Long, to: String, amount: Double, format: String, real: Boolean, reasons: Seq[(String, Double)]) =
    Decision(LivePayment(id, id, s"2022-09-07 00:0$id", "001|A1", to, format, isLaundering = real, scheme = None,
      features = Map("amountPaidUsd" -> amount)), score = 0.99, isAlert = true, reasons = reasons, nanos = 0)

  private val c = CaseKeeper.LiveCase(1, "FAN-OUT", "one account paid 3 others", Seq(
    alert(1, "002|B1", 1000, "ACH", real = true, Seq("New payee" -> 1.7)),
    alert(2, "003|C1", 2500, "ACH", real = false, Seq("The receiver took money from 9 accounts in the past day" -> 3.1)),
    alert(3, "002|B2", 500, "Cheque", real = true, Nil)))
  private val facts = SarFacts.of(c)

  private val good =
    "Between 2022-09-07 00:01 and 2022-09-07 00:03, account 001|A1 at bank 001 sent three payments totalling $4,000 to " +
      "three accounts at two other banks: $1,000 and $2,500 by ACH to 002|B1 and 003|C1, and $500 by cheque to 002|B2. " +
      "The activity appears consistent with a fan-out, in which one account spreads money across several others. " +
      "The payments were flagged because two went to new payees and one receiver took money from 9 accounts in the past day. " +
      "The analyst should review the accounts' history before deciding whether a report is warranted."

  private final class Fixed(reply: Either[String, String]) extends Drafter {
    val seen = new AtomicReference[String]("")
    def name = "fixed"
    def draft(system: String, user: String) = { seen.set(system + "\n" + user); reply }
  }

  "SarCheck" should "pass a narrative whose every fact is in the case" in {
    SarCheck.check(good, facts) shouldBe empty
  }

  it should "pass the template narrative of the case" in {
    SarCheck.check(facts.summary.narrative, facts) shouldBe empty
  }

  it should "catch an account, bank, amount, date, time or payment method that isn't in the case" in {
    def kinds(text: String) = SarCheck.check(text, facts).map(_.kind)
    kinds(good.replace("003|C1", "009|Z9")) should contain("account")
    kinds(good.replace("bank 001", "bank 007")) should contain("bank")
    kinds(good.replace("$2,500", "$25,000")) should contain("amount")
    kinds(good.replace("and 2022-09-07 00:03", "and 2022-09-08 00:03")) should contain("date")
    kinds(good.replace("00:03", "04:30")) should contain("time")
    kinds(good.replace("by cheque", "by wire")) should contain("method")
  }

  it should "check dates written in words, as well as 2022-09-07" in {
    val inWords = good.replace("Between 2022-09-07 00:01 and 2022-09-07 00:03, ", "On September 7, 2022, ")
    SarCheck.check(inWords, facts) shouldBe empty
    SarCheck.check(good.replace("Between 2022-09-07 00:01 and 2022-09-07 00:03, ", "On 7 Sep, "), facts) shouldBe empty
    SarCheck.check(inWords.replace("September 7, 2022", "September 9, 2022"), facts).map(_.kind) should contain("date")
    SarCheck.check(inWords.replace("September 7, 2022", "Sept 7, 2021"), facts).map(_.kind) should contain("date")
    SarCheck.check(good + " The bank may 5 times review it.", facts).map(_.kind) should not contain "date"
  }

  it should "catch counts larger than the case, unless a reason gives them" in {
    SarCheck.check(good.replace("three accounts at two", "seven accounts at two"), facts).map(_.kind) should contain("count")
    SarCheck.check(good, facts).map(_.kind) should not contain "count"   // "9 accounts" comes from a reason
    SarCheck.check(good + " One went from 070|100428780 to account 002|B2.", facts).map(_.kind) should not contain "count"   // an all-digit account ID
  }

  it should "accept a rounded amount only within its rounding" in {
    def amountProblems(text: String) = SarCheck.check(text, facts).count(_.kind == "amount")
    amountProblems(good.replace("$4,000", "$4.0 thousand")) shouldBe 0
    amountProblems(good.replace("$4,000", "$4.2 thousand")) shouldBe 1
  }

  it should "insist on the total and the dates, and refuse claims of proof and markdown" in {
    def kinds(text: String) = SarCheck.check(text, facts).map(_.kind)
    kinds(good.replace("totalling $4,000 ", "")) should contain("missing total")
    kinds(good.replace("Between 2022-09-07 00:01 and 2022-09-07 00:03, ", "")) should contain("missing dates")
    kinds(good + " This proves the money was laundered.") should contain("overclaim")
    kinds(good + " No laundering is proven or certain.") should not contain "overclaim"
    kinds(good + " The pattern doesn't prove anything; it is certainly worth review.") should contain("overclaim")
    kinds("**Narrative**\n" + good) should contain("format")
    kinds("Account 001|A1 sent $4,000 on 2022-09-07.") should contain("length")
  }

  "SarEval.plant" should "plant errors of every kind, each of which the checker catches" in {
    val planted = SarEval.plant(facts, good)
    planted.map(_._1).toSet shouldBe Set("amount", "account", "bank", "date", "date in words", "time", "count", "method", "overclaim", "driver")
    planted.foreach { case (kind, text) => SarCheck.check(text, facts).map(_.kind) should contain(kind.takeWhile(_ != ' ')) }
  }

  "SarPrompt" should "give the model the facts but never the labels or scores" in {
    val prompt = SarPrompt.user(facts)
    prompt should include("2022-09-07 00:02 UTC: 001|A1 paid 003|C1 $2,500 by ACH")
    prompt should include("$4,000 in all")
    prompt should include("001|A1 sent $4,000 in 3 payments")
    prompt.toLowerCase should not include "launder"
    prompt should not include "0.99"
  }

  "SarWriter" should "keep a model's draft that passes every check" in {
    val d = SarWriter.write(facts, Some(new Fixed(Right("<think>let me see</think>\nNarrative: " + good))))
    (d.source, d.text, d.problems) shouldBe ((SarWriter.FromModel, good, Nil))
  }

  it should "fall back to the template when the draft fails a check, and keep the rejected draft" in {
    val wrong = good.replace("$2,500", "$3,500")
    val d     = SarWriter.write(facts, Some(new Fixed(Right(wrong))))
    d.source shouldBe SarWriter.FromTemplate
    d.text shouldBe facts.summary.narrative
    d.problems.map(_.kind) shouldBe Seq("amount")
    d.rejected shouldBe Some(wrong)
  }

  it should "fall back to the template, with a note, when the model isn't there" in {
    val d = SarWriter.write(facts, Some(new Fixed(Left("Ollama isn't running"))))
    d.source shouldBe SarWriter.FromTemplate
    d.note.get should include("Ollama isn't running")
    SarWriter.write(facts, None).note shouldBe None
  }

  "OllamaDrafter" should "send the prompt to Ollama's chat API and read the reply" in {
    val body   = new AtomicReference[String]("")
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/chat", ex => {
      body.set(new String(ex.getRequestBody.readAllBytes(), UTF_8))
      val reply = """{"model":"m","message":{"role":"assistant","content":"A draft – with \"quotes\"."},"done":true}""".getBytes(UTF_8)
      ex.sendResponseHeaders(200, reply.length)
      ex.getResponseBody.write(reply)
      ex.close()
    })
    server.start()
    try {
      val d = new OllamaDrafter("m", s"http://127.0.0.1:${server.getAddress.getPort}")
      d.draft("sys", "facts") shouldBe Right("A draft – with \"quotes\".")
      val sent = Json.parse(body.get).toOption.get
      Json.field(sent, "model") shouldBe Some("m")
      Json.field(sent, "stream") shouldBe Some(false)
      Json.field(sent, "options", "temperature") shouldBe Some(0.0)
    } finally server.stop(0)
  }

  it should "say what to do when Ollama isn't running or the model isn't pulled" in {
    new OllamaDrafter("m", "http://127.0.0.1:1").draft("s", "u").left.toOption.get should include("isn't running")
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/chat", ex => {
      val reply = """{"error":"model 'm' not found"}""".getBytes(UTF_8)
      ex.sendResponseHeaders(404, reply.length); ex.getResponseBody.write(reply); ex.close()
    })
    server.start()
    try new OllamaDrafter("m", s"http://127.0.0.1:${server.getAddress.getPort}").draft("s", "u").left.toOption.get should include("ollama pull m")
    finally server.stop(0)
  }

  "Json.parse" should "read objects, arrays, strings with escapes, numbers, booleans and null" in {
    Json.parse("""{"a":[1,-2.5e1,true,false,null],"b":{"c":"x\nyé"}}""") shouldBe
      Right(Map("a" -> Vector(1.0, -25.0, true, false, None), "b" -> Map("c" -> "x\nyé")))
    Json.parse("""{"a":1""").isLeft shouldBe true
    Json.parse("""[1] x""").isLeft shouldBe true
  }

  "SarEvalMain's options" should "read a held-out run and refuse what they don't know" in {
    SarEvalMain.options(List("--replay", "data/replay/LI-Small", "--sample", "100", "--out", "r.json")) shouldBe
      Right(SarEvalMain.Options("data/replay/LI-Small", None, Some(100), "r.json"))
    SarEvalMain.options(List("20")) shouldBe Right(SarEvalMain.Options(limit = Some(20)))
    SarEvalMain.options(List("--sample", "0")).isLeft shouldBe true
    SarEvalMain.options(List("--bogus")).isLeft shouldBe true
  }

  "The held-out sample" should "be fixed by its seed, in case order, and take everything when there are few" in {
    val all = 1 to 500
    val s = SarEvalMain.sample(all, 100)
    s shouldBe SarEvalMain.sample(all, 100)
    s.size shouldBe 100
    s shouldBe s.sorted
    s.distinct.size shouldBe 100
    SarEvalMain.sample(1 to 7, 100) shouldBe (1 to 7)
  }

  "Model drivers" should "add up across a case, reach the prompt and the template, and be checked in a narrative" in {
    import aml.common.{Driver, FeatureWords}
    def d(f: String, push: Double) = Driver(f, FeatureWords.label(f), "x", push)
    val explained = c.copy(alerts = Seq(
      c.alerts(0).copy(drivers = Seq(d("pairPayments7d", 2.0), d("receiverRecv24hParties", 1.0))),
      c.alerts(1).copy(drivers = Seq(d("receiverRecv24hParties", 3.0))),
      c.alerts(2).copy(drivers = Seq(d("pairPayments7d", 0.5)))))
    val f = SarFacts.of(explained)
    f.summary.drivers shouldBe Seq(FeatureWords.label("receiverRecv24hParties") -> 2, FeatureWords.label("pairPayments7d") -> 2)
    SarPrompt.user(f) should include("What raised the model's scores most (in how many of the 3 alerts): " +
      "how many different accounts paid the receiver in the past 24 hours (2)")
    f.summary.narrative should include("What raised the model's scores most: how many different accounts paid the receiver")
    SarCheck.check(f.summary.narrative, f) shouldBe empty
    val wrong = good + " What raised the scores most was how much the sender paid out in the past 24 hours."
    SarCheck.check(wrong, f).map(_.kind) shouldBe Seq("driver")
    SarCheck.check(good + " It led with earlier payments from the sender to the same receiver in the past 7 days.", f) shouldBe empty
  }

  "The assessor" should "explain alerts only, and keep the explanation out of the decision's time" in {
    import aml.common.{Leaf, ScoringModel, SplitNode, WeightedTree}
    val model = ScoringModel(Seq("amountPaidUsd"), Seq("ACH"),
      Seq(WeightedTree(1.0, SplitNode(0, 5000.0, Leaf(-2.0, 90), Leaf(2.0, 10), 100))))
    val a = new Assessor(model, 0.5, Nil)
    a.explains shouldBe true
    def pay(usd: Double) = LivePayment(1, 1, "2022-09-07 00:01", "001|A1", "002|B1", "ACH", isLaundering = false, scheme = None,
      features = Map("amountPaidUsd" -> usd, "format" -> "ACH"))
    a.assess(pay(9000)).drivers.map(_.feature) shouldBe Seq("amountPaidUsd")
    a.assess(pay(9000)).drivers.head.value shouldBe "$9,000"
    a.assess(pay(100)).drivers shouldBe empty
    new Assessor(model.copy(trees = Seq(WeightedTree(1.0, SplitNode(0, 5000.0, Leaf(-2.0), Leaf(2.0))))), 0.5, Nil)
      .assess(pay(9000)).drivers shouldBe empty
  }
}
