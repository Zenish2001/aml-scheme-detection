package aml.monitor

import java.net.{ConnectException, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse, HttpTimeoutException}
import java.time.{Duration => JDuration}
import java.util.Locale
import scala.concurrent.duration._

/** One payment of a case, as the narrative writer sees it: no score, no label. */
final case class CasePayment(time: String, sender: String, receiver: String, amountUsd: Double, format: String)

/** Everything a SAR narrative may state about one case, and nothing else. IBM's labels and the model's scores
  * are left out, so neither can reach the writer.
  */
final case class SarFacts(summary: SarSummary, payments: Seq[CasePayment]) {
  val accounts: Set[String] = summary.accounts.toSet
  val banks: Set[String]    = summary.banks.toSet
  val dates: Set[String]    = payments.map(_.time.take(10)).toSet
  val times: Set[String]    = payments.map(_.time.slice(11, 16)).filter(_.nonEmpty).toSet
  val formats: Set[String]  = payments.map(_.format).toSet
  /** The model's drivers for any of the case's alerts, as FeatureWords writes them (decision 64). */
  val drivers: Set[String]  = summary.drivers.map(_._1).toSet

  /** Each account's total sent and received, for accounts in more than one payment. */
  val sentBy: Seq[(String, Int, Double)]     = byAccount(_.sender)
  val receivedBy: Seq[(String, Int, Double)] = byAccount(_.receiver)

  private def byAccount(side: CasePayment => String): Seq[(String, Int, Double)] =
    payments.groupBy(side).toSeq.collect { case (a, ps) if ps.size > 1 => (a, ps.size, ps.map(_.amountUsd).sum) }
      .sortBy { case (a, n, usd) => (-usd, a) }

  /** Numbers that appear in the alerts' reasons, such as "took money from 9 accounts" or "$10,000". */
  val reasonNumbers: Set[Double] = summary.reasons.flatMap { case (text, _) =>
    """\d[\d,]*(?:\.\d+)?""".r.findAllIn(text).flatMap(_.replace(",", "").toDoubleOption)
  }.toSet

  /** Amounts a narrative may quote: each payment, the case's total, each account's totals, and the reasons' amounts. */
  val amounts: Seq[Double] =
    (payments.map(_.amountUsd) ++ sentBy.map(_._3) ++ receivedBy.map(_._3) ++ reasonNumbers :+ summary.totalUsd).distinct
}

object SarFacts {
  def of(c: CaseKeeper.LiveCase): SarFacts = {
    val payments = c.alerts.map { d =>
      val p = d.payment
      CasePayment(p.time, p.sender, p.receiver, Sar.amountOf(d), p.format)
    }.sortBy(p => (p.time, p.sender, p.receiver))
    SarFacts(Sar.of(c), payments)
  }
}

/** What the local model is told. The facts are written out in full, in the same form the checker expects back. */
object SarPrompt {

  val MaxPayments = 30
  val MaxAccounts = 40

  val System: String =
    """You write the narrative section of a draft Suspicious Activity Report (SAR) for a bank analyst to review.
      |Rules:
      |- Use only the facts you are given. Do not add accounts, banks, amounts, dates, times, payment methods or counts that are not in them, and do not do your own arithmetic.
      |- Copy account IDs, dollar amounts and dates exactly as they are written in the facts, with the $ sign.
      |- Begin with when the payments were made (the first and last date, written as in the facts) and the total moved in all, written as in the facts.
      |- Then say what happened, between which accounts, and why the payments were flagged.
      |- If you say what raised the model's scores, use only the phrases listed for it, copied exactly.
      |- Say the activity appears consistent with the pattern. Never say laundering is proven, certain or confirmed.
      |- Write 120 to 220 words in one or two plain paragraphs: no headings, no lists, no markdown.""".stripMargin

  def user(f: SarFacts): String = {
    val s        = f.summary
    val accounts = s.accounts.take(MaxAccounts).mkString(", ") + more(s.accounts.size - MaxAccounts, "account")
    val payments = f.payments.take(MaxPayments).map { p =>
      s"- ${p.time} UTC: ${p.sender} paid ${p.receiver} ${Sar.money(p.amountUsd)} by ${p.format}"
    } ++ (if (f.payments.size > MaxPayments) Seq(s"- and ${f.payments.size - MaxPayments} more payments, not listed") else Nil)
    val reasons =
      if (s.reasons.isEmpty) "none of the listed reasons matched; the model flagged the payments from a combination of their features"
      else s.reasons.map { case (t, n) => s"$t (in $n of ${s.payments} payments)" }.mkString("; ")
    val totals = (f.sentBy.take(5).map { case (a, n, usd) => s"$a sent ${Sar.money(usd)} in $n payments" } ++
      f.receivedBy.take(5).map { case (a, n, usd) => s"$a received ${Sar.money(usd)} in $n payments" }).mkString("; ")
    val span = if (s.first == s.last) s"on ${s.first} UTC" else s"from ${s.first} to ${s.last} UTC"
    Seq(
      s"Case ${s.caseId}. Likely pattern: ${s.scheme.toLowerCase(Locale.ROOT)} (${s.shape}).",
      s"Accounts (${s.accounts.size}, at ${s.banks.size} ${if (s.banks.size == 1) "bank" else "banks"}): $accounts",
      s"Payments (${s.payments}, ${Sar.money(s.totalUsd)} in all, $span):",
      payments.mkString("\n"),
      s"Payment methods: ${s.formats.map { case (fmt, n) => s"$fmt $n" }.mkString(", ")}",
      s"Reasons the alerts were raised: $reasons") ++
      (if (s.drivers.isEmpty) Nil
       else Seq(s"What raised the model's scores most (in how many of the ${s.payments} alerts): " +
         s.drivers.take(Sar.MaxDrivers).map { case (label, n) => s"$label ($n)" }.mkString("; "))) ++
      (if (totals.nonEmpty) Seq(s"Totals by account: $totals") else Nil) ++
      Seq("", "Write the narrative.")
  }.mkString("\n")

  private def more(n: Int, what: String) = if (n > 0) s", and $n more ${what}s" else ""
}

/** Checks a narrative against its case: every account, bank, amount, date, time, count and payment method it
  * states must be in the facts, every model driver it names must have led one of the case's alerts, it must give the
  * total and the dates, and it mustn't claim more than an alert can.
  */
object SarCheck {

  final case class Problem(kind: String, detail: String)

  /** IBM's payment formats; a narrative may name only the ones its case used. */
  val Methods: Seq[(String, String)] = Seq(
    "ACH" -> """\bACH\b""", "Cheque" -> """(?i)\bcheques?\b""", "Wire" -> """(?i)\bwires?\b""",
    "Credit Card" -> """(?i)\bcredit[- ]cards?\b""", "Cash" -> """(?i)\bcash\b(?![\s-]*out)""",
    "Reinvestment" -> """(?i)\breinvestments?\b""", "Bitcoin" -> """(?i)\bbitcoins?\b""")

  private val Account   = """(?<![\w|])([0-9A-Za-z]+\|[0-9A-Za-z]+)(?![\w|])""".r
  private val Bank      = """(?i)\bbank\s+(\d{2,})\b""".r
  private val Money     = """\$\s?(\d[\d,]*(?:\.\d+)?)(?:\s*(million|thousand|[mMkK])\b)?""".r
  private val Date      = """(?<![\d-])(\d{4}-\d{2}-\d{2})(?![\d-])""".r
  private val Months    = Seq("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
  private val MonthName = """(January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|Oct|Nov|Dec)\.?"""
  /** Dates written in words: "September 7, 2022", "Sep 7" or "7 September 2022". */
  private val WordDate  = ("""\b""" + MonthName + """\s+(\d{1,2})(?:st|nd|rd|th)?\b(?:,?\s+(\d{4}))?""").r
  private val DayFirst  = ("""\b(\d{1,2})(?:st|nd|rd|th)?\s+(?:of\s+)?""" + MonthName + """\b(?:,?\s+(\d{4}))?""").r
  private val Time      = """(?<![\d:])([01]\d|2[0-3]):([0-5]\d)(?![\d:])""".r
  private val Count     = """(?i)(?<![\d,.$|])\b(\d+|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)\s+(?:[a-z-]+\s+)?(accounts?|banks?|payments?|transfers?|transactions?)\b""".r
  private val Overclaim = """(?i)\b(prove[sdn]?|proof|guilty|definitely|certainly|undoubtedly|conclusively|confirmed (?:money )?laundering)\b""".r
  private val Markdown  = """(?m)^\s*(#{1,6}\s|[-*•]\s|\d+\.\s)|\*\*""".r
  private val Words     = Map("one" -> 1, "two" -> 2, "three" -> 3, "four" -> 4, "five" -> 5, "six" -> 6, "seven" -> 7,
    "eight" -> 8, "nine" -> 9, "ten" -> 10, "eleven" -> 11, "twelve" -> 12)

  /** Driver phrases a narrative can be held to: all but the two that read as ordinary words. */
  val DriverPhrases: Seq[String] =
    aml.common.FeatureWords.Labels.toSeq.collect { case (f, label) if f != "format" && f != "amountPaidUsd" => label }.sortBy(-_.length)

  val MinWords = 25
  val MaxWords = 400

  /** A written amount, and how far off it may be given how it was rounded: "$4.1 million" covers 4.05 to 4.15 million. */
  private def amountOf(m: scala.util.matching.Regex.Match): (Double, Double) = {
    val digits = m.group(1).replace(",", "")
    val scale = Option(m.group(2)).map(_.toLowerCase(Locale.ROOT)) match {
      case Some("million" | "m")  => 1e6
      case Some("thousand" | "k") => 1e3
      case _                      => 1.0
    }
    val decimals = digits.dropWhile(_ != '.').drop(1).length
    (digits.toDouble * scale, math.pow(10, -decimals) * scale / 2 + 0.01)
  }

  private def near(written: (Double, Double), actual: Double) = math.abs(written._1 - actual) <= written._2

  def check(text: String, f: SarFacts): Seq[Problem] = {
    val ps = Seq.newBuilder[Problem]

    Account.findAllMatchIn(text).map(_.group(1)).filterNot(f.accounts).toSeq.distinct
      .foreach(a => ps += Problem("account", s"$a isn't in the case"))
    Bank.findAllMatchIn(text).map(_.group(1)).filterNot(f.banks).toSeq.distinct
      .foreach(b => ps += Problem("bank", s"bank $b isn't in the case"))

    val amounts = Money.findAllMatchIn(text).map(m => m.matched.trim -> amountOf(m)).toSeq
    amounts.filterNot { case (_, w) => f.amounts.exists(near(w, _)) }.map(_._1).distinct
      .foreach(a => ps += Problem("amount", s"$a matches no payment, account total or the case's total"))
    if (!amounts.exists { case (_, w) => near(w, f.summary.totalUsd) })
      ps += Problem("missing total", s"doesn't give the case's total, ${Sar.money(f.summary.totalUsd)}")

    val dates = Date.findAllMatchIn(text).map(_.group(1)).toSeq
    dates.filterNot(f.dates).distinct.foreach(d => ps += Problem("date", s"no payment in the case was on $d"))
    // A date in words matches a payment's day; without a year, any year of the case's will do
    def inWords(matched: String, month: String, day: String, year: String): Option[Boolean] = {
      val m = Months.indexOf(month.take(3)) + 1
      val d = day.toInt
      if (m < 1 || d < 1 || d > 31) None
      else Some(f.dates.exists { iso =>
        iso.slice(5, 7).toInt == m && iso.slice(8, 10).toInt == d && (year == null || iso.take(4) == year)
      })
    }
    val wordDates = WordDate.findAllMatchIn(text).flatMap(x => inWords(x.matched, x.group(1), x.group(2), x.group(3)).map(x.matched -> _)) ++
      DayFirst.findAllMatchIn(text).flatMap(x => inWords(x.matched, x.group(2), x.group(1), x.group(3)).map(x.matched -> _))
    val wordSeq = wordDates.toSeq
    wordSeq.collect { case (w, false) => w }.distinct.foreach(w => ps += Problem("date", s"no payment in the case was on $w"))
    if (!dates.exists(f.dates) && !wordSeq.exists(_._2)) ps += Problem("missing dates", "doesn't say when the payments were made")
    Time.findAllMatchIn(text).map(_.matched).filterNot(f.times).toSeq.distinct
      .foreach(t => ps += Problem("time", s"no payment in the case was at $t"))

    Count.findAllMatchIn(text).foreach { m =>
      val raw = m.group(1).toLowerCase(Locale.ROOT)
      val n   = raw.toIntOption.orElse(Words.get(raw)).getOrElse(0)
      val noun = m.group(2).toLowerCase(Locale.ROOT)
      val most =
        if (noun.startsWith("account")) f.accounts.size
        else if (noun.startsWith("bank")) f.banks.size
        else f.payments.size
      if ((n < 1 || n > most) && !f.reasonNumbers.contains(n.toDouble))
        ps += Problem("count", s"\"${m.matched}\", but the case has $most $noun")
    }

    val lower = text.toLowerCase(Locale.ROOT)
    DriverPhrases.filter(d => lower.contains(d.toLowerCase(Locale.ROOT)) && !f.drivers(d))
      .foreach(d => ps += Problem("driver", s"names \"$d\", which raised none of the case's alerts' scores most"))

    Methods.collect { case (method, pattern) if !f.formats.contains(method) && pattern.r.findFirstIn(text).nonEmpty => method }
      .foreach(m => ps += Problem("method", s"names $m, which no payment in the case used"))

    // "no laundering is proven" is the caution the prompt asks for, not a claim
    val Negated = """(?i)\b(no|not|nor|never|without|cannot)\b|n't\b""".r
    Overclaim.findAllMatchIn(text).filterNot { m =>
      val before = text.slice(math.max(0, m.start - 30), m.start)
      Negated.findFirstIn(before.drop(before.lastIndexWhere(".;:,".contains(_)) + 1)).nonEmpty   // in the same clause
    }
      .map(_.matched).toSeq.distinct
      .foreach(w => ps += Problem("overclaim", s"\"$w\": an alert is a reason to review, not proof"))
    if (Markdown.findFirstIn(text).nonEmpty) ps += Problem("format", "uses headings, lists or bold instead of plain paragraphs")
    val words = text.split("\\s+").count(_.nonEmpty)
    if (words < MinWords || words > MaxWords) ps += Problem("length", s"$words words; expected $MinWords to $MaxWords")

    ps.result()
  }
}

/** Something that writes a narrative from a prompt: the local model, or a stand-in in tests. */
trait Drafter {
  def name: String
  def draft(system: String, user: String): Either[String, String]
}

/** A model served by Ollama on this machine. Free, needs no account, and the case's data never leaves the machine
  * unless AML_OLLAMA_URL points elsewhere. Temperature 0 and a fixed seed, so a case gets the same draft each time.
  */
final class OllamaDrafter(
  val model: String = OllamaDrafter.DefaultModel,
  val baseUrl: String = OllamaDrafter.DefaultUrl,
  timeout: FiniteDuration = 180.seconds) extends Drafter {

  private lazy val client = HttpClient.newBuilder().connectTimeout(JDuration.ofSeconds(3)).build()

  def name: String = s"$model via Ollama"

  def requestBody(system: String, user: String): String = {
    val q = Dashboard.quote _
    s"""{"model":${q(model)},"stream":false,"keep_alive":"10m",""" +
      s""""options":{"temperature":0,"seed":42,"num_predict":700},""" +
      s""""messages":[{"role":"system","content":${q(system)}},{"role":"user","content":${q(user)}}]}"""
  }

  def draft(system: String, user: String): Either[String, String] =
    try {
      val request = HttpRequest.newBuilder(URI.create(baseUrl.stripSuffix("/") + "/api/chat"))
        .timeout(JDuration.ofMillis(timeout.toMillis))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(requestBody(system, user)))
        .build()
      val response = client.send(request, HttpResponse.BodyHandlers.ofString())
      val json     = Json.parse(response.body).toOption
      if (response.statusCode == 200)
        json.flatMap(Json.field(_, "message", "content")).collect { case s: String => s }.toRight("the model's reply had no text")
      else {
        val error = json.flatMap(Json.field(_, "error")).collect { case s: String => s }.getOrElse(s"HTTP ${response.statusCode}")
        Left(if (error.contains("not found")) s"$error: run `ollama pull $model` first" else error)
      }
    } catch {
      case _: ConnectException     => Left(s"Ollama isn't running at $baseUrl (see monitor/README.md to set it up)")
      case _: HttpTimeoutException => Left(s"the model took longer than ${timeout.toSeconds} s")
      case e: java.io.IOException  => Left(s"couldn't reach Ollama at $baseUrl: ${e.getMessage}")
    }
}

object OllamaDrafter {
  val DefaultModel = "qwen2.5:7b"
  val DefaultUrl   = "http://127.0.0.1:11434"

  /** The model and address from AML_SAR_MODEL and AML_OLLAMA_URL, if set. */
  def fromEnv(env: Map[String, String] = sys.env): OllamaDrafter =
    new OllamaDrafter(env.getOrElse("AML_SAR_MODEL", DefaultModel), env.getOrElse("AML_OLLAMA_URL", DefaultUrl))
}

/** A narrative, and where it came from. `rejected` keeps a model's draft that failed the checks, for the evaluation. */
final case class SarDraft(
  text: String, source: String, model: Option[String], problems: Seq[SarCheck.Problem], rejected: Option[String],
  note: Option[String], millis: Long) {
  def fromModel: Boolean = source == SarWriter.FromModel
}

/** Writes a case's narrative with the local model when it's there, and keeps it only if every fact checks out;
  * otherwise the template narrative is used, which is right by construction.
  */
object SarWriter {

  val FromModel    = "model"
  val FromTemplate = "template"

  private val Thinking = """(?s)<think>.*?</think>""".r
  private val Label    = """(?i)^(narrative|draft narrative|sar narrative)\s*:\s*""".r

  /** Removes what small models sometimes wrap around the answer: thinking, a label, or quotes. */
  def clean(text: String): String = {
    val t = Label.replaceFirstIn(Thinking.replaceAllIn(text, "").trim, "").trim
    if (t.length > 1 && t.head == '"' && t.last == '"') t.drop(1).dropRight(1).trim else t
  }

  def write(f: SarFacts, drafter: Option[Drafter]): SarDraft = {
    val started  = System.nanoTime()
    def millis   = (System.nanoTime() - started) / 1000000
    val template = f.summary.narrative
    drafter match {
      case None => SarDraft(template, FromTemplate, None, Nil, None, None, millis)
      case Some(d) =>
        d.draft(SarPrompt.System, SarPrompt.user(f)) match {
          case Left(error) =>
            SarDraft(template, FromTemplate, Some(d.name), Nil, None, Some(s"The local model couldn't write it: $error. This is the template draft."), millis)
          case Right(raw) =>
            val text     = clean(raw)
            val problems = SarCheck.check(text, f)
            if (problems.isEmpty) SarDraft(text, FromModel, Some(d.name), Nil, None, None, millis)
            else SarDraft(template, FromTemplate, Some(d.name), problems, Some(text),
              Some(s"The local model's draft failed ${problems.size} fact ${if (problems.size == 1) "check" else "checks"}, so this is the template draft."), millis)
        }
    }
  }
}
