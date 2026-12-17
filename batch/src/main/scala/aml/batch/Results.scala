package aml.batch

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import scala.collection.immutable.ListMap
import scala.sys.process._
import scala.util.Try

/** Writes a program's measured results to results/<name>.json, so every number in the README comes from a file a
  * run produced, not from console output copied by hand (decision 60). The folder is committed; a rerun overwrites
  * it, and `git diff results/` shows exactly what moved.
  *
  * Values are ListMaps (objects, in order), Seqs (arrays), Strings, numbers, Booleans, Options and Intervals.
  */
object Results {

  val Folder = "results"

  /** Where and when this run happened: the commit, whether files had changed since, and the Spark version. */
  def runInfo(): ListMap[String, Any] = {
    def git(args: String*): Option[String] = Try(Seq("git" +: args: _*).!!.trim).toOption.filter(_.nonEmpty)
    ListMap(
      "finishedAt"   -> Instant.now().toString,
      "commit"       -> git("rev-parse", "--short", "HEAD").getOrElse("unknown"),
      "changedFiles" -> git("status", "--porcelain", "--untracked-files=no").isDefined,
      "spark"        -> org.apache.spark.SPARK_VERSION)
  }

  def write(name: String, value: ListMap[String, Any]): Path = {
    val path = Paths.get(Folder, s"$name.json")
    Files.createDirectories(path.getParent)
    Files.write(path, (render(value, 0) + "\n").getBytes(StandardCharsets.UTF_8))
    path
  }

  def render(value: Any, indent: Int): String = {
    val pad  = "  " * (indent + 1)
    val back = "  " * indent
    value match {
      case null | None              => "null"
      case Some(v)                  => render(v, indent)
      case s: String                => quote(s)
      case b: Boolean               => b.toString
      case d: Double                => if (d.isNaN || d.isInfinite) "null" else BigDecimal(d).round(new java.math.MathContext(6)).bigDecimal.stripTrailingZeros.toPlainString
      case f: Float                 => render(f.toDouble, indent)
      case n @ (_: Int | _: Long)   => n.toString
      case Confidence.Interval(l, h) => render(ListMap("low" -> l, "high" -> h), indent)
      case m: collection.Map[_, _] if m.isEmpty => "{}"
      case m: collection.Map[_, _]  =>
        m.map { case (k, v) => s"$pad${quote(k.toString)}: ${render(v, indent + 1)}" }.mkString("{\n", ",\n", s"\n$back}")
      case s: Iterable[_] if s.isEmpty => "[]"
      case s: Iterable[_]           => s.map(v => pad + render(v, indent + 1)).mkString("[\n", ",\n", s"\n$back]")
      case other                    => sys.error(s"Results can't write a ${other.getClass.getSimpleName}")
    }
  }

  private def quote(s: String): String = {
    val escaped = s.flatMap {
      case '"'  => "\\\""
      case '\\' => "\\\\"
      case '\n' => "\\n"
      case '\t' => "\\t"
      case c if c < ' ' => f"\\u${c.toInt}%04x"
      case c    => c.toString
    }
    "\"" + escaped + "\""
  }
}
