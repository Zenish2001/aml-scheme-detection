package aml.batch

import com.phasmidsoftware.tableparser.core.parse._
import com.phasmidsoftware.tableparser.core.table.Table
import org.apache.spark.sql.{Dataset, SparkSession}
import scala.util.Try

/** One row of elliptic_txs_classes.csv: a transaction and its class ("1" illicit, "2" licit, or "unknown"). */
final case class EllipticClass(txId: Long, label: String) {
  def isIllicit: Boolean = label == "1"
  def isLicit: Boolean   = label == "2"
}

/** One row of elliptic_txs_edgelist.csv: money flowed from transaction `src` to transaction `dst`. */
final case class EllipticEdge(src: Long, dst: Long)

/** Elliptic's two narrow files, parsed into typed case classes with Prof. Hillyard's TableParser library, in the
  * same way as the course's spark-csv module (and TableParser's own Movie example): a column helper, a cell parser
  * for the case class, and a forgiving table parser that skips bad rows instead of failing the whole file.
  *
  * The wide features file (167 columns) is still read with Spark's CSV reader (Elliptic.readFeatures): a case class
  * of 167 fields is beyond TableParser's cellParserN helpers, and Scala itself. EllipticMain checks that both readers
  * agree on every count, so the typed path is verified against the Spark path.
  */
object EllipticTables extends CellParsers {

  object ClassParsing {
    // The file's header is "txId,class"; "class" is a Scala keyword, so the case class calls it label
    implicit val helper: ColumnHelper[EllipticClass]   = columnHelper("label" -> "class")
    implicit val cellParser: CellParser[EllipticClass] = cellParser2(EllipticClass)
    implicit object Config extends DefaultRowConfig
    implicit val rowParser: StringParser[EllipticClass] = StandardRowParser.create[EllipticClass]
    implicit object Parser extends HeadedCSVTableParser[EllipticClass] { override val forgiving: Boolean = true }
  }

  object EdgeParsing {
    // The file's header is "txId1,txId2"
    implicit val helper: ColumnHelper[EllipticEdge]   = columnHelper("src" -> "txId1", "dst" -> "txId2")
    implicit val cellParser: CellParser[EllipticEdge] = cellParser2(EllipticEdge)
    implicit object Config extends DefaultRowConfig
    implicit val rowParser: StringParser[EllipticEdge] = StandardRowParser.create[EllipticEdge]
    implicit object Parser extends HeadedCSVTableParser[EllipticEdge] { override val forgiving: Boolean = true }
  }

  /** Parses the lines of a classes file, header included. */
  def parseClasses(lines: Iterator[String]): Try[Table[EllipticClass]] = {
    import ClassParsing._
    Table.parse[Table[EllipticClass]](lines)
  }

  /** Parses the lines of an edge-list file, header included. */
  def parseEdges(lines: Iterator[String]): Try[Table[EllipticEdge]] = {
    import EdgeParsing._
    Table.parse[Table[EllipticEdge]](lines)
  }

  private def lines[T](path: String)(f: Iterator[String] => Try[T]): Try[T] =
    Try(scala.io.Source.fromFile(path, "UTF-8")).flatMap(s => try f(s.getLines()) finally s.close())

  def readClasses(path: String): Try[Table[EllipticClass]] = lines(path)(parseClasses)
  def readEdges(path: String): Try[Table[EllipticEdge]]    = lines(path)(parseEdges)

  /** A parsed table as a Spark Dataset, as TableParser's DatasetParser does. */
  def toDataset[T <: Product: scala.reflect.runtime.universe.TypeTag](spark: SparkSession, table: Table[T]): Dataset[T] = {
    import spark.implicits._
    spark.createDataset(table.toSeq)
  }
}
