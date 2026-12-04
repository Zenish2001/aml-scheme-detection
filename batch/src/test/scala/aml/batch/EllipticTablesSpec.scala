package aml.batch

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class EllipticTablesSpec extends AnyFlatSpec with Matchers {

  "EllipticTables.parseClasses" should "read the classes file into typed rows with TableParser, naming 'class' as label" in {
    val table = EllipticTables.parseClasses(Iterator("txId,class", "230425980,unknown", "5530458,1", "232022460,2")).get
    table.toSeq shouldBe Seq(EllipticClass(230425980L, "unknown"), EllipticClass(5530458L, "1"), EllipticClass(232022460L, "2"))
    table.toSeq.count(_.isIllicit) shouldBe 1
    table.toSeq.count(_.isLicit) shouldBe 1
  }

  it should "skip a row it can't parse, rather than failing the whole file (forgiving mode)" in {
    val table = EllipticTables.parseClasses(Iterator("txId,class", "not-a-number,1", "5530458,1")).get
    table.toSeq shouldBe Seq(EllipticClass(5530458L, "1"))
  }

  "EllipticTables.parseEdges" should "read the edge list as payments from txId1 to txId2" in {
    val table = EllipticTables.parseEdges(Iterator("txId1,txId2", "230425980,5530458", "232022460,232438397")).get
    table.toSeq shouldBe Seq(EllipticEdge(230425980L, 5530458L), EllipticEdge(232022460L, 232438397L))
  }
}
