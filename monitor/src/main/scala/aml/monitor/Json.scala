package aml.monitor

import scala.collection.mutable

/** Just enough JSON reading for the local model's replies: objects, arrays, strings, numbers, true, false and null.
  * Objects become Maps, arrays Vectors, numbers Doubles and null None. Kept here so the monitor needs no JSON library.
  */
object Json {

  def parse(text: String): Either[String, Any] =
    try {
      val r = new Reader(text)
      val v = r.value()
      r.space()
      if (r.i != text.length) Left(s"unexpected text at character ${r.i}") else Right(v)
    } catch { case e: IllegalArgumentException => Left(e.getMessage) }

  /** Follows a path of object keys, e.g. field(json, "message", "content"). */
  def field(json: Any, path: String*): Option[Any] =
    path.foldLeft(Option(json)) {
      case (Some(m: Map[_, _]), key) => m.asInstanceOf[Map[String, Any]].get(key)
      case _                         => None
    }

  private final class Reader(s: String) {
    var i = 0

    private def fail(what: String) = throw new IllegalArgumentException(s"$what at character $i")
    def space(): Unit = while (i < s.length && " \t\r\n".indexOf(s(i)) >= 0) i += 1
    private def expect(c: Char): Unit = { space(); if (i < s.length && s(i) == c) i += 1 else fail(s"expected '$c'") }
    private def word(w: String, v: Any): Any = if (s.startsWith(w, i)) { i += w.length; v } else fail("unexpected word")

    def value(): Any = {
      space()
      if (i >= s.length) fail("unexpected end")
      s(i) match {
        case '{' => obj()
        case '[' => arr()
        case '"' => str()
        case 't' => word("true", true)
        case 'f' => word("false", false)
        case 'n' => word("null", None)
        case c if c == '-' || c.isDigit => num()
        case _ => fail("unexpected character")
      }
    }

    private def obj(): Map[String, Any] = {
      expect('{')
      val m = mutable.LinkedHashMap.empty[String, Any]
      space()
      if (i < s.length && s(i) == '}') { i += 1; return m.toMap }
      var more = true
      while (more) {
        space()
        val k = str()
        expect(':')
        m(k) = value()
        space()
        if (i < s.length && s(i) == ',') i += 1 else { expect('}'); more = false }
      }
      m.toMap
    }

    private def arr(): Vector[Any] = {
      expect('[')
      val b = Vector.newBuilder[Any]
      space()
      if (i < s.length && s(i) == ']') { i += 1; return b.result() }
      var more = true
      while (more) {
        b += value()
        space()
        if (i < s.length && s(i) == ',') i += 1 else { expect(']'); more = false }
      }
      b.result()
    }

    private def str(): String = {
      if (i >= s.length || s(i) != '"') fail("expected a string")
      i += 1
      val b = new StringBuilder
      while (i < s.length && s(i) != '"') {
        if (s(i) == '\\') {
          if (i + 1 >= s.length) fail("unfinished escape")
          s(i + 1) match {
            case '"'  => b += '"'
            case '\\' => b += '\\'
            case '/'  => b += '/'
            case 'b'  => b += '\b'
            case 'f'  => b += '\f'
            case 'n'  => b += '\n'
            case 'r'  => b += '\r'
            case 't'  => b += '\t'
            case 'u' if i + 6 <= s.length &&s.substring(i + 2, i + 6).forall(c => Character.digit(c, 16) >= 0) =>
              b += Integer.parseInt(s.substring(i + 2, i + 6), 16).toChar
              i += 4
            case _ => fail("bad escape")
          }
          i += 2
        } else { b += s(i); i += 1 }
      }
      if (i >= s.length) fail("unfinished string")
      i += 1
      b.result()
    }

    private def num(): Double = {
      val start = i
      while (i < s.length && "+-0123456789.eE".indexOf(s(i)) >= 0) i += 1
      s.substring(start, i).toDoubleOption.getOrElse(fail("bad number"))
    }
  }
}
