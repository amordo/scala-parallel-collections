package scala.collection.parallel.immutable

import org.junit.Test
import org.junit.Assert._

import scala.scalanative.unsafe._

class ZoneParVectorTest {

  @Test
  def `create from varargs and access elements`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector(10, 20, 30, 40, 50)
    assertEquals(5, pv.length)
    assertEquals(10, pv(0))
    assertEquals(30, pv(2))
    assertEquals(50, pv(4))
  }

  @Test
  def `create from sequence`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector.fromSeq(Vector(1, 2, 3))
    assertEquals(3, pv.length)
    assertEquals(1, pv(0))
    assertEquals(2, pv(1))
    assertEquals(3, pv(2))
  }

  @Test
  def `fill and tabulate`: Unit = Zone.acquire { implicit zone =>
    val filled = ZoneParVector.fill(4)(42)
    assertEquals(4, filled.length)
    (0 until 4).foreach(i => assertEquals(42, filled(i)))

    val tabulated = ZoneParVector.tabulate(5)(i => i * 10)
    assertEquals(5, tabulated.length)
    assertEquals(0, tabulated(0))
    assertEquals(40, tabulated(4))
  }

  @Test
  def `parallel reduce`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector.tabulate(1000)(i => i + 1)
    val sum = pv.reduce(_ + _)
    assertEquals(500500, sum)
  }

  @Test
  def `seq conversion`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector(1, 2, 3)
    val s = pv.seq
    assertEquals(scala.Seq(1, 2, 3), s)
  }

  @Test
  def `splitter split and iterate`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector(10, 20, 30, 40)
    val sp = pv.splitter
    val parts = sp.split
    assertTrue(parts.size >= 2)
    val all = parts.flatMap(_.toList).sorted
    assertEquals(scala.Seq(10, 20, 30, 40), all.toList)
  }

  @Test(expected = classOf[IndexOutOfBoundsException])
  def `out of bounds throws`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector(1, 2, 3)
    pv(5)
  }

  @Test
  def `empty vector`: Unit = Zone.acquire { implicit zone =>
    val pv = ZoneParVector[Int]()
    assertEquals(0, pv.length)
    assertEquals(scala.Seq.empty[Int], pv.seq)
  }

  @Test
  def `combiner builds ZoneParVector`: Unit = Zone.acquire { implicit zone =>
    val cb = ZoneParVector.newCombiner[Int]
    cb += 1
    cb += 2
    cb += 3
    val pv = cb.result()
    assertEquals(3, pv.length)
    assertEquals(1, pv(0))
    assertEquals(3, pv(2))
  }

  @Test
  def `complex type with case class`: Unit = Zone.acquire { implicit zone =>
    case class Person(name: String, age: Int)
    val pv = ZoneParVector(
      Person("Alice", 30),
      Person("Bob", 25),
      Person("Charlie", 35)
    )
    assertEquals(3, pv.length)
    assertEquals("Alice", pv(0).name)
    assertEquals(25, pv(1).age)
    assertEquals("Charlie", pv(2).name)
  }
}
