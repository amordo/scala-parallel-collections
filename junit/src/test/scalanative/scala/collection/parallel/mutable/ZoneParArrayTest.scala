package scala.collection.parallel.mutable

import org.junit.Test
import org.junit.Assert._

import scala.scalanative.unsafe._

class ZoneParArrayTest {

  @Test
  def `create and access elements`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(10, 20, 30, 40, 50)
    assertEquals(5, pa.length)
    assertEquals(10, pa(0))
    assertEquals(50, pa(4))
  }

  @Test
  def `update elements in place`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(1, 2, 3)
    pa(1) = 99
    assertEquals(99, pa(1))
    assertEquals(1, pa(0))
    assertEquals(3, pa(2))
  }

  @Test
  def `fill and tabulate`: Unit = Zone.acquire { implicit zone =>
    val filled = ZoneParArray.fill(4)(7)
    assertEquals(4, filled.length)
    (0 until 4).foreach(i => assertEquals(7, filled(i)))

    val tab = ZoneParArray.tabulate(5)(i => i * 2)
    assertEquals(0, tab(0))
    assertEquals(8, tab(4))
  }

  @Test
  def `parallel reduce`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray.tabulate(1000)(i => i + 1)
    assertEquals(500500, pa.reduce(_ + _))
  }

  @Test
  def `seq conversion`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(1, 2, 3)
    val s = pa.seq
    assertEquals(3, s.length)
    assertEquals(1, s(0))
    assertEquals(3, s(2))
  }

  @Test
  def `splitter split and iterate`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(10, 20, 30, 40)
    val sp = pa.splitter
    val parts = sp.split
    assertTrue(parts.size >= 2)
    val all = parts.flatMap(_.toList).sorted
    assertEquals(List(10, 20, 30, 40), all.toList)
  }

  @Test(expected = classOf[IndexOutOfBoundsException])
  def `out of bounds read throws`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(1, 2, 3)
    pa(5)
  }

  @Test(expected = classOf[IndexOutOfBoundsException])
  def `out of bounds write throws`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray(1, 2, 3)
    pa(5) = 99
  }

  @Test
  def `empty array`: Unit = Zone.acquire { implicit zone =>
    val pa = ZoneParArray[Int]()
    assertEquals(0, pa.length)
  }

  @Test
  def `combiner builds ZoneParArray`: Unit = Zone.acquire { implicit zone =>
    val cb = ZoneParArray.newCombiner[Int]
    cb += 1
    cb += 2
    cb += 3
    val pa = cb.result()
    assertEquals(3, pa.length)
    assertEquals(1, pa(0))
    assertEquals(3, pa(2))
  }
}
