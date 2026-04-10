package scala.collection.parallel.immutable

import org.junit.Test
import org.junit.Assert._

import scala.scalanative.unsafe._

class ZoneParHashMapTest {

  @Test
  def `create from varargs and lookup`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap("a" -> 1, "b" -> 2, "c" -> 3)
    assertEquals(3, m.size)
    assertEquals(Some(1), m.get("a"))
    assertEquals(Some(2), m.get("b"))
    assertEquals(Some(3), m.get("c"))
    assertEquals(None, m.get("d"))
  }

  @Test
  def `apply and contains`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap(1 -> 10, 2 -> 20, 3 -> 30)
    assertEquals(10, m.apply(1))
    assertTrue(m.contains(2))
    assertFalse(m.contains(99))
  }

  @Test
  def `fromMap`: Unit = Zone.acquire { implicit zone =>
    val src = Map("x" -> 100, "y" -> 200)
    val m = ZoneParHashMap.fromMap(src)
    assertEquals(2, m.size)
    assertEquals(Some(100), m.get("x"))
    assertEquals(Some(200), m.get("y"))
  }

  @Test
  def `parallel reduce`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap.fromMap((1 to 100).map(i => i -> i).toMap)
    val sumValues = m.map(_._2).reduce(_ + _)
    assertEquals(5050, sumValues)
  }

  @Test
  def `parallel foreach`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap(1 -> 10, 2 -> 20, 3 -> 30)
    var count = 0
    m.seq.foreach { _ => count += 1 }
    assertEquals(3, count)
  }

  @Test
  def `seq conversion`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap(1 -> "a", 2 -> "b")
    val s = m.seq
    assertEquals(2, s.size)
  }

  @Test
  def `empty map`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap[Int, Int]()
    assertEquals(0, m.size)
    assertEquals(None, m.get(1))
    assertFalse(m.contains(0))
  }

  @Test
  def `duplicate keys last wins`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap("a" -> 1, "b" -> 2, "a" -> 99)
    assertEquals(2, m.size)
    assertEquals(Some(99), m.get("a"))
  }

  @Test(expected = classOf[NoSuchElementException])
  def `apply missing key throws`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap(1 -> 10)
    m.apply(999)
  }

  @Test
  def `combiner builds ZoneParHashMap`: Unit = Zone.acquire { implicit zone =>
    val cb = ZoneParHashMap.newCombiner[Int, Int]
    cb += ((1, 10))
    cb += ((2, 20))
    cb += ((3, 30))
    val m = cb.result()
    assertEquals(3, m.size)
    assertEquals(Some(10), m.get(1))
    assertEquals(Some(30), m.get(3))
  }

  @Test
  def `splitter split and iterate`: Unit = Zone.acquire { implicit zone =>
    val m = ZoneParHashMap(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")
    val sp = m.splitter
    val parts = sp.split
    assertTrue(parts.size >= 2)
    val allKeys = parts.flatMap(_.map(_._1).toList).sorted
    assertEquals(List(1, 2, 3, 4), allKeys.toList)
  }

  @Test
  def `large map lookups`: Unit = Zone.acquire { implicit zone =>
    val n = 10000
    val m = ZoneParHashMap.fromMap((0 until n).map(i => i -> (i * 7)).toMap)
    assertEquals(n, m.size)
    assertEquals(Some(0), m.get(0))
    assertEquals(Some(6993), m.get(999))
    assertEquals(Some(69993), m.get(9999))
    assertEquals(None, m.get(n))
  }
}
