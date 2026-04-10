package scala.collection.parallel.immutable

import org.junit.Test
import org.junit.Assert._

import scala.scalanative.unsafe._

class ZoneParHashSetTest {

  @Test
  def `create from varargs and membership`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet(1, 2, 3, 4, 5)
    assertEquals(5, s.size)
    assertTrue(s.contains(1))
    assertTrue(s.contains(5))
    assertFalse(s.contains(6))
  }

  @Test
  def `apply is alias for contains`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet(10, 20, 30)
    assertTrue(s(10))
    assertFalse(s(99))
  }

  @Test
  def `fromSet`: Unit = Zone.acquire { implicit zone =>
    val src = Set("a", "b", "c")
    val s = ZoneParHashSet.fromSet(src)
    assertEquals(3, s.size)
    assertTrue(s.contains("a"))
    assertTrue(s.contains("c"))
    assertFalse(s.contains("d"))
  }

  @Test
  def `fromSeq deduplicates`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet.fromSeq(Vector(1, 2, 3, 2, 1))
    assertEquals(3, s.size)
    assertTrue(s.contains(1))
    assertTrue(s.contains(2))
    assertTrue(s.contains(3))
  }

  @Test
  def `parallel reduce`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet.fromSeq((1 to 100).toVector)
    val sum = s.reduce(_ + _)
    assertEquals(5050, sum)
  }

  @Test
  def `seq conversion`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet(1, 2, 3)
    val seq = s.seq
    assertEquals(3, seq.size)
    assertTrue(seq.contains(1))
    assertTrue(seq.contains(3))
  }

  @Test
  def `empty set`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet[Int]()
    assertEquals(0, s.size)
    assertFalse(s.contains(0))
  }

  @Test
  def `duplicate elements in apply`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet(1, 1, 2, 2, 3, 3)
    assertEquals(3, s.size)
  }

  @Test
  def `combiner builds ZoneParHashSet`: Unit = Zone.acquire { implicit zone =>
    val cb = ZoneParHashSet.newCombiner[Int]
    cb += 1
    cb += 2
    cb += 3
    cb += 2 // duplicate
    val s = cb.result()
    assertEquals(3, s.size)
    assertTrue(s.contains(1))
    assertTrue(s.contains(2))
    assertTrue(s.contains(3))
  }

  @Test
  def `splitter split and iterate`: Unit = Zone.acquire { implicit zone =>
    val s = ZoneParHashSet(10, 20, 30, 40)
    val sp = s.splitter
    val parts = sp.split
    assertTrue(parts.size >= 2)
    val all = parts.flatMap(_.toList).sorted
    assertEquals(List(10, 20, 30, 40), all.toList)
  }

  @Test
  def `large set contains`: Unit = Zone.acquire { implicit zone =>
    val n = 10000
    val s = ZoneParHashSet.fromSeq((0 until n).toVector)
    assertEquals(n, s.size)
    assertTrue(s.contains(0))
    assertTrue(s.contains(9999))
    assertFalse(s.contains(n))
  }
}
