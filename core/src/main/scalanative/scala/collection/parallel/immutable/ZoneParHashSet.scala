/*
 * Scala (https://www.scala-lang.org)
 *
 * Copyright EPFL and Lightbend, Inc. dba Akka
 *
 * Licensed under Apache License 2.0
 * (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * See the NOTICE file distributed with this work for
 * additional information regarding copyright ownership.
 */

package scala
package collection
package parallel.immutable

import scala.scalanative.unsafe._
import scala.collection.parallel.{Combiner, IterableSplitter, ZoneChunkBuffer}

/** Immutable parallel hash set backed by Zone-allocated off-heap memory.
 *
 *  Elements are stored in a contiguous off-heap array allocated from a
 *  [[scala.scalanative.unsafe.Zone]]. An off-heap hash table provides O(1)
 *  amortized membership tests via open addressing with linear probing. The
 *  Zone must remain open for the lifetime of this collection.
 *
 *  @tparam T the element type (must have an implicit `Tag[T]`)
 *
 *  @define Coll `ZoneParHashSet`
 *  @define coll zone parallel hash set
 */
class ZoneParHashSet[T] private[immutable] (
  private[this] val elems: Ptr[T],
  private[this] val hashTable: Ptr[Int],
  private[this] val tableMask: Int,
  override val size: Int
)(implicit elemTag: Tag[T])
extends ParIterable[T]
{
  override def knownSize: Int = size

  /** Test whether this set contains the given element. O(1) amortized. */
  def contains(elem: T): Boolean = {
    if (size == 0) return false
    var pos = (elem.hashCode() & 0x7fffffff) & tableMask
    var entry = hashTable(pos)
    while (entry != 0) {
      if (elems(entry - 1) == elem) return true
      pos = (pos + 1) & tableMask
      entry = hashTable(pos)
    }
    false
  }

  /** Alias for [[contains]]. */
  def apply(elem: T): Boolean = contains(elem)

  override def seq: scala.collection.immutable.Set[T] = {
    val builder = scala.collection.immutable.Set.newBuilder[T]
    var i = 0
    while (i < size) {
      builder += elems(i)
      i += 1
    }
    builder.result()
  }

  def splitter: IterableSplitter[T] = new ZoneParHashSetSplitter(0, size)

  override def stringPrefix = "ZoneParHashSet"

  class ZoneParHashSetSplitter(var i: Int, val until: Int)
  extends IterableSplitter[T] {
    def hasNext: Boolean = i < until

    def next(): T = {
      val elem = elems(i)
      i += 1
      elem
    }

    def remaining: Int = until - i

    def dup: IterableSplitter[T] = new ZoneParHashSetSplitter(i, until)

    def split: scala.Seq[ZoneParHashSetSplitter] = {
      val left = remaining
      if (left >= 2) {
        val mid = left / 2
        scala.Seq(
          new ZoneParHashSetSplitter(i, i + mid),
          new ZoneParHashSetSplitter(i + mid, until))
      } else {
        scala.Seq(this)
      }
    }

    override def toString = s"ZoneParHashSetSplitter($i, $until)"
  }
}

object ZoneParHashSet {

  /** Create a ZoneParHashSet from the given elements. */
  def apply[T: Tag](elems: T*)(implicit zone: Zone): ZoneParHashSet[T] =
    fromSet(elems.toSet)

  /** Create a ZoneParHashSet from an existing set. */
  def fromSet[T: Tag](set: scala.collection.Set[T])(implicit zone: Zone): ZoneParHashSet[T] = {
    val sz = set.size
    val data = alloc[T](math.max(sz, 1))
    var i = 0
    for (e <- set) {
      data(i) = e
      i += 1
    }
    val (table, mask) = buildTable(data, sz)
    new ZoneParHashSet(data, table, mask, sz)
  }

  /** Create a ZoneParHashSet from a sequence, removing duplicates. */
  def fromSeq[T: Tag](seq: scala.Seq[T])(implicit zone: Zone): ZoneParHashSet[T] =
    fromSet(seq.toSet)

  /** Create a combiner that allocates the result in the given Zone. */
  def newCombiner[T: Tag](implicit zone: Zone): Combiner[T, ZoneParHashSet[T]] =
    new ZoneParHashSetCombiner[T]

  private[immutable] def buildTable[T: Tag](elems: Ptr[T], size: Int)(implicit zone: Zone): (Ptr[Int], Int) = {
    val tableCapacity = nextPowerOf2(math.max(size * 2, 16))
    val table = alloc[Int](tableCapacity) // zero-initialized by alloc
    val mask = tableCapacity - 1
    var i = 0
    while (i < size) {
      var pos = (elems(i).hashCode() & 0x7fffffff) & mask
      while (table(pos) != 0) {
        pos = (pos + 1) & mask
      }
      table(pos) = i + 1 // store index+1; 0 means empty
      i += 1
    }
    (table, mask)
  }

  private def nextPowerOf2(n: Int): Int = {
    var v = math.max(n, 16) - 1
    v |= v >> 1; v |= v >> 2; v |= v >> 4; v |= v >> 8; v |= v >> 16
    v + 1
  }
}

private[immutable] class ZoneParHashSetCombiner[T: Tag](implicit zone: Zone)
extends Combiner[T, ZoneParHashSet[T]] {
  private val buffer = new ZoneChunkBuffer[T](ZoneChunkBuffer.DefaultChunkSize)

  def size: Int = buffer.size

  def addOne(elem: T): this.type = {
    buffer.addOne(elem)
    this
  }

  def clear(): Unit = buffer.clear()

  def result(): ZoneParHashSet[T] = {
    val total = buffer.size
    val data = alloc[T](math.max(total, 1))
    val tableCapacity = nextPowerOf2(math.max(total * 2, 16))
    val table = alloc[Int](tableCapacity)
    val mask = tableCapacity - 1
    var unique = 0
    var i = 0
    while (i < total) {
      val elem = buffer.at(i)
      var pos = (elem.hashCode() & 0x7fffffff) & mask
      var entry = table(pos)
      var found = false
      while (entry != 0 && !found) {
        if (data(entry - 1) == elem) found = true
        else {
          pos = (pos + 1) & mask
          entry = table(pos)
        }
      }
      if (!found) {
        data(unique) = elem
        table(pos) = unique + 1
        unique += 1
      }
      i += 1
    }
    new ZoneParHashSet(data, table, mask, unique)
  }

  def combine[U <: T, NewTo >: ZoneParHashSet[T]](other: Combiner[U, NewTo]): Combiner[U, NewTo] = {
    if (other eq this) this
    else {
      val that = other.asInstanceOf[ZoneParHashSetCombiner[T]]
      buffer.appendBuffer(that.buffer)
      this
    }
  }

  private def nextPowerOf2(n: Int): Int = {
    var v = math.max(n, 16) - 1
    v |= v >> 1; v |= v >> 2; v |= v >> 4; v |= v >> 8; v |= v >> 16
    v + 1
  }
}
