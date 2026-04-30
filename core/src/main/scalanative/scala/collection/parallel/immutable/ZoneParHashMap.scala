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

/** Immutable parallel hash map backed by Zone-allocated off-heap memory.
 *
 *  Keys and values are stored in contiguous off-heap arrays allocated from a
 *  [[scala.scalanative.unsafe.Zone]]. An off-heap hash table provides O(1)
 *  amortized lookups via open addressing with linear probing. The Zone must
 *  remain open for the lifetime of this collection.
 *
 *  @tparam K the key type (must have an implicit `Tag[K]`)
 *  @tparam V the value type (must have an implicit `Tag[V]`)
 *
 *  @define Coll `ZoneParHashMap`
 *  @define coll zone parallel hash map
 */
class ZoneParHashMap[K, V] private[immutable] (
  private[this] val keys: Ptr[K],
  private[this] val values: Ptr[V],
  private[this] val hashTable: Ptr[Int],
  private[this] val tableMask: Int,
  override val size: Int
)(implicit keyTag: Tag[K], valTag: Tag[V])
extends ParIterable[(K, V)]
{
  override def knownSize: Int = size

  /** Look up a value by key. O(1) amortized. */
  def get(key: K): Option[V] = {
    if (size == 0) return None
    var pos = (key.hashCode() & 0x7fffffff) & tableMask
    var entry = hashTable(pos)
    while (entry != 0) {
      val idx = entry - 1
      if (keys(idx) == key) return Some(values(idx))
      pos = (pos + 1) & tableMask
      entry = hashTable(pos)
    }
    None
  }

  /** Look up a value by key, throwing if not found. */
  def apply(key: K): V = get(key) match {
    case Some(v) => v
    case None    => throw new NoSuchElementException("key not found: " + key)
  }

  /** Test whether this map contains the given key. */
  def contains(key: K): Boolean = get(key).isDefined

  override def seq: scala.collection.immutable.Iterable[(K, V)] = {
    val builder = scala.collection.immutable.Vector.newBuilder[(K, V)]
    var i = 0
    while (i < size) {
      builder += ((keys(i), values(i)))
      i += 1
    }
    builder.result()
  }

  def splitter: IterableSplitter[(K, V)] = new ZoneParHashMapSplitter(0, size)

  override def stringPrefix = "ZoneParHashMap"

  class ZoneParHashMapSplitter(var i: Int, val until: Int)
  extends IterableSplitter[(K, V)] {
    def hasNext: Boolean = i < until

    def next(): (K, V) = {
      val pair = (keys(i), values(i))
      i += 1
      pair
    }

    def remaining: Int = until - i

    def dup: IterableSplitter[(K, V)] = new ZoneParHashMapSplitter(i, until)

    def split: scala.Seq[ZoneParHashMapSplitter] = {
      val left = remaining
      if (left >= 2) {
        val mid = left / 2
        scala.Seq(
          new ZoneParHashMapSplitter(i, i + mid),
          new ZoneParHashMapSplitter(i + mid, until))
      } else {
        scala.Seq(this)
      }
    }

    override def toString = s"ZoneParHashMapSplitter($i, $until)"
  }
}

object ZoneParHashMap {

  /** Create a ZoneParHashMap from key-value pairs. */
  def apply[K: Tag, V: Tag](entries: (K, V)*)(implicit zone: Zone): ZoneParHashMap[K, V] =
    fromMap(entries.toMap)

  /** Create a ZoneParHashMap from an existing map. */
  def fromMap[K: Tag, V: Tag](map: scala.collection.Map[K, V])(implicit zone: Zone): ZoneParHashMap[K, V] = {
    val sz = map.size
    val ks = alloc[K](math.max(sz, 1))
    val vs = alloc[V](math.max(sz, 1))
    var i = 0
    for ((k, v) <- map) {
      ks(i) = k
      vs(i) = v
      i += 1
    }
    val (table, mask) = buildTable(ks, sz)
    new ZoneParHashMap(ks, vs, table, mask, sz)
  }

  /** Create a combiner that allocates the result in the given Zone. */
  def newCombiner[K: Tag, V: Tag](implicit zone: Zone): Combiner[(K, V), ZoneParHashMap[K, V]] =
    new ZoneParHashMapCombiner[K, V]

  private[immutable] def buildTable[K](keys: Ptr[K], size: Int)(implicit zone: Zone, keyTag: Tag[K]): (Ptr[Int], Int) = {
    val tableCapacity = nextPowerOf2(math.max(size * 2, 16))
    val table = alloc[Int](tableCapacity) // zero-initialized by alloc
    val mask = tableCapacity - 1
    var i = 0
    while (i < size) {
      var pos = (keys(i).hashCode() & 0x7fffffff) & mask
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

private[immutable] class ZoneParHashMapCombiner[K: Tag, V: Tag](implicit zone: Zone)
extends Combiner[(K, V), ZoneParHashMap[K, V]] {
  private val keyBuffer = new ZoneChunkBuffer[K](ZoneChunkBuffer.DefaultChunkSize)
  private val valueBuffer = new ZoneChunkBuffer[V](ZoneChunkBuffer.DefaultChunkSize)

  def size: Int = keyBuffer.size

  def addOne(elem: (K, V)): this.type = {
    keyBuffer.addOne(elem._1)
    valueBuffer.addOne(elem._2)
    this
  }

  def clear(): Unit = {
    keyBuffer.clear()
    valueBuffer.clear()
  }

  def result(): ZoneParHashMap[K, V] = {
    val total = keyBuffer.size
    val ks = alloc[K](math.max(total, 1))
    val vs = alloc[V](math.max(total, 1))
    val tableCapacity = nextPowerOf2(math.max(total * 2, 16))
    val table = alloc[Int](tableCapacity)
    val mask = tableCapacity - 1
    var unique = 0
    var i = 0
    while (i < total) {
      val k = keyBuffer.at(i)
      val v = valueBuffer.at(i)
      var pos = (k.hashCode() & 0x7fffffff) & mask
      var entry = table(pos)
      var found = false
      while (entry != 0 && !found) {
        val idx = entry - 1
        if (ks(idx) == k) {
          vs(idx) = v
          found = true
        } else {
          pos = (pos + 1) & mask
          entry = table(pos)
        }
      }
      if (!found) {
        ks(unique) = k
        vs(unique) = v
        table(pos) = unique + 1
        unique += 1
      }
      i += 1
    }
    new ZoneParHashMap(ks, vs, table, mask, unique)
  }

  def combine[U <: (K, V), NewTo >: ZoneParHashMap[K, V]](other: Combiner[U, NewTo]): Combiner[U, NewTo] = {
    if (other eq this) this
    else {
      val that = other.asInstanceOf[ZoneParHashMapCombiner[K, V]]
      keyBuffer.appendBuffer(that.keyBuffer)
      valueBuffer.appendBuffer(that.valueBuffer)
      this
    }
  }

  private def nextPowerOf2(n: Int): Int = {
    var v = math.max(n, 16) - 1
    v |= v >> 1; v |= v >> 2; v |= v >> 4; v |= v >> 8; v |= v >> 16
    v + 1
  }
}
