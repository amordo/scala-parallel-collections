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
package parallel.mutable

import scala.scalanative.unsafe._
import scala.collection.parallel.{Combiner, SeqSplitter}
import scala.collection.mutable.ArrayBuffer

/** Mutable parallel array backed by Zone-allocated off-heap memory.
 *
 *  Elements are stored in a contiguous off-heap array allocated from a
 *  [[scala.scalanative.unsafe.Zone]]. The Zone must remain open for the
 *  lifetime of this collection. Unlike [[parallel.immutable.ZoneParVector]],
 *  this collection supports in-place element updates.
 *
 *  @tparam T the element type (must have an implicit `Tag[T]`)
 *
 *  @define Coll `ZoneParArray`
 *  @define coll zone parallel array
 */
class ZoneParArray[T] private[mutable] (
  private[this] val data: Ptr[T],
  val length: Int
)(implicit elemTag: Tag[T])
extends ParSeq[T]
{
  def apply(idx: Int): T = {
    if (idx < 0 || idx >= length)
      throw new IndexOutOfBoundsException(idx.toString)
    data(idx)
  }

  def update(idx: Int, elem: T): Unit = {
    if (idx < 0 || idx >= length)
      throw new IndexOutOfBoundsException(idx.toString)
    data(idx) = elem
  }

  override def knownSize: Int = length

  override def seq: scala.collection.mutable.Seq[T] = {
    val buf = new ArrayBuffer[T](length)
    var i = 0
    while (i < length) {
      buf += data(i)
      i += 1
    }
    buf
  }

  def splitter: SeqSplitter[T] = new ZoneParArraySplitter(0, length)

  override def stringPrefix = "ZoneParArray"

  class ZoneParArraySplitter(var i: Int, val until: Int)
  extends SeqSplitter[T] {
    def hasNext: Boolean = i < until

    def next(): T = {
      val elem = data(i)
      i += 1
      elem
    }

    def remaining: Int = until - i

    def dup: SeqSplitter[T] = new ZoneParArraySplitter(i, until)

    def psplit(sizes: Int*): scala.Seq[ZoneParArraySplitter] = {
      var traversed = i
      val total = sizes.reduceLeft(_ + _)
      val left = remaining
      val allSizes = if (total >= left) sizes else sizes :+ (left - total)
      for (sz <- allSizes) yield {
        val start = traversed
        val end = (traversed + sz) min until
        traversed = end
        new ZoneParArraySplitter(start, end)
      }
    }

    override def split: scala.Seq[ZoneParArraySplitter] = {
      val left = remaining
      if (left >= 2) {
        val mid = left / 2
        scala.Seq(
          new ZoneParArraySplitter(i, i + mid),
          new ZoneParArraySplitter(i + mid, until))
      } else {
        scala.Seq(this)
      }
    }

    override def toString = s"ZoneParArraySplitter($i, $until)"
  }
}

object ZoneParArray {

  /** Create a ZoneParArray from the given elements. */
  def apply[T: Tag](elems: T*)(implicit zone: Zone): ZoneParArray[T] = {
    val len = elems.length
    val data = alloc[T](math.max(len, 1))
    var i = 0
    for (e <- elems) {
      data(i) = e
      i += 1
    }
    new ZoneParArray(data, len)
  }

  /** Create a ZoneParArray by copying elements from an existing sequence. */
  def fromSeq[T: Tag](seq: scala.Seq[T])(implicit zone: Zone): ZoneParArray[T] = {
    val len = seq.length
    val data = alloc[T](math.max(len, 1))
    var i = 0
    val it = seq.iterator
    while (it.hasNext) {
      data(i) = it.next()
      i += 1
    }
    new ZoneParArray(data, len)
  }

  /** Create a ZoneParArray of `n` elements, each initialized to `elem`. */
  def fill[T: Tag](n: Int)(elem: => T)(implicit zone: Zone): ZoneParArray[T] = {
    val data = alloc[T](math.max(n, 1))
    var i = 0
    while (i < n) {
      data(i) = elem
      i += 1
    }
    new ZoneParArray(data, n)
  }

  /** Create a ZoneParArray of `n` elements using index-based initialization. */
  def tabulate[T: Tag](n: Int)(f: Int => T)(implicit zone: Zone): ZoneParArray[T] = {
    val data = alloc[T](math.max(n, 1))
    var i = 0
    while (i < n) {
      data(i) = f(i)
      i += 1
    }
    new ZoneParArray(data, n)
  }

  /** Create a combiner that allocates the result in the given Zone. */
  def newCombiner[T: Tag](implicit zone: Zone): Combiner[T, ZoneParArray[T]] =
    new ZoneParArrayCombiner[T]
}

private[mutable] class ZoneParArrayCombiner[T: Tag](implicit zone: Zone)
extends Combiner[T, ZoneParArray[T]] {
  private var sz = 0
  private val buffers = new ArrayBuffer[ArrayBuffer[T]] += new ArrayBuffer[T]

  def size: Int = sz

  def addOne(elem: T): this.type = {
    buffers.last += elem
    sz += 1
    this
  }

  def clear(): Unit = {
    buffers.clear()
    buffers += new ArrayBuffer[T]
    sz = 0
  }

  def result(): ZoneParArray[T] = {
    val data = alloc[T](math.max(sz, 1))
    var i = 0
    for (buf <- buffers; elem <- buf) {
      data(i) = elem
      i += 1
    }
    new ZoneParArray(data, sz)
  }

  def combine[U <: T, NewTo >: ZoneParArray[T]](other: Combiner[U, NewTo]): Combiner[U, NewTo] = {
    if (other eq this) this
    else {
      val that = other.asInstanceOf[ZoneParArrayCombiner[T]]
      sz += that.sz
      buffers ++= that.buffers
      this
    }
  }
}
