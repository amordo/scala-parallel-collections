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
import scala.collection.parallel.{Combiner, SeqSplitter}
import scala.collection.mutable.ArrayBuffer

/** Immutable parallel vector backed by Zone-allocated off-heap memory.
 *
 *  Elements are stored in a contiguous off-heap array allocated from a
 *  [[scala.scalanative.unsafe.Zone]]. The Zone must remain open for the
 *  lifetime of this collection.
 *
 *  Derived operations (e.g. `map`, `filter`) return standard parallel
 *  collections. Use [[ZoneParVector$.newCombiner]] to build new
 *  `ZoneParVector` instances in parallel.
 *
 *  @tparam T the element type (must have an implicit `Tag[T]`)
 *
 *  @define Coll `ZoneParVector`
 *  @define coll zone parallel vector
 */
class ZoneParVector[T] private[immutable] (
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

  override def knownSize: Int = length

  override def seq: scala.Seq[T] = {
    val buf = new ArrayBuffer[T](length)
    var i = 0
    while (i < length) {
      buf += data(i)
      i += 1
    }
    buf.toIndexedSeq
  }

  def splitter: SeqSplitter[T] = new ZoneParVectorSplitter(0, length)

  override def stringPrefix = "ZoneParVector"

  class ZoneParVectorSplitter(var i: Int, val until: Int)
  extends SeqSplitter[T] {
    def hasNext: Boolean = i < until

    def next(): T = {
      val elem = data(i)
      i += 1
      elem
    }

    def remaining: Int = until - i

    def dup: SeqSplitter[T] = new ZoneParVectorSplitter(i, until)

    def psplit(sizes: Int*): scala.Seq[ZoneParVectorSplitter] = {
      var traversed = i
      val total = sizes.reduceLeft(_ + _)
      val left = remaining
      val allSizes = if (total >= left) sizes else sizes :+ (left - total)
      for (sz <- allSizes) yield {
        val start = traversed
        val end = (traversed + sz) min until
        traversed = end
        new ZoneParVectorSplitter(start, end)
      }
    }

    override def split: scala.Seq[ZoneParVectorSplitter] = {
      val left = remaining
      if (left >= 2) {
        val mid = left / 2
        scala.Seq(
          new ZoneParVectorSplitter(i, i + mid),
          new ZoneParVectorSplitter(i + mid, until))
      } else {
        scala.Seq(this)
      }
    }

    override def toString = s"ZoneParVectorSplitter($i, $until)"
  }
}

object ZoneParVector {

  /** Create a ZoneParVector from the given elements. */
  def apply[T: Tag](elems: T*)(implicit zone: Zone): ZoneParVector[T] = {
    val len = elems.length
    val data = alloc[T](len)
    var i = 0
    for (e <- elems) {
      data(i) = e
      i += 1
    }
    new ZoneParVector(data, len)
  }

  /** Create a ZoneParVector by copying elements from an existing sequence. */
  def fromSeq[T: Tag](seq: scala.Seq[T])(implicit zone: Zone): ZoneParVector[T] = {
    val len = seq.length
    val data = alloc[T](len)
    var i = 0
    val it = seq.iterator
    while (it.hasNext) {
      data(i) = it.next()
      i += 1
    }
    new ZoneParVector(data, len)
  }

  /** Create a ZoneParVector of `n` elements, each initialized to `elem`. */
  def fill[T: Tag](n: Int)(elem: => T)(implicit zone: Zone): ZoneParVector[T] = {
    val data = alloc[T](n)
    var i = 0
    while (i < n) {
      data(i) = elem
      i += 1
    }
    new ZoneParVector(data, n)
  }

  /** Create a ZoneParVector of `n` elements using index-based initialization. */
  def tabulate[T: Tag](n: Int)(f: Int => T)(implicit zone: Zone): ZoneParVector[T] = {
    val data = alloc[T](n)
    var i = 0
    while (i < n) {
      data(i) = f(i)
      i += 1
    }
    new ZoneParVector(data, n)
  }

  /** Create a combiner that allocates the result in the given Zone. */
  def newCombiner[T: Tag](implicit zone: Zone): Combiner[T, ZoneParVector[T]] =
    new ZoneParVectorCombiner[T]
}

private[immutable] class ZoneParVectorCombiner[T: Tag](implicit zone: Zone)
extends Combiner[T, ZoneParVector[T]] {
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

  def result(): ZoneParVector[T] = {
    val data = alloc[T](sz)
    var i = 0
    for (buf <- buffers; elem <- buf) {
      data(i) = elem
      i += 1
    }
    new ZoneParVector(data, sz)
  }

  def combine[U <: T, NewTo >: ZoneParVector[T]](other: Combiner[U, NewTo]): Combiner[U, NewTo] = {
    if (other eq this) this
    else {
      val that = other.asInstanceOf[ZoneParVectorCombiner[T]]
      sz += that.sz
      buffers ++= that.buffers
      this
    }
  }
}
