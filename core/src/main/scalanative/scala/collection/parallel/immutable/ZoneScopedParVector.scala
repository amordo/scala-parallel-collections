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
package parallel
package immutable

import scala.collection.parallel.ScopeHandle
import scala.collection.parallel.SeqSplitter
import scala.collection.parallel.ZoneScopeHandle
import scala.scalanative.unsafe.{Ptr, Tag, Zone, alloc}

/** Native-only Zone-backed ParVector analog.
 *
 *  Data is stored in unsafe.Zone memory and is therefore valid only while
 *  the owning ZoneScopeHandle is open.
 */
final class ZoneScopedParVector[T] private[immutable] (
  private[this] val data: Ptr[T],
  private[this] val start: Int,
  private[this] val end: Int,
  val scope: ScopeHandle,
  private[this] val elementTag: Tag[T]
) extends Serializable {

  private implicit val tag: Tag[T] = elementTag

  def isScopeOpen: Boolean = scope.isOpen

  private def ensureScopeOpen(): Unit = scope.ensureOpen()

  def apply(idx: Int): T = {
    ensureScopeOpen()
    val absolute = start + idx
    if (absolute < start || absolute >= end) throw new IndexOutOfBoundsException(idx.toString)
    data(absolute)
  }

  def length: Int = {
    ensureScopeOpen()
    end - start
  }

  def knownSize: Int = length

  def iterator: Iterator[T] = {
    ensureScopeOpen()
    new Iterator[T] {
      private[this] var index = start

      def hasNext: Boolean = {
        ensureScopeOpen()
        index < end
      }

      def next(): T = {
        ensureScopeOpen()
        if (index >= end) Iterator.empty.next()
        val elem = data(index)
        index += 1
        elem
      }
    }
  }

  def splitter: SeqSplitter[T] = {
    ensureScopeOpen()
    new ZoneScopedParVectorSplitter(start, end)
  }

  def toVectorSnapshot: Vector[T] = {
    ensureScopeOpen()
    val b = Vector.newBuilder[T]
    b.sizeHint(length)
    var i = start
    while (i < end) {
      b += data(i)
      i += 1
    }
    b.result()
  }

  def materialize: ParVector[T] = new ParVector(toVectorSnapshot)

  private final class ZoneScopedParVectorSplitter(private[this] var index: Int, private[this] val until: Int)
      extends SeqSplitter[T] {
    def hasNext: Boolean = {
      ensureScopeOpen()
      index < until
    }

    def next(): T = {
      ensureScopeOpen()
      if (index >= until) Iterator.empty.next()
      val elem = data(index)
      index += 1
      elem
    }

    def remaining: Int = {
      ensureScopeOpen()
      until - index
    }

    def dup: SeqSplitter[T] = {
      ensureScopeOpen()
      new ZoneScopedParVectorSplitter(index, until)
    }

    def split: scala.collection.immutable.Seq[SeqSplitter[T]] = {
      val rem = remaining
      if (rem >= 2) psplit(rem / 2, rem - rem / 2)
      else scala.collection.immutable.Seq(this)
    }

    def psplit(sizes: Int*): scala.Seq[SeqSplitter[T]] = {
      ensureScopeOpen()
      val rem = until - index
      var consumed = 0
      var cursor = index
      val b = scala.collection.immutable.Vector.newBuilder[SeqSplitter[T]]

      sizes.foreach { requested =>
        val takeSize = math.max(0, math.min(requested, rem - consumed))
        b += new ZoneScopedParVectorSplitter(cursor, cursor + takeSize)
        cursor += takeSize
        consumed += takeSize
      }

      b.result()
    }
  }
}

object ZoneScopedParVector {
  def empty[T](scope: ZoneScopeHandle)(implicit tag: Tag[T]): ZoneScopedParVector[T] =
    fromSeq(scope, Nil)

  def fromSeq[T](scope: ZoneScopeHandle, elems: scala.collection.IterableOnce[T])(implicit tag: Tag[T]): ZoneScopedParVector[T] = {
    ScopeHandle.requireOpen(scope.scope)
    implicit val z: Zone = scope.zone

    val vector = elems.iterator.toVector
    val ptr = alloc[T](vector.length)
    var i = 0
    while (i < vector.length) {
      ptr(i) = vector(i)
      i += 1
    }

    new ZoneScopedParVector(ptr, 0, vector.length, scope.scope.handle, tag)
  }
}
