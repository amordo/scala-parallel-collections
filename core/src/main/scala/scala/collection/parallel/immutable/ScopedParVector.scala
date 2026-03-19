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

import scala.collection.immutable.Vector
import scala.collection.parallel.ScopeHandle
import scala.collection.parallel.ScopedCollection
import scala.collection.parallel.SeqSplitter

/** Scope-bound ParVector analog (Phase 1).
 *
 *  This type is additive and does not change immutable.ParVector behavior.
 *  Instances are explicitly non-persistent by contract and become invalid when
 *  their owning scope closes.
 *
 *  Use [[materialize]] to cross the scope boundary safely.
 */
final class ScopedParVector[+T] private[immutable] (
  private[this] val vector: Vector[T],
  val scope: ScopeHandle,
  private[this] val start: Int,
  private[this] val end: Int
) extends Serializable with ScopedCollection {

  def apply(idx: Int): T = {
    ensureScopeOpen()
    val absolute = start + idx
    if (absolute < start || absolute >= end) throw new IndexOutOfBoundsException(idx.toString)
    vector(absolute)
  }

  def length: Int = {
    ensureScopeOpen()
    end - start
  }

  def knownSize: Int = {
    ensureScopeOpen()
    end - start
  }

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
        val res = vector(index)
        index += 1
        res
      }
    }
  }

  def splitter: SeqSplitter[T] = {
    ensureScopeOpen()
    new ScopedParVectorSplitter(start, end)
  }

  /** Materializes into persistent immutable.ParVector.
   *
   *  The returned value is heap-backed and can safely outlive the scope.
   */
  def materialize: ParVector[T] = {
    ensureScopeOpen()
    new ParVector(toVectorSnapshot)
  }

  /** Returns a stable immutable.Vector snapshot.
   *
   *  This method is equivalent to crossing the scope boundary intentionally.
   */
  def toVectorSnapshot: Vector[T] = {
    ensureScopeOpen()
    if (start == 0 && end == vector.length) vector
    else vector.slice(start, end)
  }

  private final class ScopedParVectorSplitter(private[this] var index: Int, private[this] val until: Int)
      extends SeqSplitter[T] {
    def hasNext: Boolean = {
      ensureScopeOpen()
      index < until
    }

    def next(): T = {
      ensureScopeOpen()
      if (index >= until) Iterator.empty.next()
      val elem = vector(index)
      index += 1
      elem
    }

    def remaining: Int = {
      ensureScopeOpen()
      until - index
    }

    def dup: SeqSplitter[T] = {
      ensureScopeOpen()
      new ScopedParVectorSplitter(index, until)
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
        b += new ScopedParVectorSplitter(cursor, cursor + takeSize)
        cursor += takeSize
        consumed += takeSize
      }

      b.result()
    }
  }
}

object ScopedParVector {
  def empty[T](scope: ScopeHandle.Scope): ScopedParVector[T] =
    fromVector(scope, Vector.empty)

  def fromVector[T](scope: ScopeHandle.Scope, vector: Vector[T]): ScopedParVector[T] = {
    ScopeHandle.requireOpen(scope)
    new ScopedParVector(vector, scope.handle, 0, vector.length)
  }
}
