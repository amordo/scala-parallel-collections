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
  val scope: ScopeHandle
) extends Serializable with ScopedCollection {

  def apply(idx: Int): T = {
    ensureScopeOpen()
    vector(idx)
  }

  def length: Int = {
    ensureScopeOpen()
    vector.length
  }

  def knownSize: Int = {
    ensureScopeOpen()
    vector.knownSize
  }

  def iterator: Iterator[T] = {
    ensureScopeOpen()
    vector.iterator
  }

  /** Materializes into persistent immutable.ParVector.
   *
   *  The returned value is heap-backed and can safely outlive the scope.
   */
  def materialize: ParVector[T] = {
    ensureScopeOpen()
    new ParVector(vector)
  }

  /** Returns a stable immutable.Vector snapshot.
   *
   *  This method is equivalent to crossing the scope boundary intentionally.
   */
  def toVectorSnapshot: Vector[T] = {
    ensureScopeOpen()
    vector
  }
}

object ScopedParVector {
  def empty[T](scope: ScopeHandle.Scope): ScopedParVector[T] =
    fromVector(scope, Vector.empty)

  def fromVector[T](scope: ScopeHandle.Scope, vector: Vector[T]): ScopedParVector[T] = {
    ScopeHandle.requireOpen(scope)
    new ScopedParVector(vector, scope.handle)
  }
}
