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

/** Runtime scope handle used by scope-bound collection prototypes.
 *
 *  Phase 1 semantics:
 *  - instances are valid only while the scope is open
 *  - operations must fail fast after scope close
 *  - values must not be treated as persistent beyond scope boundaries
 */
final class ScopeHandle private[parallel] () extends Serializable {
  @volatile private[this] var open = true

  def isOpen: Boolean = open

  def ensureOpen(): Unit = {
    if (!open) throw new IllegalStateException("Collection scope is already closed")
  }

  private[parallel] def close(): Unit = {
    open = false
  }
}

/** Base trait for scope-bound collection experiments.
 *
 *  A collection that mixes this trait is not persistent by contract.
 */
trait ScopedCollection {
  def scope: ScopeHandle

  final def isScopeOpen: Boolean = scope.isOpen

  protected final def ensureScopeOpen(): Unit = scope.ensureOpen()
}

object ScopeHandle {
  /** Opaque scope token passed to builders/factories.
   *
   *  The token can be created only through [[withScope]].
   */
  final class Scope private[parallel] (private[parallel] val handle: ScopeHandle)

  /** Executes `body` inside a bounded collection scope.
   *
   *  All scoped collections created from the given token become invalid after
   *  the body returns.
   */
  def withScope[R](body: Scope => R): R = {
    val handle = new ScopeHandle
    val scope = new Scope(handle)
    try body(scope)
    finally handle.close()
  }

  private[parallel] def requireOpen(scope: Scope): Unit = scope.handle.ensureOpen()
}
