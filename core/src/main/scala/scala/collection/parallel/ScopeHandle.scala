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
  private[this] var children: List[ScopeHandle] = Nil
  private[this] var parent: ScopeHandle = null

  private[parallel] def this(parent: ScopeHandle) = {
    this()
    this.parent = parent
  }

  def isOpen: Boolean = open

  def ensureOpen(): Unit = {
    if (!open) throw new IllegalStateException("Collection scope is already closed")
  }

  private[parallel] def openWorker(): ScopeHandle = synchronized {
    ensureOpen()
    val child = new ScopeHandle(this)
    children = child :: children
    child
  }

  private[parallel] def isOwnedBy(owner: ScopeHandle): Boolean = parent eq owner

  private def workerClosed(child: ScopeHandle): Unit = synchronized {
    children = children.filterNot(_ eq child)
  }

  private[parallel] def close(): Unit = {
    val workersToClose = synchronized {
      if (!open) Nil
      else {
        open = false
        val ws = children
        children = Nil
        ws
      }
    }

    workersToClose.foreach(_.close())

    if (parent != null) parent.workerClosed(this)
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

  /** Executes `body` in a worker scope owned by `owner`.
   *
   *  Phase 2 semantics:
   *  - worker scopes are owned by exactly one parent scope
   *  - worker scopes close before their parent closes
   *  - parent close deterministically cascades to still-open workers
   */
  def withWorkerScope[R](owner: Scope)(body: Scope => R): R = {
    requireOpen(owner)
    val worker = new Scope(owner.handle.openWorker())
    try body(worker)
    finally worker.handle.close()
  }

  private[parallel] def isWorkerOf(worker: Scope, owner: Scope): Boolean =
    worker.handle.isOwnedBy(owner.handle)

  private[parallel] def requireOpen(scope: Scope): Unit = scope.handle.ensureOpen()
}
