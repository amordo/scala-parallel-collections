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

package scala.collection.parallel.immutable

import org.junit.Test
import org.junit.Assert._

import scala.collection.parallel.ScopeHandle
import scala.collection.parallel.TestSupport.assertThrows

class ScopedParVectorTest {

  @Test
  def scopedParVectorIsUsableWhileScopeIsOpen(): Unit = {
    ScopeHandle.withScope { scope =>
      val scoped = ScopedParVector.fromVector(scope, Vector(1, 2, 3))

      assertEquals(3, scoped.length)
      assertEquals(3, scoped.knownSize)
      assertEquals(2, scoped(1))
      assertEquals(List(1, 2, 3), scoped.iterator.toList)
      assertTrue(scoped.isScopeOpen)
    }
  }

  @Test
  def scopedParVectorFailsAfterScopeClose(): Unit = {
    var scoped: ScopedParVector[Int] = null

    ScopeHandle.withScope { scope =>
      scoped = ScopedParVector.fromVector(scope, Vector(1, 2, 3))
      assertEquals(3, scoped.length)
    }

    assertFalse(scoped.isScopeOpen)
    assertThrows[IllegalStateException](_ => true)(scoped.length)
    assertThrows[IllegalStateException](_ => true)(scoped(0))
    assertThrows[IllegalStateException](_ => true)(scoped.iterator)
  }

  @Test
  def materializedParVectorOutlivesScope(): Unit = {
    var persistent: ParVector[Int] = null

    ScopeHandle.withScope { scope =>
      val scoped = ScopedParVector.fromVector(scope, Vector(10, 20, 30))
      persistent = scoped.materialize
    }

    assertEquals(3, persistent.length)
    assertEquals(20, persistent(1))
    assertEquals(List(10, 20, 30), persistent.seq.toList)
  }

  @Test
  def cannotCreateFromClosedScope(): Unit = {
    var captured: ScopeHandle.Scope = null

    ScopeHandle.withScope { scope =>
      captured = scope
      assertEquals(0, ScopedParVector.empty[Int](scope).length)
    }

    assertThrows[IllegalStateException](_ => true) {
      ScopedParVector.empty[Int](captured)
    }
  }

  @Test
  def workerScopeClosesBeforeOwnerScope(): Unit = {
    var ownerScoped: ScopedParVector[Int] = null
    var workerScoped: ScopedParVector[Int] = null

    ScopeHandle.withScope { owner =>
      ownerScoped = ScopedParVector.fromVector(owner, Vector(1, 2, 3))

      ScopeHandle.withWorkerScope(owner) { worker =>
        workerScoped = ScopedParVector.fromVector(worker, Vector(4, 5))
        assertTrue(workerScoped.isScopeOpen)
        assertTrue(ownerScoped.isScopeOpen)
        assertEquals(2, workerScoped.length)
        assertEquals(3, ownerScoped.length)
      }

      assertFalse(workerScoped.isScopeOpen)
      assertThrows[IllegalStateException](_ => true)(workerScoped.length)
      assertTrue(ownerScoped.isScopeOpen)
      assertEquals(3, ownerScoped.length)
    }

    assertFalse(ownerScoped.isScopeOpen)
  }

  @Test
  def workerScopeTracksOwnership(): Unit = {
    ScopeHandle.withScope { owner =>
      ScopeHandle.withWorkerScope(owner) { worker =>
        assertTrue(ScopeHandle.isWorkerOf(worker, owner))
      }
    }
  }

  @Test
  def splitterSplitPreservesOrderAndCoverage(): Unit = {
    ScopeHandle.withScope { scope =>
      val scoped = ScopedParVector.fromVector(scope, Vector(1, 2, 3, 4, 5, 6, 7, 8))

      val parts = scoped.splitter.split
      val flattened = parts.iterator.flatMap(_.toList).toList

      assertEquals(List(1, 2, 3, 4, 5, 6, 7, 8), flattened)
      assertTrue(parts.nonEmpty)
    }
  }

  @Test
  def splitterPsplitRespectsRequestedSizes(): Unit = {
    ScopeHandle.withScope { scope =>
      val scoped = ScopedParVector.fromVector(scope, Vector(1, 2, 3, 4, 5, 6))

      val parts = scoped.splitter.psplit(2, 3, 10, 1)
      val collected = parts.map(_.toList).toList

      assertEquals(List(1, 2), collected(0))
      assertEquals(List(3, 4, 5), collected(1))
      assertEquals(List(6), collected(2))
      assertEquals(Nil, collected(3))
      assertEquals(List(1, 2, 3, 4, 5, 6), collected.flatten)
    }
  }
}
