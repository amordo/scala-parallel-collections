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
}
