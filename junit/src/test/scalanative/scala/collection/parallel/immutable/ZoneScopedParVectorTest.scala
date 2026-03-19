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

import org.junit.Assert._
import org.junit.Test

import scala.collection.parallel.TestSupport.assertThrows
import scala.collection.parallel.ScopeHandle
import scala.collection.parallel.ZoneScopeHandle
import scala.scalanative.unsafe.Zone

class ZoneScopedParVectorTest {

  @Test
  def minimalZoneAcquireConstruction(): Unit = {
    Zone.acquire { implicit z =>
      ScopeHandle.withScope { scope =>
        val zs = new ZoneScopeHandle(scope, z)
        val zv = ZoneScopedParVector.fromSeq(zs, Seq(1, 2, 3, 4, 5))
        assertEquals(List(1, 2, 3, 4, 5), zv.iterator.toList)
      }
    }
  }

  @Test
  def zoneScopedParVectorIsUsableWhileScopeIsOpen(): Unit = {
    ZoneScopeHandle.withZoneScope { scope =>
      val scoped = ZoneScopedParVector.fromSeq(scope, Vector(1, 2, 3))

      assertEquals(3, scoped.length)
      assertEquals(3, scoped.knownSize)
      assertEquals(2, scoped(1))
      assertEquals(List(1, 2, 3), scoped.iterator.toList)
      assertTrue(scoped.isScopeOpen)
    }
  }

  @Test
  def zoneScopedParVectorFailsAfterScopeClose(): Unit = {
    var scoped: ZoneScopedParVector[Int] = null

    ZoneScopeHandle.withZoneScope { scope =>
      scoped = ZoneScopedParVector.fromSeq(scope, Vector(1, 2, 3))
      assertEquals(3, scoped.length)
    }

    assertFalse(scoped.isScopeOpen)
    assertThrows[IllegalStateException](_ => true)(scoped.length)
    assertThrows[IllegalStateException](_ => true)(scoped(0))
    assertThrows[IllegalStateException](_ => true)(scoped.iterator)
  }

  @Test
  def zoneScopedParVectorMaterializesToPersistentParVector(): Unit = {
    var persistent: ParVector[Int] = null

    ZoneScopeHandle.withZoneScope { scope =>
      val scoped = ZoneScopedParVector.fromSeq(scope, Vector(10, 20, 30))
      persistent = scoped.materialize
    }

    assertEquals(3, persistent.length)
    assertEquals(20, persistent(1))
    assertEquals(List(10, 20, 30), persistent.seq.toList)
  }

  @Test
  def zoneSplitterPsplitRespectsRequestedSizes(): Unit = {
    ZoneScopeHandle.withZoneScope { scope =>
      val scoped = ZoneScopedParVector.fromSeq(scope, Vector(1, 2, 3, 4, 5, 6))

      val parts = scoped.splitter.psplit(2, 3, 10, 1)
      val collected = parts.map(_.toList).toList

      assertEquals(List(1, 2), collected(0))
      assertEquals(List(3, 4, 5), collected(1))
      assertEquals(List(6), collected(2))
      assertEquals(Nil, collected(3))
      assertEquals(List(1, 2, 3, 4, 5, 6), collected.flatten)
    }
  }

  @Test
  def workerZoneScopeClosesBeforeOwnerScope(): Unit = {
    var ownerScoped: ZoneScopedParVector[Int] = null
    var workerScoped: ZoneScopedParVector[Int] = null

    ZoneScopeHandle.withZoneScope { owner =>
      ownerScoped = ZoneScopedParVector.fromSeq(owner, Vector(1, 2, 3))

      ZoneScopeHandle.withWorkerZoneScope(owner) { worker =>
        workerScoped = ZoneScopedParVector.fromSeq(worker, Vector(4, 5))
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
}
