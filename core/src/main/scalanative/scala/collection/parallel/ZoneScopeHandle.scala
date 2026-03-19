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

import scala.scalanative.unsafe.Zone

/** Native-only scope that pairs ScopeHandle ownership with an unsafe.Zone.
 *
 *  The zone lifetime is bounded by withZoneScope/withWorkerZoneScope.
 */
final class ZoneScopeHandle private[parallel] (
  val scope: ScopeHandle.Scope,
  private[parallel] val zone: Zone
)

object ZoneScopeHandle {
  def withZoneScope[R](body: ZoneScopeHandle => R): R =
    Zone.acquire { implicit z =>
      ScopeHandle.withScope { scope =>
        body(new ZoneScopeHandle(scope, z))
      }
    }

  def withWorkerZoneScope[R](owner: ZoneScopeHandle)(body: ZoneScopeHandle => R): R = {
    ScopeHandle.requireOpen(owner.scope)
    ScopeHandle.withWorkerScope(owner.scope) { workerScope =>
      Zone.acquire { implicit workerZone =>
        body(new ZoneScopeHandle(workerScope, workerZone))
      }
    }
  }
}
