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

import scala.scalanative.unsafe._
import scala.collection.mutable.ArrayBuffer

private[parallel] object ZoneChunkBuffer {
  final val DefaultChunkSize = 256
}

private[parallel] final class ZoneChunkBuffer[T: Tag](val chunkSize: Int)(implicit zone: Zone) {
  require(chunkSize > 0, "chunkSize must be positive")

  private val chunks = new ArrayBuffer[Ptr[T]]
  private var sz = 0

  def size: Int = sz

  def isEmpty: Boolean = sz == 0

  def addOne(elem: T): this.type = {
    if (sz % chunkSize == 0)
      chunks += alloc[T](chunkSize)
    chunks(sz / chunkSize)(sz % chunkSize) = elem
    sz += 1
    this
  }

  def clear(): Unit = {
    chunks.clear()
    sz = 0
  }

  def appendBuffer(other: ZoneChunkBuffer[T]): Unit = {
    if (other.sz == 0) return
    if (sz == 0) {
      chunks ++= other.chunks
      sz = other.sz
      return
    }
    if (chunkSize != other.chunkSize) {
      var i = 0
      while (i < other.sz) {
        addOne(other.at(i))
        i += 1
      }
      return
    }
    if (sz % chunkSize == 0) {
      chunks ++= other.chunks
      sz += other.sz
    } else {
      var i = 0
      while (i < other.sz) {
        addOne(other.at(i))
        i += 1
      }
    }
  }

  def at(idx: Int): T = {
    if (idx < 0 || idx >= sz)
      throw new IndexOutOfBoundsException(idx.toString)
    chunks(idx / chunkSize)(idx % chunkSize)
  }

  def copyTo(dest: Ptr[T], offset: Int): Int = {
    var out = offset
    var remaining = sz
    var chunkIndex = 0
    while (remaining > 0) {
      val chunk = chunks(chunkIndex)
      val len = if (remaining > chunkSize) chunkSize else remaining
      var i = 0
      while (i < len) {
        dest(out) = chunk(i)
        out += 1
        i += 1
      }
      remaining -= len
      chunkIndex += 1
    }
    out
  }

  def foreach(f: T => Unit): Unit = {
    var remaining = sz
    var chunkIndex = 0
    while (remaining > 0) {
      val chunk = chunks(chunkIndex)
      val len = if (remaining > chunkSize) chunkSize else remaining
      var i = 0
      while (i < len) {
        f(chunk(i))
        i += 1
      }
      remaining -= len
      chunkIndex += 1
    }
  }
}
