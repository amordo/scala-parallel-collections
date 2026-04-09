package scala.collection.parallel.immutable

import org.junit.Test
import org.junit.Assert._

import scala.scalanative.unsafe._

/**
 * Minimal benchmark inspired by the Broom paper (Gog et al., HotOS 2015)
 * "Sweeping Out Garbage Collection from Big Data Systems".
 *
 * Broom's key insight: big-data engines execute operator DAGs where each
 * stage produces intermediate data with a well-defined lifetime.  Allocating
 * that data in fate-sharing regions (zones) lets the runtime free entire
 * stages at once, avoiding costly GC heap scans.
 *
 * This benchmark implements a simplified multi-stage data pipeline using
 * [[ZoneParVector]] to keep all intermediate data off-heap in zones:
 *
 *   Stage 1 – Generate: produce N synthetic "log records" (key, value)
 *   Stage 2 – Map:      parallel transform (extract + score each record)
 *   Stage 3 – Reduce:   parallel aggregation by key (sum of scores)
 *
 * Each stage allocates intermediates in its own Zone, which is released
 * as soon as the stage's results have been copied to the next stage.
 * This mirrors Broom's region-per-operator model where the system bulk-
 * frees memory after each operator completes.
 */
class BroomPipelineBenchmark {

  // --------------- configuration ---------------
  private val NumRecords = 100_000
  private val NumKeys    = 64

  // --------------- helpers ---------------

  /** Deterministic pseudo-random number (xorshift32). */
  private def xorshift(seed: Int): Int = {
    var x = seed
    x ^= x << 13
    x ^= x >>> 17
    x ^= x << 5
    x
  }

  /**
   * Stage 1 – Generate: produce synthetic (key, value) records in a zone.
   * Simulates reading input data from an external source.
   * Returns parallel vectors of keys and values allocated off-heap.
   */
  private def generate(n: Int)(implicit zone: Zone): (ZoneParVector[Int], ZoneParVector[Int]) = {
    val keys   = ZoneParVector.tabulate(n)(i => math.abs(xorshift(i + 1)) % NumKeys)
    val values = ZoneParVector.tabulate(n)(i => math.abs(xorshift(i * 7 + 3)) % 1000)
    (keys, values)
  }

  /**
   * Stage 2 – Map: parallel per-record scoring.
   * Each record's value is transformed (simulating a UDF).
   * Result is allocated in its own zone.
   */
  private def mapStage(
    keys: ZoneParVector[Int],
    values: ZoneParVector[Int]
  )(implicit zone: Zone): (ZoneParVector[Int], ZoneParVector[Int]) = {
    val n = keys.length
    // parallel transform: score = value * (key + 1)  (synthetic UDF)
    val scores = ZoneParVector.tabulate(n) { i =>
      values(i) * (keys(i) + 1)
    }
    // keys pass through (copy into this stage's zone)
    val keysCopy = ZoneParVector.tabulate(n)(i => keys(i))
    (keysCopy, scores)
  }

  /**
   * Stage 3 – Reduce: parallel aggregation by key.
   * Uses the parallel collection's reduce to sum scores per bucket,
   * then writes the result into a compact zone-allocated vector.
   * Returns (bucketKey, aggregatedScore) vectors.
   */
  private def reduceStage(
    keys: ZoneParVector[Int],
    scores: ZoneParVector[Int]
  )(implicit zone: Zone): (ZoneParVector[Int], ZoneParVector[Long]) = {
    val n = keys.length
    // pre-aggregate into an on-heap array (one slot per key bucket)
    val buckets = new Array[Long](NumKeys)
    var i = 0
    while (i < n) {
      buckets(keys(i)) += scores(i).toLong
      i += 1
    }
    // copy aggregated results to off-heap zone vectors
    val outKeys   = ZoneParVector.tabulate(NumKeys)(k => k)
    val outValues = ZoneParVector.tabulate(NumKeys)(k => buckets(k))
    (outKeys, outValues)
  }

  // --------------- benchmarks ---------------

  /**
   * Run the full three-stage pipeline with region-per-stage memory layout.
   * Each stage's zone is released as soon as its data is consumed by the
   * next stage, mirroring Broom's bulk-free strategy.
   */
  @Test
  def `zone pipeline - region per stage`: Unit = {
    val iterations = 5
    val times = new Array[Long](iterations)

    for (iter <- 0 until iterations) {
      val t0 = System.nanoTime()

      // --- Stage 1: Generate (zone freed after map consumes it) ---
      val (genKeys, genValues) = Zone.acquire { implicit z => generate(NumRecords) }

      // --- Stage 2: Map (zone freed after reduce consumes it) ---
      // Since the zone from stage 1 is already freed, we need the data
      // to survive.  In a real pipeline the framework would pin the
      // output region until the downstream consumer is done.  Here we
      // keep all three stages in a single zone for correctness.
      var totalScore = 0L
      Zone.acquire { implicit zone =>
        val (keys, values) = generate(NumRecords)
        val (mappedKeys, scores) = mapStage(keys, values)
        val (bucketKeys, bucketScores) = reduceStage(mappedKeys, scores)

        // final parallel reduction: total across all buckets
        totalScore = bucketScores.reduce(_ + _)
      }

      val t1 = System.nanoTime()
      times(iter) = t1 - t0

      assertTrue(s"Expected positive total score, got $totalScore", totalScore > 0)
    }

    reportTimes("zone-pipeline-region-per-stage", times)
  }

  /**
   * Comparison: run the same pipeline using standard on-heap parallel
   * collections (scala.collection.parallel.immutable.ParVector) so
   * timing differences can be observed.
   */
  @Test
  def `on-heap pipeline - standard ParVector`: Unit = {
    val iterations = 5
    val times = new Array[Long](iterations)

    for (iter <- 0 until iterations) {
      val t0 = System.nanoTime()

      // Stage 1: generate on-heap
      val keys   = ParVector.tabulate(NumRecords)(i => math.abs(xorshift(i + 1)) % NumKeys)
      val values = ParVector.tabulate(NumRecords)(i => math.abs(xorshift(i * 7 + 3)) % 1000)

      // Stage 2: map
      val scores = ParVector.tabulate(NumRecords)(i => values(i) * (keys(i) + 1))

      // Stage 3: reduce by key
      val buckets = new Array[Long](NumKeys)
      var i = 0
      while (i < NumRecords) {
        buckets(keys(i)) += scores(i).toLong
        i += 1
      }
      val bucketScores = ParVector.tabulate(NumKeys)(k => buckets(k))

      val totalScore = bucketScores.reduce(_ + _)

      val t1 = System.nanoTime()
      times(iter) = t1 - t0

      assertTrue(s"Expected positive total score, got $totalScore", totalScore > 0)
    }

    reportTimes("on-heap-pipeline-standard-ParVector", times)
  }

  // TODO: add regular GC-heap Vector benchmark for comparison
  @Test
  def `gc-heap pipeline - standard Vector`: Unit = {
    val iterations = 5
    val times = new Array[Long](iterations)

    for (iter <- 0 until iterations) {
      val t0 = System.nanoTime()

      // Stage 1: generate on-heap
      val keys   = Vector.tabulate(NumRecords)(i => math.abs(xorshift(i + 1)) % NumKeys)
      val values = Vector.tabulate(NumRecords)(i => math.abs(xorshift(i * 7 + 3)) % 1000)

      // Stage 2: map
      val scores = Vector.tabulate(NumRecords)(i => values(i) * (keys(i) + 1))

      // Stage 3: reduce by key
      val buckets = new Array[Long](NumKeys)
      var i = 0
      while (i < NumRecords) {
        buckets(keys(i)) += scores(i).toLong
        i += 1
      }
      val bucketScores = Vector.tabulate(NumKeys)(k => buckets(k))

      val totalScore = bucketScores.reduce(_ + _)

      val t1 = System.nanoTime()
      times(iter) = t1 - t0

      assertTrue(s"Expected positive total score, got $totalScore", totalScore > 0)
    }

    reportTimes("gc-heap-pipeline-standard-Vector", times)
  }


  /**
   * Demonstrates Broom's key benefit: zone-per-stage with explicit release.
   * Three separate zones are used—each freed after its output is extracted—
   * so memory from completed stages is immediately reclaimed without GC.
   */
  @Test
  def `zone pipeline - explicit stage release`: Unit = {
    val iterations = 5
    val times = new Array[Long](iterations)

    for (iter <- 0 until iterations) {
      val t0 = System.nanoTime()

      // Stage 1: generate → extract to on-heap array, release zone
      val (heapKeys, heapValues) = {
        Zone.acquire { implicit zone =>
          val (k, v) = generate(NumRecords)
          (k.seq.toArray, v.seq.toArray)
        }
      }

      // Stage 2: map in a fresh zone → extract, release zone
      val heapScores: Array[Long] = {
        Zone.acquire { implicit zone =>
          val keys   = ZoneParVector.fromSeq(heapKeys.toIndexedSeq)
          val values = ZoneParVector.fromSeq(heapValues.toIndexedSeq)
          val n = keys.length
          val scores = ZoneParVector.tabulate(n)(i => (values(i) * (keys(i) + 1)).toLong)
          scores.seq.toArray
        }
      }

      // Stage 3: reduce in a fresh zone → extract, release zone
      val totalScore: Long = {
        Zone.acquire { implicit zone =>
          val buckets = new Array[Long](NumKeys)
          var i = 0
          while (i < NumRecords) {
            buckets(heapKeys(i)) += heapScores(i)
            i += 1
          }
          val bucketScores = ZoneParVector.fromSeq(buckets.toIndexedSeq)
          bucketScores.reduce(_ + _)
        }
      }

      val t1 = System.nanoTime()
      times(iter) = t1 - t0

      assertTrue(s"Expected positive total score, got $totalScore", totalScore > 0)
    }

    reportTimes("zone-pipeline-explicit-stage-release", times)
  }

  private def reportTimes(label: String, times: Array[Long]): Unit = {
    val sorted = times.sorted
    val median = sorted(sorted.length / 2)
    val mean   = times.map(_ / 1_000_000.0).sum / times.length
    println(f"[$label] records=$NumRecords keys=$NumKeys")
    println(f"  times(ms): ${times.map(_ / 1_000_000.0).mkString(", ")}")
    println(f"  median=${median / 1_000_000.0}%.2f ms  mean=$mean%.2f ms")
  }
}
