package spark.kotlin.benchmark

import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import spark.kotlin.arrow.resolveConstructor
import spark.kotlin.reflect.ReflectionCache
import spark.kotlin.serialization.SerializationCache
import java.io.File
import java.lang.management.GarbageCollectorMXBean
import java.lang.management.ManagementFactory
import kotlin.random.Random
import kotlin.reflect.typeOf
import kotlinx.serialization.Serializable
import kotlinx.serialization.serializer
import kotlin.system.measureNanoTime

/**
 * Unified GC-pressure/noise/oddities comparison across all three caches
 * (ReflectionCache, SerializationCache, ArrowDecoder's resolveConstructor),
 * built to test a specific hypothesis raised while investigating why arrow
 * and reflect's cache measurements were ~2-3x noisier than serialize's in
 * one particular run while serialize's own numbers barely moved: is that
 * difference actually attributable to GC pressure, given arrow/reflect both
 * use kotlin.reflect (KType/KClass) underneath while kotlinx.serialization's
 * whole design point is generating serializers at compile time, avoiding
 * runtime reflection?
 *
 * Deliberately ONE test class covering all three backends together, not
 * three separate files -- the whole point is direct, interleaved,
 * within-the-same-run comparison, not three independent runs that happen to
 * be comparable. This also deliberately guards against the exact confound
 * just found in the cache-stability investigation: if backends were measured
 * "all of A, then all of B, then all of C", any execution-order-correlated
 * noise (thermal ramp, background process, JVM/GC state drift over a long
 * run) would masquerade as a backend-specific difference. Here, every
 * (backend, batch) measurement is drawn from one shuffled, fixed-seed work
 * list built up front -- no backend is systematically first or last.
 *
 * ## What "GC pressure" actually means here, measured directly, not inferred
 *
 * java.lang.management.GarbageCollectorMXBean exposes real, cumulative
 * getCollectionCount()/getCollectionTime() per GC generation. Snapshotting
 * these immediately before and after each measured batch gives a genuine
 * per-batch GC delta -- not a proxy inferred from latency variance, an
 * actual count of "did a collection happen during this window, and how long
 * did it take." Summed across GC beans (young + old gen) for a total.
 *
 * ## Batch size choice
 *
 * 100 ops/batch, 2000 batches per backend: small enough that most batches
 * will have zero GC events (letting GC-during vs GC-free batches be cleanly
 * separated for direct comparison), large enough that MXBean snapshot
 * overhead itself (a few hundred ns) doesn't dominate the measured time.
 *
 * ## What this test does NOT assert
 *
 * This is deliberately diagnostic, not a pass/fail correctness test like
 * the O(1) cache-stability suite. It collects raw per-batch data (backend,
 * time, GC count delta, GC time delta) for GCPressureAnalysis.ipynb to
 * analyze -- comparing GC-event rates, GC-during vs GC-free latency
 * distributions, and total GC time attributable to each backend's cache
 * across the same fixed number of real lookups. Only a basic sanity check
 * (deltas are never negative) is asserted here.
 *
 * Output: test-results/benchmarking-results/gc-pressure-<ts>.csv
 */
class GcPressureNoiseOddityTest {
    data class ComplexType(
        val id: Int,
        val name: String,
        val description: String,
        val value: Double,
        val active: Boolean,
        val tags: List<String>,
        val metadata: Map<String, Int>,
    )

    @Serializable
    data class SerializableComplexType(
        val id: Int,
        val name: String,
        val description: String,
        val value: Double,
        val active: Boolean,
        val tags: List<String>,
        val metadata: Map<String, Int>,
    )

    private data class WorkPoint(val backend: String, val batchIndex: Int)

    @Suppress("UNUSED_PARAMETER")
    private fun blackhole(value: Any?) = Unit

    private val gcBeans: List<GarbageCollectorMXBean> = ManagementFactory.getGarbageCollectorMXBeans()

    private data class GcSnapshot(val totalCount: Long, val totalTimeMs: Long)

    private fun snapshotGc(): GcSnapshot {
        var count = 0L
        var timeMs = 0L
        for (bean in gcBeans) {
            val c = bean.collectionCount
            val t = bean.collectionTime
            if (c >= 0) count += c
            if (t >= 0) timeMs += t
        }
        return GcSnapshot(count, timeMs)
    }

    @Test
    @Tag("benchmark")
    @DisplayName("GC pressure, noise, and oddities -- unified, interleaved across all three caches")
    fun `gc pressure comparison across all three caches`() {
        val opsPerBatch = 100
        val batchesPerBackend = 2000
        val warmupIterations = 50_000
        val shuffleSeed = 1337L

        // Reflect and arrow both key on KType; serialize keys on a KSerializer's
        // descriptor. Confirmed real APIs directly (ReflectionCache.getSchema,
        // SerializationCache.getSchema, arrow's resolveConstructor) rather than
        // assumed from the other cache test files' usage.
        val reflectType = typeOf<ComplexType>()
        val arrowType = typeOf<ComplexType>()
        val serializeSer = serializer<SerializableComplexType>()

        fun lookupOnce(backend: String) {
            when (backend) {
                "reflect" -> blackhole(ReflectionCache.getSchema(reflectType))
                "arrow" -> blackhole(resolveConstructor<ComplexType>(arrowType))
                "serialize" -> blackhole(SerializationCache.getSchema(serializeSer))
                else -> error("unknown backend $backend")
            }
        }

        println("\n=== GC Pressure / Noise / Oddities: unified, interleaved ===")
        println("Purpose: measure real GC activity (GarbageCollectorMXBean deltas), not inferred from latency alone")
        println("Method: $batchesPerBackend batches x $opsPerBatch ops, per backend, fully interleaved with a fixed seed")

        // Warmup: interleaved too, for the same reason the measured batches are --
        // no backend should be "more JIT-warm" than another purely from warmup order.
        println("\nWarming up all three caches (interleaved, $warmupIterations iterations each)...")
        val warmupOrder = (listOf("reflect", "arrow", "serialize").flatMap { b -> List(warmupIterations / 3) { b } })
            .shuffled(Random(shuffleSeed))
        warmupOrder.forEach { lookupOnce(it) }
        System.gc()
        Thread.sleep(200)

        val backends = listOf("reflect", "arrow", "serialize")
        val workPoints =
            backends.flatMap { backend -> (1..batchesPerBackend).map { WorkPoint(backend, it) } }
                .shuffled(Random(shuffleSeed))

        println("Total measured batches: ${workPoints.size} (${backends.size} backends x $batchesPerBackend batches)")
        println("Execution order shuffled with fixed seed $shuffleSeed\n")

        val outDir = File("test-results/benchmarking-results").also { it.mkdirs() }
        val ts = java.time.format.DateTimeFormatter
            .ofPattern("yyyyMMdd_HHmm")
            .withZone(java.time.ZoneOffset.UTC)
            .format(java.time.Instant.now())
        val file = File(outDir, "gc-pressure-$ts.csv")
        file.writeText("timestamp,backend,batch_index,batch_time_ns,gc_count_delta,gc_time_delta_ms\n")

        var negativeDeltaCount = 0

        workPoints.forEachIndexed { i, wp ->
            val before = snapshotGc()
            val timeNs = measureNanoTime { repeat(opsPerBatch) { lookupOnce(wp.backend) } }
            val after = snapshotGc()

            val gcCountDelta = after.totalCount - before.totalCount
            val gcTimeDelta = after.totalTimeMs - before.totalTimeMs
            if (gcCountDelta < 0 || gcTimeDelta < 0) negativeDeltaCount++

            file.appendText("$ts,${wp.backend},${wp.batchIndex},$timeNs,$gcCountDelta,$gcTimeDelta\n")

            if (i % 1000 == 0) {
                println("[$i/${workPoints.size}] ${wp.backend} batch=${wp.batchIndex}: ${timeNs / opsPerBatch}ns/op, gcCountDelta=$gcCountDelta, gcTimeDelta=${gcTimeDelta}ms")
            }
        }

        println("\nDone. Raw per-batch data written to ${file.absolutePath}")
        println("Analysis (GC-event rate per backend, GC-during vs GC-free latency, total GC time attributable per backend) is in GCPressureAnalysis.ipynb")

        // Sanity check only -- MXBean counters are cumulative and monotonic
        // within a JVM run, so a negative delta would mean something is
        // structurally wrong with the measurement, not just noisy data.
        kotlin.test.assertTrue(
            negativeDeltaCount == 0,
            "$negativeDeltaCount batches had a negative GC delta -- MXBean counters should be monotonic within one JVM run",
        )
    }
}
