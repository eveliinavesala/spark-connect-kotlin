package spark.kotlin.benchmark

import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import spark.kotlin.arrow.resolveConstructor
import spark.kotlin.reflect.ReflectionCache
import spark.kotlin.serialization.SerializationCache
import kotlinx.serialization.Serializable
import kotlinx.serialization.serializer
import java.io.File
import kotlin.random.Random
import kotlin.reflect.typeOf
import kotlin.system.measureNanoTime

/**
 * Targeted test for one specific, disputed question: across every test5 run
 * this session (all three backends, before and after the per-type-warmup
 * fix), "Tiny" (the simplest type) has consistently come out slowest --
 * and Tiny is also always measured first, every time, in every existing
 * test5. That's a real, unresolved ambiguity: does "slowest" track the
 * type's identity (a genuine property of Tiny itself), or does it track
 * measurement position (whatever type happens to go first in the loop)?
 * Every prior run only tested one fixed order, so the two explanations were
 * never actually distinguishable from that data.
 *
 * This test does the one thing that distinguishes them directly: shuffles
 * the MEASUREMENT order itself (not just warmup, which is already fixed and
 * complete before any trial starts) across many independent trials, with a
 * fixed, reproducible seed per trial. If Tiny stays slowest regardless of
 * which position it's shuffled into, that's real evidence for a genuine
 * type effect. If instead whichever type lands first in a given trial is
 * the slowest one in that trial -- regardless of which type that happens to
 * be -- that confirms it's positional, not about Tiny specifically.
 *
 * Deliberately one unified test, all three backends together, matching
 * GcPressureNoiseOddityTest's precedent -- the question is the same for
 * all three, and a shared, identical trial structure makes the three
 * backends' results directly comparable rather than three separate,
 * independently-designed measurements that happen to be similar.
 *
 * All three types are fully, individually warmed up ONCE, up front, before
 * any trial begins -- same fix already applied to
 * Arrow/Reflection/SerializationCacheStabilityTest's test5. This test does
 * not re-investigate the warmup-threshold bug; it isolates the ordering
 * question specifically, on top of already-correct warmup.
 *
 * This is intentionally a temporary, single-purpose diagnostic, not part of
 * the permanent cache-stability suite -- delete freely once the ordering
 * question is settled.
 *
 * Output: test-results/benchmarking-results/type-order-effect-<ts>.csv
 */
class TypeOrderEffectTest {
    data class Tiny(val x: Int)

    data class Small(val a: String, val b: Int)

    data class Large(
        val f1: String, val f2: Int, val f3: Double, val f4: Boolean, val f5: String,
        val f6: Int, val f7: Double, val f8: Boolean, val f9: List<String>, val f10: Map<String, Int>,
    )

    @Serializable
    data class SerTiny(val x: Int)

    @Serializable
    data class SerSmall(val a: String, val b: Int)

    @Serializable
    data class SerLarge(
        val f1: String, val f2: Int, val f3: Double, val f4: Boolean, val f5: String,
        val f6: Int, val f7: Double, val f8: Boolean, val f9: List<String>, val f10: Map<String, Int>,
    )

    @Suppress("UNUSED_PARAMETER")
    private fun blackhole(value: Any?) = Unit

    @Test
    @Tag("benchmark")
    fun `does measured-slowest track type identity or measurement position`() {
        val warmupIterationsPerType = 20_000
        val trials = 30
        val baseSeed = 2024L

        val reflectTypes = listOf("Tiny" to typeOf<Tiny>(), "Small" to typeOf<Small>(), "Large" to typeOf<Large>())
        val serializeTypes =
            listOf(
                "Tiny" to serializer<SerTiny>(),
                "Small" to serializer<SerSmall>(),
                "Large" to serializer<SerLarge>(),
            )
        val arrowTypes = listOf("Tiny" to typeOf<Tiny>(), "Small" to typeOf<Small>(), "Large" to typeOf<Large>())

        println("\n=== Type Order Effect: does 'slowest' track type identity or measurement position? ===")
        println("Method: $trials trials per backend, measurement order shuffled per trial (fixed seed), all types fully pre-warmed once")

        println("\nWarming up all types, all backends, individually ($warmupIterationsPerType iterations each)...")
        reflectTypes.forEach { (_, t) -> repeat(warmupIterationsPerType) { blackhole(ReflectionCache.getSchema(t)) } }
        serializeTypes.forEach { (_, s) -> repeat(warmupIterationsPerType) { blackhole(SerializationCache.getSchema(s)) } }
        arrowTypes.forEach { (_, t) -> repeat(warmupIterationsPerType) { blackhole(resolveConstructor<Any>(t)) } }
        System.gc()
        Thread.sleep(200)

        val outDir = File("test-results/benchmarking-results").also { it.mkdirs() }
        val ts =
            java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd_HHmm")
                .withZone(java.time.ZoneOffset.UTC)
                .format(java.time.Instant.now())
        val file = File(outDir, "type-order-effect-$ts.csv")
        file.writeText("timestamp,backend,trial,position,type_name,time_ns\n")

        fun measureOnce(backend: String, typeName: String): Long =
            when (backend) {
                "reflect" -> {
                    val t = reflectTypes.first { it.first == typeName }.second
                    measureNanoTime { blackhole(ReflectionCache.getSchema(t)) }
                }
                "serialize" -> {
                    val s = serializeTypes.first { it.first == typeName }.second
                    measureNanoTime { blackhole(SerializationCache.getSchema(s)) }
                }
                "arrow" -> {
                    val t = arrowTypes.first { it.first == typeName }.second
                    measureNanoTime { blackhole(resolveConstructor<Any>(t)) }
                }
                else -> error("unknown backend $backend")
            }

        val backends = listOf("reflect", "serialize", "arrow")
        val results = mutableMapOf<String, MutableMap<String, MutableList<Long>>>() // backend -> type -> times
        val positionResults = mutableMapOf<String, MutableMap<Int, MutableList<Long>>>() // backend -> position -> times

        for (backend in backends) {
            results[backend] = mutableMapOf("Tiny" to mutableListOf(), "Small" to mutableListOf(), "Large" to mutableListOf())
            positionResults[backend] = mutableMapOf(0 to mutableListOf(), 1 to mutableListOf(), 2 to mutableListOf())

            for (trial in 1..trials) {
                val order = listOf("Tiny", "Small", "Large").shuffled(Random(baseSeed + trial))
                order.forEachIndexed { position, typeName ->
                    val timeNs = measureOnce(backend, typeName)
                    file.appendText("$ts,$backend,$trial,$position,$typeName,$timeNs\n")
                    results.getValue(backend).getValue(typeName).add(timeNs)
                    positionResults.getValue(backend).getValue(position).add(timeNs)
                }
            }
        }

        fun median(vals: List<Long>): Long {
            val s = vals.sorted()
            return if (s.size % 2 == 0) (s[s.size / 2 - 1] + s[s.size / 2]) / 2 else s[s.size / 2]
        }

        println("\n--- By type identity (regardless of position) ---")
        for (backend in backends) {
            println("$backend:")
            for (typeName in listOf("Tiny", "Small", "Large")) {
                val vals = results.getValue(backend).getValue(typeName)
                println("  $typeName: median=${median(vals)}ns (n=${vals.size})")
            }
        }

        println("\n--- By measurement position (regardless of type) ---")
        for (backend in backends) {
            println("$backend:")
            for (position in 0..2) {
                val vals = positionResults.getValue(backend).getValue(position)
                println("  position ${position + 1}: median=${median(vals)}ns (n=${vals.size})")
            }
        }

        println("\nDone. Raw per-trial data written to ${file.absolutePath}")
        println("If a type stays slowest across all its shuffled positions -> real type effect.")
        println("If a position stays slowest across all the types that land there -> positional effect, not about Tiny specifically.")
    }

    /**
     * Follow-up to the test above, which confirmed the effect is positional
     * (position 1 consistently slower across all three backends), not about
     * Tiny specifically. This narrows down WHY: is it about the trial-loop
     * structure itself (something resetting/pausing between trial groups,
     * independent of what's measured), or specifically about switching
     * between different types/operations (an instruction-cache or
     * branch-predictor cost from alternating what's being called)?
     *
     * Same trial structure as the test above -- same shuffle-call overhead
     * per trial (even though its result is unused here, to keep the loop
     * shape identical and isolate the one real variable: whether the
     * measured operation actually changes between positions). The only
     * difference: every position in every trial measures the SAME single,
     * already-warm type, never switching.
     *
     * If position 1 is still slower with nothing actually changing between
     * positions, that's a structural effect (something about starting a new
     * trial group). If position 1 flattens out to match positions 2/3 once
     * the type never changes, that confirms it's specifically about
     * switching between different operations, not trial structure alone.
     */
    @Test
    @Tag("benchmark")
    fun `is the position effect structural or specific to switching between types`() {
        val warmupIterationsPerType = 20_000
        val trials = 30
        val baseSeed = 2024L

        println("\n=== Position Effect: structural (trial-loop) or type-switching specific? ===")
        println("Method: same trial structure as the order test, but every position measures the SAME already-warm type\n")

        val reflectType = typeOf<Small>()
        val serializeType = serializer<SerSmall>()
        val arrowType = typeOf<Small>()

        println("Warming up (same as the order test)...")
        repeat(warmupIterationsPerType) { blackhole(ReflectionCache.getSchema(reflectType)) }
        repeat(warmupIterationsPerType) { blackhole(SerializationCache.getSchema(serializeType)) }
        repeat(warmupIterationsPerType) { blackhole(resolveConstructor<Any>(arrowType)) }
        System.gc()
        Thread.sleep(200)

        val outDir = File("test-results/benchmarking-results").also { it.mkdirs() }
        val ts =
            java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd_HHmm")
                .withZone(java.time.ZoneOffset.UTC)
                .format(java.time.Instant.now())
        val file = File(outDir, "position-effect-samewype-$ts.csv")
        file.writeText("timestamp,backend,trial,position,time_ns\n")

        fun measureOnce(backend: String): Long =
            when (backend) {
                "reflect" -> measureNanoTime { blackhole(ReflectionCache.getSchema(reflectType)) }
                "serialize" -> measureNanoTime { blackhole(SerializationCache.getSchema(serializeType)) }
                "arrow" -> measureNanoTime { blackhole(resolveConstructor<Any>(arrowType)) }
                else -> error("unknown backend $backend")
            }

        val backends = listOf("reflect", "serialize", "arrow")
        val positionResults = mutableMapOf<String, MutableMap<Int, MutableList<Long>>>()

        for (backend in backends) {
            positionResults[backend] = mutableMapOf(0 to mutableListOf(), 1 to mutableListOf(), 2 to mutableListOf())

            for (trial in 1..trials) {
                // Same shuffle call as the order test, same loop overhead --
                // result deliberately unused, since the point is to isolate
                // whether the MEASURED operation changing is what matters,
                // not the loop structure around it.
                val dummyOrder = listOf(0, 1, 2).shuffled(Random(baseSeed + trial))
                blackhole(dummyOrder)
                for (position in 0..2) {
                    val timeNs = measureOnce(backend)
                    file.appendText("$ts,$backend,$trial,$position,$timeNs\n")
                    positionResults.getValue(backend).getValue(position).add(timeNs)
                }
            }
        }

        fun median(vals: List<Long>): Long {
            val s = vals.sorted()
            return if (s.size % 2 == 0) (s[s.size / 2 - 1] + s[s.size / 2]) / 2 else s[s.size / 2]
        }

        println("\n--- By position, same type every time (no switching) ---")
        for (backend in backends) {
            println("$backend:")
            for (position in 0..2) {
                val vals = positionResults.getValue(backend).getValue(position)
                println("  position ${position + 1}: median=${median(vals)}ns (n=${vals.size})")
            }
        }

        println("\nDone. Raw per-trial data written to ${file.absolutePath}")
        println("If position 1 is STILL slower here -> structural (trial-loop related), not about type-switching.")
        println("If positions flatten out (roughly equal) -> confirms the original effect was specifically about switching between types.")
    }
}
