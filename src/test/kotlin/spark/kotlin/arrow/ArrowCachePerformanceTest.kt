package spark.kotlin.arrow

import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import spark.kotlin.benchmark.ExecutionIdGenerator
import spark.kotlin.benchmark.PerformanceDataPoint
import spark.kotlin.benchmark.PerformanceDataWriter
import spark.kotlin.benchmark.SystemInfo
import spark.kotlin.benchmark.SystemInfoCollector
import spark.kotlin.benchmark.TestMetadata
import spark.kotlin.benchmark.getCurrentTimestamp
import spark.kotlin.benchmark.permutationTestForHigherDispersion
import java.io.File
import java.util.Locale
import kotlin.reflect.typeOf
import kotlin.system.measureNanoTime
import kotlin.test.assertTrue

/**
 * Performance tests for arrow/'s two ConcurrentHashMap<KType, ...> caches
 * (encoderFieldCache in ArrowEncoder.kt, decoderCache in ArrowDecoder.kt),
 * verifying O(1) complexity of cached lookups.
 *
 * Mirrors [spark.kotlin.serialization.SerializationCachePerformanceTest] for
 * structural parity -- same test1/test2 methodology, same CSV schema, so the
 * existing CachePerformanceComparison.ipynb notebook can load this output
 * exactly the same way it already loads reflect/serialize. arrow's cache is
 * keyed by [kotlin.reflect.KType] directly (same as ReflectionCache), not by
 * a descriptor the way SerializationCache is.
 *
 * Exercises the decode-side cache specifically (resolveConstructor), since
 * it's the one with a real, directly-callable @PublishedApi internal
 * function taking just a KType -- the same shape SerializationCache.getSchema
 * takes a descriptor. The encode-side cache (encoderFieldCache, inside
 * resolveFields) is private, not internal, and reached only through the full
 * createDataFrame(data) path, which needs a live Spark session -- out of
 * scope for a cache-lookup-only microbenchmark that should measure map
 * lookup cost, not Arrow IPC serialization cost.
 *
 * Tests 1-2: measurement method validity and lookup stability.
 * Tests 3-5: see [ArrowCacheStabilityTest].
 *
 * Output CSVs are written to `test-results/performance-arrow/`.
 */
class ArrowCachePerformanceTest {
    data class ComplexType(
        val id: Int,
        val name: String,
        val description: String,
        val value: Double,
        val active: Boolean,
        val tags: List<String>,
        val metadata: Map<String, Int>,
    )

    @Suppress("UNUSED_PARAMETER")
    private fun blackhole(value: Any?) { // prevents dead-code elimination
    }

    // ── Test 1: Measurement validation ───────────────────────────────────────

    @Test
    @Tag("benchmark")
    @DisplayName("Measurement validation: Compare known O(1) vs O(n)")
    fun `measurement method correctly distinguishes O(1) from O(n)`() {
        val executionId = ExecutionIdGenerator.generate()
        val dataPoints = mutableListOf<PerformanceDataPoint>()
        var testResult = "PASSED"
        var testStatus = "completed"
        var failureReason = ""
        val warmupIterations = 10_000

        try {
            println("\n=== Test 1: Measurement Validation (arrow) ===")
            println("Purpose: Verify our benchmarking methodology works correctly")
            println("Expected: HashMap stays constant, ArrayList grows linearly\n")

            val sampleSizes = listOf(10_000, 50_000, 100_000)
            // Same real methodology gap as ReflectionCacheTest's identical
            // fix, found the same way -- confirmed by a live run where this
            // exact suite's arrow variant showed 50k (109543ns) SLOWER than
            // 100k (49676ns), the clearest possible sign a single
            // measureNanoTime call per size is too noise-prone to trust.
            // Fixed with median-of-7 independent repeats per size. Metric
            // schema unchanged, so no CSV conflict.
            val repeatsPerSize = 7

            fun medianOf(times: List<Long>): Long {
                val s = times.sorted()
                return if (s.size % 2 == 0) (s[s.size / 2 - 1] + s[s.size / 2]) / 2 else s[s.size / 2]
            }

            println("HashMap (O(1)) lookups:")
            val hashMapTimes =
                sampleSizes.map { size ->
                    val si = SystemInfoCollector.collect()
                    val (date, time) = getCurrentTimestamp()
                    val map = (1..size).associateBy { it }
                    val target = size / 2
                    var result: Int? = null
                    repeat(20_000) { result = map[target] } // past the ~10-15k typical C2 compile threshold
                    System.gc()
                    Thread.sleep(50)
                    val repeatTimes =
                        (1..repeatsPerSize).map {
                            measureNanoTime { repeat(10_000) { result = map[target] } } / 10_000
                        }
                    blackhole(result)
                    val timeNs = medianOf(repeatTimes)
                    println("  n=$size: ${timeNs}ns (median of $repeatsPerSize repeats: $repeatTimes)")
                    dataPoints +=
                        dp(
                            "test1_measurement_validation",
                            "test1",
                            executionId,
                            date,
                            time,
                            size,
                            1,
                            timeNs,
                            0,
                            si,
                            testResult,
                            testStatus,
                            failureReason,
                            mapOf(
                                "test1_data_structure" to "HashMap",
                                "test1_expected_complexity" to "O(1)",
                            ),
                        )
                    size to timeNs
                }

            println("\nArrayList.contains (O(n)) lookups:")
            val arrayListTimes =
                sampleSizes.map { size ->
                    val si = SystemInfoCollector.collect()
                    val (date, time) = getCurrentTimestamp()
                    val list = (1..size).toList()
                    var result = false
                    // Same fix as ReflectionCacheTest/SerializationCachePerformanceTest
                    // -- repeat(100) was below HotSpot's typical ~10-15k C2
                    // compile threshold, letting the JIT transition happen
                    // inside the timed window on some runs rather than before
                    // it. 20k settle iterations push it safely earlier.
                    repeat(20_000) { result = list.contains(size) }
                    System.gc()
                    Thread.sleep(50)
                    val repeatTimes =
                        (1..repeatsPerSize).map {
                            measureNanoTime { repeat(1_000) { result = list.contains(size) } } / 1_000
                        }
                    blackhole(result)
                    val timeNs = medianOf(repeatTimes)
                    println("  n=$size: ${timeNs}ns (median of $repeatsPerSize repeats: $repeatTimes)")
                    dataPoints +=
                        dp(
                            "test1_measurement_validation",
                            "test1",
                            executionId,
                            date,
                            time,
                            size,
                            1,
                            timeNs,
                            0,
                            si,
                            testResult,
                            testStatus,
                            failureReason,
                            mapOf(
                                "test1_data_structure" to "ArrayList",
                                "test1_expected_complexity" to "O(n)",
                            ),
                        )
                    size to timeNs
                }

            val hashMapGrowth = hashMapTimes.last().second.toDouble() / hashMapTimes.first().second
            val arrayListGrowth = arrayListTimes.last().second.toDouble() / arrayListTimes.first().second
            println("\nHashMap growth (10k→100k): ${String.format(Locale.ROOT, "%.2f", hashMapGrowth)}x")
            println("ArrayList growth (10k→100k): ${String.format(Locale.ROOT, "%.2f", arrayListGrowth)}x")

            dataPoints.filter { it.metrics["test1_data_structure"] == "HashMap" }.forEach { point ->
                val index = dataPoints.indexOf(point)
                dataPoints[index] =
                    point.copy(
                        metrics =
                            point.metrics +
                                mapOf(
                                    "test1_structure_growth_10k_100k" to
                                        String.format(Locale.ROOT, "%.2f", hashMapGrowth),
                                ),
                    )
            }

            dataPoints.filter { it.metrics["test1_data_structure"] == "ArrayList" }.forEach { point ->
                val index = dataPoints.indexOf(point)
                dataPoints[index] =
                    point.copy(
                        metrics =
                            point.metrics +
                                mapOf(
                                    "test1_structure_growth_10k_100k" to
                                        String.format(Locale.ROOT, "%.2f", arrayListGrowth),
                                ),
                    )
            }

            assertTrue(
                hashMapGrowth < 3.0,
                "HashMap should be O(1), growth was ${String.format(Locale.ROOT, "%.2f", hashMapGrowth)}x",
            )
            assertTrue(
                arrayListGrowth > 2.0,
                "ArrayList.contains should be O(n), growth was ${String.format(Locale.ROOT, "%.2f", arrayListGrowth)}x",
            )
            println("✓ Measurement method valid: correctly identifies O(1) vs O(n)")

            println("\nArrowDecoder resolveConstructor (decode-side cache):")
            val kType = typeOf<ComplexType>()
            repeat(warmupIterations) { blackhole(resolveConstructor<ComplexType>(kType)) }
            val si = SystemInfoCollector.collect()
            val (date, time) = getCurrentTimestamp()
            var cacheResult: ResolvedConstructor<ComplexType>? = null
            val cacheTime =
                measureNanoTime { repeat(10_000) { cacheResult = resolveConstructor(kType) } } / 10_000
            blackhole(cacheResult)
            println("  Cache lookup: ${cacheTime}ns")
            dataPoints +=
                dp(
                    "test1_measurement_validation",
                    "test1",
                    executionId,
                    date,
                    time,
                    10_000,
                    1,
                    cacheTime,
                    warmupIterations,
                    si,
                    testResult,
                    testStatus,
                    failureReason,
                    mapOf(
                        "test1_data_structure" to "ArrowDecoderCache",
                        "test1_expected_complexity" to "O(1)",
                    ),
                )
        } catch (e: AssertionError) {
            testResult = "FAILED"
            testStatus = "failed_assertion"
            failureReason = e.message ?: "Assertion failed"
            dataPoints.replaceAll {
                it.copy(testResult = testResult, testStatus = testStatus, failureReason = failureReason)
            }
            throw e
        } catch (e: Exception) {
            testResult = "FAILED"
            testStatus = "failed_error"
            failureReason = "${e.javaClass.simpleName}: ${e.message}"
            dataPoints.replaceAll {
                it.copy(testResult = testResult, testStatus = testStatus, failureReason = failureReason)
            }
            throw e
        } finally {
            if (dataPoints.isNotEmpty()) {
                PerformanceDataWriter(File("test-results/performance-arrow")).write(
                    "test1_measurement_validation",
                    meta(
                        "Test 1 - Measurement Validation",
                        "Verify benchmarking methodology distinguishes O(1) from O(n)",
                        "measurement method correctly distinguishes O(1) from O(n)()",
                        warmupIterations,
                        listOf(10_000, 50_000, 100_000),
                        1,
                        true,
                        0,
                        "HashMap growth < 3x, ArrayList growth > 2x",
                    ),
                    dataPoints,
                )
            }
        }
    }

    // ── Test 2: Lookup stability ──────────────────────────────────────────────

    @Test
    @Tag("benchmark")
    @DisplayName("O(1) complexity with proper JVM warmup")
    fun `cache lookup is O(1) with JVM warmup`() {
        val executionId = ExecutionIdGenerator.generate()
        val dataPoints = mutableListOf<PerformanceDataPoint>()
        var testResult = "PASSED"
        var testStatus = "completed"
        var failureReason = ""
        val warmupIterations = 300_000
        val batchSize = 10_000
        val numSamples = 50

        // Real methodology upgrade: the original fixed "< 20x" threshold was
        // an arbitrary constant; a later fix made it relative to a same-run
        // HashMap control, but still via an arbitrary multiplier (2.5x).
        // Replaced with an actual significance test -- see
        // permutationTestForHigherDispersion's own doc comment in
        // BenchmarkInfrastructure.kt for the full method. alpha=0.05 is the
        // conventional significance level: fail only if the cache's
        // dispersion is higher than the control's by more than chance alone
        // would produce less than 5% of the time.
        val alpha = 0.05

        try {
            println("\n=== Test 2: Cache Lookup Stability (arrow, permutation test vs HashMap control) ===")
            println("Purpose: Verify cache hit time is stable — not growing with call count")
            println("Method:  $numSamples samples × $batchSize ops each, for both the cache and a same-run HashMap control")
            println("Expected: one-sided permutation test (5000 resamples) p >= ${alpha} -- cache dispersion not significantly higher than control's, median < 10µs\n")

            val kType = typeOf<ComplexType>()
            println("Warming up JVM ($warmupIterations iterations)...")
            repeat(warmupIterations) { blackhole(resolveConstructor<ComplexType>(kType)) }
            System.gc()
            Thread.sleep(200)

            println("Collecting $numSamples cache samples...")
            val cacheSamplesNs =
                LongArray(numSamples) { sampleIdx ->
                    val si = SystemInfoCollector.collect()
                    val (date, time) = getCurrentTimestamp()
                    var result: ResolvedConstructor<ComplexType>? = null
                    val total = measureNanoTime { repeat(batchSize) { result = resolveConstructor(kType) } }
                    blackhole(result)
                    val perOpNs = total / batchSize
                    dataPoints +=
                        dp(
                            "test2_constant_time_growth",
                            "test2",
                            executionId,
                            date,
                            time,
                            batchSize,
                            sampleIdx + 1,
                            perOpNs,
                            warmupIterations,
                            si,
                            testResult,
                            testStatus,
                            failureReason,
                            mapOf("test2_sample_type" to "cache"),
                        )
                    perOpNs
                }

            println("Collecting $numSamples HashMap control samples...")
            val hashMapRef = (1..1000).associateBy { it }
            val hashMapTarget = 500
            repeat(warmupIterations) { blackhole(hashMapRef[hashMapTarget]) }
            System.gc()
            Thread.sleep(200)
            val hashMapSamplesNs =
                LongArray(numSamples) { sampleIdx ->
                    val si = SystemInfoCollector.collect()
                    val (date, time) = getCurrentTimestamp()
                    var result: Int? = null
                    val total = measureNanoTime { repeat(batchSize) { result = hashMapRef[hashMapTarget] } }
                    blackhole(result)
                    val perOpNs = total / batchSize
                    dataPoints +=
                        dp(
                            "test2_constant_time_growth",
                            "test2",
                            executionId,
                            date,
                            time,
                            batchSize,
                            sampleIdx + 1,
                            perOpNs,
                            warmupIterations,
                            si,
                            testResult,
                            testStatus,
                            failureReason,
                            mapOf("test2_sample_type" to "hashmap_control"),
                        )
                    perOpNs
                }

            cacheSamplesNs.sort()
            hashMapSamplesNs.sort()

            val p10 = cacheSamplesNs[numSamples / 10]
            val p50 = cacheSamplesNs[numSamples / 2]
            val p90 = cacheSamplesNs[numSamples * 9 / 10]
            val p99 = cacheSamplesNs[(numSamples * 99 / 100).coerceAtMost(numSamples - 1)]
            val spread = p90.toDouble() / p10.coerceAtLeast(1L)

            val hmP10 = hashMapSamplesNs[numSamples / 10]
            val hmP90 = hashMapSamplesNs[numSamples * 9 / 10]
            val hashMapSpread = hmP90.toDouble() / hmP10.coerceAtLeast(1L)

            val pValue = permutationTestForHigherDispersion(cacheSamplesNs, hashMapSamplesNs)

            println("Cache:    p10=${p10}ns  p50=${p50}ns  p90=${p90}ns  p99=${p99}ns  spread=${String.format(Locale.ROOT, "%.2f", spread)}x")
            println("HashMap:  p10=${hmP10}ns  p90=${hmP90}ns  spread=${String.format(Locale.ROOT, "%.2f", hashMapSpread)}x (control)")
            println("Permutation test p-value: ${String.format(Locale.ROOT, "%.4f", pValue)} (fail if < $alpha)")

            val metrics =
                mapOf(
                    "test2_p10_ns" to p10.toString(),
                    "test2_p50_ns" to p50.toString(),
                    "test2_p90_ns" to p90.toString(),
                    "test2_p99_ns" to p99.toString(),
                    "test2_spread_p90_p10" to String.format(Locale.ROOT, "%.2f", spread),
                    "test2_hashmap_spread_p90_p10" to String.format(Locale.ROOT, "%.2f", hashMapSpread),
                    "test2_permutation_p_value" to String.format(Locale.ROOT, "%.4f", pValue),
                    "test2_alpha" to alpha.toString(),
                    "test2_p50_threshold_ns" to "10000",
                )
            dataPoints.replaceAll { it.copy(metrics = it.metrics + metrics) }

            assertTrue(
                pValue >= alpha,
                "Permutation test p-value ${String.format(Locale.ROOT, "%.4f", pValue)} < $alpha — cache dispersion " +
                    "(MAD-based, ${String.format(Locale.ROOT, "%.2f", spread)}x P90/P10 spread) is significantly higher " +
                    "than the HashMap control's (${String.format(Locale.ROOT, "%.2f", hashMapSpread)}x) — lookup is not stable relative to a known-O(1) reference",
            )
            assertTrue(
                p50 < 10_000L,
                "Median lookup ${p50}ns exceeds 10µs — cache may be recomputing on every call",
            )
            println(
                "✓ O(1) confirmed relative to HashMap control: p-value=${String.format(Locale.ROOT, "%.4f", pValue)} " +
                    "(>= $alpha), spread=${String.format(Locale.ROOT, "%.2f", spread)}x, median=${p50}ns",
            )
        } catch (e: AssertionError) {
            testResult = "FAILED"
            testStatus = "failed_assertion"
            failureReason = e.message ?: "Assertion failed"
            dataPoints.replaceAll {
                it.copy(testResult = testResult, testStatus = testStatus, failureReason = failureReason)
            }
            throw e
        } catch (e: Exception) {
            testResult = "FAILED"
            testStatus = "failed_error"
            failureReason = "${e.javaClass.simpleName}: ${e.message}"
            dataPoints.replaceAll {
                it.copy(testResult = testResult, testStatus = testStatus, failureReason = failureReason)
            }
            throw e
        } finally {
            if (dataPoints.isNotEmpty()) {
                PerformanceDataWriter(File("test-results/performance-arrow")).write(
                    "test2_constant_time_growth",
                    meta(
                        "Test 2 - Cache Lookup Stability",
                        "Verify cache hit time is stable across repeated calls (P90/P10 spread, fixed batch size)",
                        "cache lookup is O(1) with JVM warmup()",
                        warmupIterations,
                        listOf(numSamples),
                        numSamples,
                        true,
                        200,
                        "one-sided permutation test p >= 0.05 vs same-run HashMap control, median < 10µs",
                    ),
                    dataPoints,
                )
            }
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private fun dp(
        testName: String,
        testId: String,
        executionId: String,
        date: String,
        time: String,
        sampleSize: Int,
        runNumber: Int,
        timeNs: Long,
        warmupIterations: Int,
        si: SystemInfo,
        testResult: String,
        testStatus: String,
        failureReason: String,
        metrics: Map<String, String>,
    ) = PerformanceDataPoint(
        testName = testName,
        testId = testId,
        executionId = executionId,
        executionDate = date,
        executionTime = time,
        sampleSize = sampleSize,
        runNumber = runNumber,
        timeNs = timeNs,
        warmupIterations = warmupIterations,
        jvmVersion = si.jvmVersion,
        jvmVendor = si.jvmVendor,
        osName = si.osName,
        osVersion = si.osVersion,
        osArch = si.osArch,
        cpuCores = si.cpuCores,
        maxMemoryMb = si.maxMemoryMb,
        totalMemoryMb = si.totalMemoryMb,
        freeMemoryMb = si.freeMemoryMb,
        kotlinVersion = si.kotlinVersion,
        gradleVersion = si.gradleVersion,
        testResult = testResult,
        testStatus = testStatus,
        failureReason = failureReason,
        metrics = metrics,
    )

    private fun meta(
        testName: String,
        description: String,
        testMethod: String,
        warmupIterations: Int,
        sampleSizes: List<Int>,
        runsPerSample: Int,
        gcBeforeTest: Boolean,
        postGcSleepMs: Long,
        passThreshold: String,
    ) = TestMetadata(
        testName = testName,
        description = description,
        testClass = "spark.kotlin.arrow.ArrowCachePerformanceTest",
        testMethod = testMethod,
        warmupIterations = warmupIterations,
        sampleSizes = sampleSizes,
        runsPerSample = runsPerSample,
        blackholeEnabled = true,
        gcBeforeTest = gcBeforeTest,
        postGcSleepMs = postGcSleepMs,
        passThreshold = passThreshold,
    )
}
