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
import spark.kotlin.benchmark.linearRegression
import java.io.File
import java.util.Locale
import kotlin.math.abs
import kotlin.reflect.typeOf
import kotlin.system.measureNanoTime
import kotlin.test.assertTrue

/**
 * Tests 3-5 for arrow/'s decoder cache -- mirrors
 * [spark.kotlin.serialization.SerializationCacheStabilityTest] exactly for
 * structural parity, same CSV schema, targeting resolveConstructor's
 * decoderCache instead of SerializationCache.getSchema. See
 * [ArrowCachePerformanceTest] for tests 1-2 and the rationale for testing
 * the decode-side cache specifically.
 *
 * Output CSVs are written to `test-results/performance-arrow/`.
 */
class ArrowCacheStabilityTest {
    data class ComplexType(
        val id: Int,
        val name: String,
        val description: String,
        val value: Double,
        val active: Boolean,
        val tags: List<String>,
        val metadata: Map<String, Int>,
    )

    data class Tiny(val id: Int)

    data class Small(val id: Int, val name: String)

    data class Large(
        val f1: Int,
        val f2: String,
        val f3: Double,
        val f4: Boolean,
        val f5: Long,
        val f6: String,
        val f7: Int,
        val f8: Double,
        val f9: String,
        val f10: Boolean,
    )

    @Suppress("UNUSED_PARAMETER")
    private fun blackhole(value: Any?) {
    }

    // ── Test 3: Linear regression ─────────────────────────────────────────────

    @Test
    @Tag("benchmark")
    @DisplayName("Linear regression: slope near zero proves O(1)")
    fun `linear regression confirms constant time complexity`() {
        val executionId = ExecutionIdGenerator.generate()
        val dataPoints = mutableListOf<PerformanceDataPoint>()
        var testResult = "PASSED"
        var testStatus = "completed"
        var failureReason = ""
        val warmupIterations = 100_000

        try {
            println("\n=== Test 3: Linear Regression Analysis (arrow) ===")
            println("Purpose: Verify time doesn't grow with iteration count")
            println("Expected: Slope ≈ 0 (time independent of n)\n")

            val kType = typeOf<ComplexType>()
            println("Warming up JVM (100k iterations)...")
            repeat(warmupIterations) { blackhole(resolveConstructor<ComplexType>(kType)) }
            System.gc()
            Thread.sleep(200)

            println("Collecting measurements...")
            val regressionPoints = mutableListOf<Pair<Int, Long>>()
            val sampleSizes = (1..20).map { it * 10_000 }

            for (n in sampleSizes) {
                val timings =
                    (1..5).map { runNum ->
                        val si = SystemInfoCollector.collect()
                        val (date, time) = getCurrentTimestamp()
                        var result: ResolvedConstructor<ComplexType>? = null
                        val timeNs =
                            measureNanoTime { repeat(n) { result = resolveConstructor(kType) } } / n
                        blackhole(result)
                        dataPoints +=
                            dp(
                                "test3_linear_regression",
                                "test3",
                                executionId,
                                date,
                                time,
                                n,
                                runNum,
                                timeNs,
                                warmupIterations,
                                si,
                                testResult,
                                testStatus,
                                failureReason,
                                emptyMap(),
                            )
                        timeNs
                    }
                regressionPoints.add(n to timings.average().toLong())
            }

            val (slope, intercept, rSquared) = linearRegression(regressionPoints)
            val slopeThreshold = 0.1
            println("\nLinear Regression Results:")
            println(
                "  Time = ${String.format(Locale.ROOT, "%.6f", slope)} * n + ${
                    String.format(Locale.ROOT, "%.2f", intercept)
                }",
            )
            println("  R² = ${String.format(Locale.ROOT, "%.4f", rSquared)}")
            println("  Slope = ${String.format(Locale.ROOT, "%.6f", slope)} ns/operation")

            val metrics =
                mapOf(
                    "test3_regression_slope" to slope.toString(),
                    "test3_regression_intercept" to intercept.toString(),
                    "test3_r_squared" to rSquared.toString(),
                    "test3_slope_threshold" to slopeThreshold.toString(),
                )
            dataPoints.replaceAll { it.copy(metrics = metrics) }

            assertTrue(
                abs(slope) < slopeThreshold,
                "Slope should be near 0 for O(1), was ${String.format(Locale.ROOT, "%.6f", slope)}",
            )
            println("✓ Slope near zero confirms O(1) complexity")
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
                    "test3_linear_regression",
                    meta(
                        "Test 3 - Linear Regression Analysis",
                        "Verify time doesn't grow with iteration count using linear regression",
                        "linear regression confirms constant time complexity()",
                        warmupIterations,
                        (1..20).map { it * 10_000 },
                        5,
                        true,
                        200,
                        "abs(slope) < 0.1",
                    ),
                    dataPoints,
                )
            }
        }
    }

    // ── Test 4: Memory pressure ───────────────────────────────────────────────

    @Test
    @Tag("benchmark")
    @DisplayName("Cache stable under memory pressure")
    fun `cache performance stable under memory pressure`() {
        val executionId = ExecutionIdGenerator.generate()
        val dataPoints = mutableListOf<PerformanceDataPoint>()
        var testResult = "PASSED"
        var testStatus = "completed"
        var failureReason = ""
        val warmupIterations = 100_000
        val memoryPressureMb = 100

        try {
            println("\n=== Test 4: Memory Pressure Stability (arrow) ===")
            println("Purpose: Verify cache lookup time doesn't degrade badly under memory pressure")
            println("Expected: degradation < 10x baseline\n")

            val kType = typeOf<ComplexType>()
            repeat(warmupIterations) { blackhole(resolveConstructor<ComplexType>(kType)) }
            System.gc()
            Thread.sleep(200)

            val siBase = SystemInfoCollector.collect()
            val (dateBase, timeBase) = getCurrentTimestamp()
            var baseResult: ResolvedConstructor<ComplexType>? = null
            val baselineTime =
                measureNanoTime { repeat(10_000) { baseResult = resolveConstructor(kType) } } / 10_000
            blackhole(baseResult)
            println("Baseline: ${baselineTime}ns")

            println("Allocating ${memoryPressureMb}MB live pressure...")
            val pressure = (1..memoryPressureMb).map { ByteArray(1024 * 1024) }

            val siPress = SystemInfoCollector.collect()
            val (datePress, timePress) = getCurrentTimestamp()
            var pressResult: ResolvedConstructor<ComplexType>? = null
            val pressureTime =
                measureNanoTime { repeat(10_000) { pressResult = resolveConstructor(kType) } } / 10_000
            blackhole(pressResult)
            blackhole(pressure)
            println("Under pressure: ${pressureTime}ns")

            val degradation = pressureTime.toDouble() / baselineTime
            val degradationThreshold = 10.0
            println("Degradation: ${String.format(Locale.ROOT, "%.2f", degradation)}x")

            val metrics =
                mapOf(
                    "test4_baseline_time_ns" to baselineTime.toString(),
                    "test4_pressure_time_ns" to pressureTime.toString(),
                    "test4_degradation_ratio" to String.format(Locale.ROOT, "%.2f", degradation),
                    "test4_degradation_threshold" to degradationThreshold.toString(),
                    "test4_memory_pressure_mb" to memoryPressureMb.toString(),
                )
            dataPoints +=
                dp(
                    "test4_memory_pressure",
                    "test4",
                    executionId,
                    dateBase,
                    timeBase,
                    10_000,
                    1,
                    baselineTime,
                    warmupIterations,
                    siBase,
                    testResult,
                    testStatus,
                    failureReason,
                    metrics,
                )
            dataPoints +=
                dp(
                    "test4_memory_pressure",
                    "test4",
                    executionId,
                    datePress,
                    timePress,
                    10_000,
                    2,
                    pressureTime,
                    warmupIterations,
                    siPress,
                    testResult,
                    testStatus,
                    failureReason,
                    metrics,
                )

            assertTrue(
                degradation < degradationThreshold,
                "Degradation ${String.format(Locale.ROOT, "%.2f", degradation)}x exceeds ${degradationThreshold}x threshold",
            )
            println("✓ Cache stable under memory pressure")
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
                    "test4_memory_pressure",
                    meta(
                        "Test 4 - Memory Pressure Stability",
                        "Verify cache lookup time under live memory pressure",
                        "cache performance stable under memory pressure()",
                        warmupIterations,
                        listOf(10_000),
                        2,
                        true,
                        200,
                        "degradation < 10x",
                    ),
                    dataPoints,
                )
            }
        }
    }

    // ── Test 5: Type complexity independence ──────────────────────────────────

    @Test
    @Tag("benchmark")
    @DisplayName("Cache performance independent of type complexity")
    fun `cache performance independent of type complexity`() {
        val executionId = ExecutionIdGenerator.generate()
        val dataPoints = mutableListOf<PerformanceDataPoint>()
        var testResult = "PASSED"
        var testStatus = "completed"
        var failureReason = ""
        // Real bug, found by a live run: this was 20_000 total, shared across
        // 3 types via interleaved i % types.size cycling -- ~6,666 iterations
        // per type, well below the ~10-15k typical C2 compile threshold that
        // motivated test1's identical fix earlier in this investigation.
        // "Tiny" (measured first) showed 125ns vs Small/Large's 8-10ns -- the
        // same shape as test1's JIT-transition-inside-the-measurement-window
        // bug, not a genuine type-complexity effect. Fixed by warming each
        // type individually to the full threshold-exceeding count, not a
        // shared/divided pool.
        val warmupIterationsPerType = 20_000
        val batchSize = 10_000
        val samplesPerType = 20

        try {
            println("\n=== Test 5: Type Complexity Independence (arrow) ===")
            println("Purpose: Verify lookup time doesn't depend on type field count")
            println("Expected: Similar times for small and large types\n")

            val types =
                listOf(
                    Triple("Tiny", 1, typeOf<Tiny>()),
                    Triple("Small", 2, typeOf<Small>()),
                    Triple("Large", 10, typeOf<Large>()),
                )

            println("Warming up each type individually ($warmupIterationsPerType iterations each)...")
            types.forEach { (_, _, kType) ->
                repeat(warmupIterationsPerType) { blackhole(resolveConstructor<Any>(kType)) }
            }
            System.gc()
            Thread.sleep(200)

            println("\nCache lookup times by type complexity ($samplesPerType samples each, median):")
            val medians = mutableListOf<Long>()

            types.forEachIndexed { typeIndex, (complexity, fieldCount, kType) ->
                val perOpSamples =
                    LongArray(samplesPerType) { sampleIdx ->
                        val si = SystemInfoCollector.collect()
                        val (date, time) = getCurrentTimestamp()
                        var result: ResolvedConstructor<Any>? = null
                        val total =
                            measureNanoTime { repeat(batchSize) { result = resolveConstructor(kType) } }
                        blackhole(result)
                        val perOpNs = total / batchSize
                        dataPoints +=
                            dp(
                                "test5_type_complexity",
                                "test5",
                                executionId,
                                date,
                                time,
                                batchSize,
                                sampleIdx + 1,
                                perOpNs,
                                warmupIterationsPerType,
                                si,
                                testResult,
                                testStatus,
                                failureReason,
                                mapOf(
                                    "test5_type_complexity" to complexity,
                                    "test5_field_count" to fieldCount.toString(),
                                ),
                            )
                        perOpNs
                    }
                perOpSamples.sort()
                val median = perOpSamples[samplesPerType / 2]
                medians += median
                println("  $complexity ($fieldCount fields): median=${median}ns")
            }

            val variance = medians.maxOrNull()!!.toDouble() / medians.minOrNull()!!.coerceAtLeast(1L)
            val varianceThreshold = 15.0
            println("\nVariance (max/min median): ${String.format(Locale.ROOT, "%.2f", variance)}x")

            dataPoints.replaceAll {
                it.copy(
                    metrics =
                        it.metrics + mapOf("test5_variance_ratio" to String.format(Locale.ROOT, "%.2f", variance), "test5_variance_threshold" to varianceThreshold.toString()),
                )
            }

            assertTrue(
                variance < varianceThreshold,
                "Variance ${String.format(Locale.ROOT, "%.2f", variance)}x exceeds ${varianceThreshold}x threshold",
            )
            println("✓ Cache performance independent of type complexity")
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
                    "test5_type_complexity",
                    meta(
                        "Test 5 - Type Complexity Independence",
                        "Verify cache lookup time doesn't depend on type field count",
                        "cache performance independent of type complexity()",
                        warmupIterationsPerType,
                        listOf(batchSize),
                        samplesPerType,
                        true,
                        200,
                        "variance (max/min) < 15x",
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
        testClass = "spark.kotlin.arrow.ArrowCacheStabilityTest",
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
