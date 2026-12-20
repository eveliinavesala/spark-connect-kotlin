package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * Focused, fast reproduction of the NPE BackendBenchmarkTest's arrow-backend
 * tests all hit -- deliberately NOT inside the benchmark suite. That harness's
 * measure()/retryOnUnavailable() wrappers apparently swallow the real stack
 * trace (BackendBenchmarkTest.kt:661 for all three failures, no deeper
 * frames at all, unlike ArrowCoverageTest's earlier failures, which showed
 * full traces normally) -- exactly the "not the place to investigate this"
 * problem. A tiny, plain @Test on a handful of rows should surface the real
 * originating frame in seconds, not minutes, and without warmup/GC/retry
 * noise in between.
 */
class ConcatenatingIpcReaderTest : SparkTestBase() {
    private data class Small(
        val name: String,
        val value: Int,
    )

    @Test
    fun `decode a tiny dataset and see the real stack trace if it fails`() {
        val rows = listOf(Small("a", 1), Small("b", 2), Small("c", 3))
        val df = spark.createDataFrame(rows)
        println("encoded fine, schema: ${df.schema()}")

        val decoded = df.asSequence<Small>().toList()
        println("decoded: $decoded")

        assertEquals(rows, decoded)
    }

    @Test
    fun `decode a single row`() {
        val rows = listOf(Small("only", 1))
        val decoded = spark.createDataFrame(rows).asSequence<Small>().toList()
        assertEquals(rows, decoded)
    }
}
