package spark.kotlin.benchmark

import classes.SparkTestBase
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import spark.kotlin.arrow.asSequence
import spark.kotlin.arrow.createDataFrame
import java.io.File
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Locale

/**
 * Embedding-shaped payloads: 1_000 rows × 1024 doubles each.
 * Compares the new primitive-array path (DoubleArray, D1) against the old
 * boxed List<Double> path, since that comparison is the whole point of D1.
 *
 * Run: ./gradlew benchmark
 * Results appended to test-results/benchmarking-results/vector-payload-benchmark-<ts>.csv
 */
@Tag("benchmark")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class VectorPayloadBenchmarkTest : SparkTestBase() {
    data class ArrayRow(
        val id: Int,
        val embedding: DoubleArray,
    )

    data class ListRow(
        val id: Int,
        val embedding: List<Double>,
    )

    companion object {
        private const val ROWS = 1_000
        private const val DIMS = 1024
        private const val WARMUP_ROUNDS = 2
        private const val MEASURE_ROUNDS = 5

        private val arrayRows: List<ArrayRow> =
            (0 until ROWS).map { i ->
                ArrayRow(i, DoubleArray(DIMS) { j -> i + j * 0.001 })
            }

        private val listRows: List<ListRow> =
            (0 until ROWS).map { i ->
                ListRow(i, List(DIMS) { j -> i + j * 0.001 })
            }
    }

    private fun gc() = System.gc()

    private fun <T> measure(block: () -> T): List<Long> =
        (1..MEASURE_ROUNDS).map {
            gc()
            kotlin.system.measureNanoTime { block() }
        }

    private fun mid(values: List<Long>): Long = values.sorted()[values.size / 2]

    private fun report(
        payload: String,
        workload: String,
        times: List<Long>,
        rows: Int,
    ) {
        val medianMs = mid(times) / 1_000_000.0
        val rowsPerSec = (rows / (mid(times) / 1_000_000_000.0)).toLong()
        println("[vector-payload] $payload $workload: median ${"%.1f".format(Locale.US, medianMs)} ms ($rowsPerSec rows/s)")

        val outDir = File("test-results/benchmarking-results").also { it.mkdirs() }
        val ts = DateTimeFormatter.ofPattern("yyyyMMdd_HHmm").withZone(ZoneOffset.UTC).format(Instant.now())
        val file = File(outDir, "vector-payload-benchmark-$ts.csv")
        if (!file.exists()) {
            file.writeText("timestamp,payload,workload,n_rows,dims,median_ms,rows_per_sec_median\n")
        }
        file.appendText("$ts,$payload,$workload,$rows,$DIMS,${"%.1f".format(Locale.US, medianMs)},$rowsPerSec\n")
    }

    @Test
    fun `round-trip DoubleArray primitive path`() {
        repeat(WARMUP_ROUNDS) {
            val df = spark.createDataFrame(arrayRows)
            blackhole(df.asSequence<ArrayRow>().toList())
        }
        val times = measure { spark.createDataFrame(arrayRows).asSequence<ArrayRow>().toList() }
        report("double-array", "round-trip", times, arrayRows.size)
    }

    @Test
    fun `round-trip List-of-Double boxed path`() {
        repeat(WARMUP_ROUNDS) {
            val df = spark.createDataFrame(listRows)
            blackhole(df.asSequence<ListRow>().toList())
        }
        val times = measure { spark.createDataFrame(listRows).asSequence<ListRow>().toList() }
        report("list-double", "round-trip", times, listRows.size)
    }
}

private fun blackhole(value: Any?) = Unit
