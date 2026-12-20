package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.system.measureNanoTime

/**
 * Not a benchmark, not correctness -- pure diagnosis. Splits the decode
 * path into its two real phases and times them separately, and counts the
 * actual number of ArrowBatch response chunks the server sends for the
 * real SpotifyTrack-scale dataset. The point: stop guessing at
 * architecture-level theories (per-chunk reader reconstruction, shared
 * root vs not) and get a real number for where the ~5-6 seconds actually
 * goes -- network/response-draining, or parsing/row-construction.
 */
class ArrowDecodeInstrumentationTest : SparkTestBase() {
    private data class Row15(
        val a: String,
        val b: String,
        val c: Int,
        val d: Int,
        val e: Boolean,
        val f: String,
        val g: Int,
        val h: Long,
        val i: String,
        val j: String,
        val k: String,
        val l: Int,
        val m: String,
        val n: Double,
        val o: String,
    )

    @Test
    fun `count chunks and time raw drain vs parse-decode separately`() {
        // Same row count and roughly the same field shape/count as
        // SpotifyTrack (15 fields), so this is a fair stand-in without
        // needing the CSV fixture.
        val rows =
            (1..8582).map { idx ->
                Row15(
                    "s$idx",
                    "t$idx",
                    idx,
                    idx * 2,
                    idx % 2 == 0,
                    "u$idx",
                    idx * 3,
                    idx.toLong(),
                    "v$idx",
                    "w$idx",
                    "x$idx",
                    idx * 4,
                    "y$idx",
                    idx * 1.5,
                    "z$idx",
                )
            }
        val df = spark.createDataFrame(rows)

        // Phase 1: just drain raw ArrowBatch bytes off the wire, no parsing at all.
        var chunkCount = 0
        var totalBytes = 0L
        val relation = ArrowConnectBridge.relationOf(df)
        val rawDrainNanos =
            measureNanoTime {
                val responses = ArrowConnectBridge.sendRelation(spark, relation)
                while (responses.hasNext()) {
                    val response = responses.next()
                    if (response.hasArrowBatch()) {
                        chunkCount++
                        totalBytes += response.arrowBatch.data.size()
                    }
                }
            }

        // Phase 2: the full, real decode path (network + parse + construct).
        val fullDecodeNanos = measureNanoTime { df.asSequence<Row15>().toList() }

        println(
            buildString {
                appendLine("\n┌─ Arrow decode instrumentation — n=${rows.size} rows, ${Row15::class.simpleName} (15 fields)")
                appendLine("│  chunk count           : $chunkCount")
                appendLine("│  total arrow bytes     : $totalBytes (${totalBytes / 1_000_000.0} MB)")
                appendLine("│  bytes per chunk (avg) : ${if (chunkCount > 0) totalBytes / chunkCount else 0}")
                appendLine("│  phase 1 (raw drain only, no parsing) : ${rawDrainNanos / 1_000_000.0} ms")
                appendLine("│  phase 2 (full decode: network+parse+construct) : ${fullDecodeNanos / 1_000_000.0} ms")
                appendLine("│  implied parse+construct cost (phase2 - phase1) : ${(fullDecodeNanos - rawDrainNanos) / 1_000_000.0} ms")
                append("└─")
            },
        )
    }
}
