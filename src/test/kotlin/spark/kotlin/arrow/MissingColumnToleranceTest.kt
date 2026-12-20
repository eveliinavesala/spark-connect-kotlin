package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * Confirms the actual SCD-2/3 scenario directly: encode with one data class
 * shape, decode with a DIFFERENT shape that has a column the real data
 * doesn't contain -- simulating a column genuinely removed between schema
 * versions. Two cases, deliberately opposite outcomes:
 *   - the missing column has a Kotlin default value -> decodes fine, using
 *     the default (real schema-drift tolerance, not just "doesn't crash")
 *   - the missing column has no default -> fails clearly, at batch
 *     resolution time, naming the missing column and what's actually
 *     present -- not a confusing NPE somewhere deep in row decoding
 */
class MissingColumnToleranceTest : SparkTestBase() {
    private data class Narrow(
        val name: String,
        val age: Int,
    )

    private data class WiderWithDefault(
        val name: String,
        val age: Int,
        val country: String = "unknown",
    )

    private data class WiderRequired(
        val name: String,
        val age: Int,
        val country: String,
    )

    @Test
    fun `missing column with a Kotlin default value decodes using the default`() {
        val rows = listOf(Narrow("alice", 30), Narrow("bob", 25))
        val df = spark.createDataFrame(rows) // encoded WITHOUT a "country" column at all

        val decoded = df.asSequence<WiderWithDefault>().toList()

        assertEquals(
            listOf(WiderWithDefault("alice", 30, "unknown"), WiderWithDefault("bob", 25, "unknown")),
            decoded,
        )
    }

    @Test
    fun `missing column with no default fails clearly, naming the column`() {
        val rows = listOf(Narrow("alice", 30))
        val df = spark.createDataFrame(rows)

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<WiderRequired>().toList() }
        assertEquals(true, ex.message!!.contains("country"), "expected the error to name the missing column, got: ${ex.message}")
        assertEquals(true, ex.message!!.contains("no default"), "expected the error to explain why, got: ${ex.message}")
    }
}
