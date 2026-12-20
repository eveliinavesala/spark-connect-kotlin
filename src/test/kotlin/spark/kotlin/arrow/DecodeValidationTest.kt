package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * B4: decode validation -- the read side now fails fast with clear messages
 * instead of surfacing unclear per-row reflection failures:
 *
 *  - safe widening (IntVector -> Long, Float4Vector -> Double, ...) is
 *    applied deliberately instead of producing per-row argument-type errors;
 *  - genuine vector-target mismatches fail once per batch, naming the
 *    column, the actual vector type, and the Kotlin target;
 *  - a null in a column backing a NON-nullable parameter fails naming the
 *    column and the row, instead of an opaque constructor.call(null) error.
 */
class DecodeValidationTest : SparkTestBase() {
    private data class IntEvent(
        val id: Int,
        val name: String,
    )

    private data class LongEvent(
        val id: Long,
        val name: String,
    )

    private data class FloatEvent(
        val measurement: Float,
    )

    private data class DoubleEvent(
        val measurement: Double,
    )

    private data class StringEvent(
        val id: String,
        val name: String,
    )

    private data class NullableNameEvent(
        val id: Int,
        val name: String?,
    )

    @Test
    fun `INT column decodes safely into a Long target via safe widening`() {
        val rows = listOf(IntEvent(1, "a"), IntEvent(2, "b"))
        val df = spark.createDataFrame(rows)

        val decoded = df.asSequence<LongEvent>().toList()

        assertEquals(listOf(LongEvent(1L, "a"), LongEvent(2L, "b")), decoded)
    }

    @Test
    fun `FLOAT column decodes safely into a Double target via safe widening`() {
        val df = spark.createDataFrame(listOf(FloatEvent(1.5f)))

        val decoded = df.asSequence<DoubleEvent>().toList()

        assertEquals(1.5, decoded.single().measurement, 1e-6)
    }

    @Test
    fun `genuine vector-target mismatch fails at batch resolution, naming column and target`() {
        // String column read into a Long target: no safe widening exists.
        val df = spark.createDataFrame(listOf(IntEvent(1, "not-a-number")))

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<StringEvent>().toList() }
        assertTrue(ex.message!!.contains("'id'"), "expected the column name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("String"), "expected the target type, got: ${ex.message}")
    }

    @Test
    fun `null in a column backing a non-nullable parameter fails naming column and row`() {
        // A real null in the data: our own encoder writes nulls only for
        // nullable Kotlin fields, so nulls are produced via SQL here.
        val df = spark.sql("SELECT 1 AS id, CAST(NULL AS STRING) AS name")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<IntEvent>().toList() }
        assertTrue(ex.message!!.contains("'name'"), "expected the column name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("row 0"), "expected the row index, got: ${ex.message}")
        assertTrue(ex.message!!.contains("non-nullable"), "expected the reason, got: ${ex.message}")
    }

    @Test
    fun `null in a column backing a nullable parameter still decodes fine`() {
        val df = spark.sql("SELECT 1 AS id, CAST(NULL AS STRING) AS name UNION ALL SELECT 2, 'b'")

        val decoded = df.asSequence<NullableNameEvent>().toList()

        assertEquals(listOf(NullableNameEvent(1, null), NullableNameEvent(2, "b")), decoded)
    }
}
