package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Phase D: BigDecimal values with more than DECIMAL_SCALE (18) fractional
 * digits fail loudly instead of being silently rounded (HALF_UP -> the
 * financial-precision use case from the review). Exact values still
 * round-trip by numeric value.
 */
class BigDecimalRoundingTest : SparkTestBase() {
    private data class Money(
        val amount: BigDecimal,
    )

    @Test
    fun `value needing rounding beyond scale 18 fails loudly, naming value and row`() {
        val tooPrecise = BigDecimal("0.1234567890123456789") // 19 fractional digits

        val ex = assertFailsWith<IllegalArgumentException> { spark.createDataFrame(listOf(Money(tooPrecise))) }
        assertTrue(ex.message!!.contains("scale"), "expected the scale in the message, got: ${ex.message}")
        assertTrue(ex.message!!.contains("row 0"), "expected the row index, got: ${ex.message}")
        assertTrue(ex.message!!.contains(tooPrecise.toPlainString()), "expected the offending value, got: ${ex.message}")
    }

    @Test
    fun `exactly-representable values still round-trip by numeric value`() {
        val rows = listOf(Money(BigDecimal("123.45")), Money(BigDecimal("0.000000000000000001")))

        val decoded = spark.createDataFrame(rows).asSequence<Money>().toList()

        assertEquals(0, rows[0].amount.compareTo(decoded[0].amount))
        assertEquals(0, rows[1].amount.compareTo(decoded[1].amount))
    }

    @Test
    fun `value with fewer than 18 fractional digits is not rejected`() {
        val decoded = spark.createDataFrame(listOf(Money(BigDecimal("1.125")))).asSequence<Money>().toList()
        assertEquals(0, BigDecimal("1.125").compareTo(decoded.single().amount))
    }
}
