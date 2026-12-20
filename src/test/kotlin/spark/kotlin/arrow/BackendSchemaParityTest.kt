package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import spark.kotlin.reflect.getSparkSchema
import java.math.BigDecimal
import java.time.LocalDate
import kotlin.reflect.typeOf
import kotlin.test.assertEquals

/**
 * Golden-schema parity across backends (C5/C6): for a shared fixture, the
 * Arrow backend's produced DataFrame schema must agree with the reflect
 * backend's inferred schema on (name, Spark type, nullability) — order aside
 * (reflect uses memberProperties, Arrow uses constructor declaration order).
 * The C5 fix specifically aligns collection/map/struct nullability:
 * reflect gave `tags: array (nullable = false)` while Arrow used to
 * unconditionally claim nullable.
 */
class BackendSchemaParityTest : SparkTestBase() {
    private data class Inner(
        val x: Int,
        val note: String?,
    )

    private data class ParityFixture(
        val id: Int,
        val big: Long,
        val small: Short,
        val tiny: Byte,
        val ratio: Double,
        val approx: Float,
        val flag: Boolean,
        val name: String,
        val amount: BigDecimal,
        val day: LocalDate,
        val blob: ByteArray,
        val nameOpt: String?,
        val tags: List<String>,
        val tagsOpt: List<Int>?,
        val props: Map<String, Int>,
        val propsOpt: Map<String, Int>?,
        val inner: Inner,
        val innerOpt: Inner?,
    )

    private fun fieldsOf(schema: org.apache.spark.sql.types.StructType): Map<String, Pair<String, Boolean>> =
        schema.fields().associate { it.name() to (canonicalTypeString(it.dataType()) to it.nullable()) }

    /**
     * Top-level order is already compared via the C6 test; what must match
     * here is CONTENT. Struct child ORDER differs by design (reflect uses
     * memberProperties, Arrow uses constructor declaration order), so sort
     * struct children canonically in the type string.
     */
    private fun canonicalTypeString(dataType: org.apache.spark.sql.types.DataType): String =
        when (dataType) {
            is org.apache.spark.sql.types.StructType ->
                org.apache.spark.sql.types
                    .StructType(dataType.fields().sortedBy { it.name() }.toTypedArray())
                    .simpleString()
            else -> dataType.simpleString()
        }

    @Test
    fun `arrow and reflect backends produce the same schema shape for the shared fixture`() {
        val rows =
            listOf(
                ParityFixture(
                    1, 2L, 3.toShort(), 4.toByte(), 0.5, 0.25f, true, "n",
                    BigDecimal("1.5"), LocalDate.of(2024, 1, 1), byteArrayOf(1, 2), null,
                    listOf("a"), null, mapOf("k" to 1), null, Inner(9, "i"), null,
                ),
            )

        val arrowSchema = fieldsOf(spark.createDataFrame(rows).schema())
        val reflectSchema = fieldsOf(getSparkSchema(typeOf<ParityFixture>()))

        assertEquals(reflectSchema, arrowSchema)
    }

    @Test
    fun `arrow top-level columns follow constructor declaration order`() {
        // Declaration order is deliberately non-alphabetical: memberProperties
        // ordering must NOT leak through.
        data class Ordered(
            val zed: Int,
            val alpha: String,
            val mid: Boolean,
        )

        val df = spark.createDataFrame(listOf(Ordered(1, "a", true)))

        assertEquals(listOf("zed", "alpha", "mid"), df.schema().fields().map { it.name() })
    }
}
