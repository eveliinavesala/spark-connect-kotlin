package spark.kotlin.arrow

import classes.SparkTestBase
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.types.Metadata
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * B2: a caller-supplied schema must actually be respected -- names validated,
 * type families checked loudly, and the supplied nullability applied to the
 * produced DataFrame (the Unity Catalog all-nullable use case). Before this,
 * only field names/order were taken from the schema; types and nullability
 * silently came from the Kotlin types instead.
 */
class ProvidedSchemaTest : SparkTestBase() {
    private data class Event(
        val id: Int,
        val name: String,
    )

    private data class Money(
        val amount: java.math.BigDecimal,
    )

    private fun schemaOf(vararg fields: StructField) = StructType(fields.toList().toTypedArray())

    private fun field(
        name: String,
        type: org.apache.spark.sql.types.DataType,
        nullable: Boolean,
    ) = StructField(name, type, nullable, Metadata.empty())

    @Test
    fun `supplied all-nullable schema is applied to the produced DataFrame`() {
        val rows = listOf(Event(1, "a"), Event(2, "b"))
        val schema =
            schemaOf(
                field("id", DataTypes.IntegerType, true),
                field("name", DataTypes.StringType, true),
            )

        val df = spark.createDataFrame(rows, schema)

        assertEquals(listOf(true, true), df.schema().fields().map { it.nullable() })
        assertEquals(rows, df.asSequence<Event>().toList())
    }

    @Test
    fun `supplied non-nullable schema is kept when it matches the Kotlin types`() {
        val schema =
            schemaOf(
                field("id", DataTypes.IntegerType, false),
                field("name", DataTypes.StringType, false),
            )

        val df = spark.createDataFrame(listOf(Event(1, "a")), schema)

        assertEquals(listOf(false, false), df.schema().fields().map { it.nullable() })
    }

    @Test
    fun `supplied subset with reordered fields selects and orders columns`() {
        val schema =
            schemaOf(
                field("name", DataTypes.StringType, true),
                field("id", DataTypes.IntegerType, false),
            )

        val df = spark.createDataFrame(listOf(Event(7, "x")), schema)

        assertEquals(listOf("name", "id"), df.schema().fields().map { it.name() })
        assertEquals(listOf(Event(7, "x")), df.asSequence<Event>().toList())
    }

    @Test
    fun `supplied type mismatch fails loudly, naming the field`() {
        val schema =
            schemaOf(
                field("id", DataTypes.LongType, false),
                field("name", DataTypes.StringType, false),
            )

        val ex = assertFailsWith<IllegalStateException> { spark.createDataFrame(listOf(Event(1, "a")), schema) }
        assertTrue(ex.message!!.contains("'id'"), "expected the field name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("bigint"), "expected the supplied type, got: ${ex.message}")
    }

    @Test
    fun `supplied field with no matching Kotlin property fails, listing the names`() {
        val unknown =
            schemaOf(
                field("id", DataTypes.IntegerType, false),
                field("name", DataTypes.StringType, false),
                field("nope", DataTypes.StringType, true),
            )

        val ex = assertFailsWith<IllegalStateException> { spark.createDataFrame(listOf(Event(1, "a")), unknown) }
        assertTrue(ex.message!!.contains("nope"), "expected the unknown field name, got: ${ex.message}")
    }

    @Test
    fun `supplied decimal with a different scale fails loudly`() {
        val schema = schemaOf(field("amount", DataTypes.createDecimalType(10, 2), true))

        val ex = assertFailsWith<IllegalStateException> { spark.createDataFrame(listOf(Money(java.math.BigDecimal("1.23"))), schema) }
        assertTrue(ex.message!!.contains("'amount'"), "expected the field name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("38"), "expected the required precision, got: ${ex.message}")
    }
}
