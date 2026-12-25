package spark.kotlin.arrow

import classes.SparkTestBase
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.types.Metadata
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.RowFactory
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Primitive arrays (DoubleArray/FloatArray/IntArray/LongArray) must encode to
 * Arrow List columns with primitive children and round-trip without boxing.
 * ByteArray is covered elsewhere (VarBinaryVector) and stays special-cased.
 */
class PrimitiveArrayTest : SparkTestBase() {
    private data class WithDoubleArray(
        val id: Int,
        val values: DoubleArray,
    )

    @Test
    fun `DoubleArray round-trips exactly`() {
        val rows =
            listOf(
                WithDoubleArray(1, doubleArrayOf()),
                WithDoubleArray(2, doubleArrayOf(1.5)),
                WithDoubleArray(3, doubleArrayOf(1.0, -2.5, 3.25, 1e10, -0.0, Double.NaN)),
                WithDoubleArray(4, DoubleArray(1024) { it * 0.5 }),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithDoubleArray>().toList()
        println("decoded sizes: ${decoded.map { it.values.size }}")
        assertEquals(rows.size, decoded.size)
        rows.zip(decoded).forEach { (expected, actual) ->
            assertEquals(expected.id, actual.id)
            assertTrue(expected.values.contentEquals(actual.values), "array mismatch at id=${expected.id}")
        }
    }

    private data class WithFloatArray(
        val id: Int,
        val values: FloatArray,
    )

    private data class WithIntArray(
        val id: Int,
        val values: IntArray,
    )

    private data class WithLongArray(
        val id: Int,
        val values: LongArray,
    )

    @Test
    fun `FloatArray IntArray LongArray round-trip`() {
        val floats = spark.createDataFrame(listOf(WithFloatArray(1, floatArrayOf(0.5f, -1.25f, Float.NaN)))).asSequence<WithFloatArray>().toList()
        val ints = spark.createDataFrame(listOf(WithIntArray(1, intArrayOf(0, Int.MAX_VALUE, Int.MIN_VALUE)))).asSequence<WithIntArray>().toList()
        val longs = spark.createDataFrame(listOf(WithLongArray(1, longArrayOf(0L, Long.MAX_VALUE, Long.MIN_VALUE)))).asSequence<WithLongArray>().toList()
        println("floats: ${floats[0].values.toList()}, ints: ${ints[0].values.toList()}, longs: ${longs[0].values.toList()}")
        assertTrue(floats[0].values.contentEquals(floatArrayOf(0.5f, -1.25f, Float.NaN)))
        assertTrue(ints[0].values.contentEquals(intArrayOf(0, Int.MAX_VALUE, Int.MIN_VALUE)))
        assertTrue(longs[0].values.contentEquals(longArrayOf(0L, Long.MAX_VALUE, Long.MIN_VALUE)))
    }

    private data class WithNullableArray(
        val id: Int,
        val values: DoubleArray?,
    )

    @Test
    fun `nullable primitive arrays round-trip with nulls and values`() {
        val rows =
            listOf(
                WithNullableArray(1, doubleArrayOf(1.0, 2.0)),
                WithNullableArray(2, null),
                WithNullableArray(3, doubleArrayOf(3.5)),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithNullableArray>().toList()
        println("decoded nullable: ${decoded.map { it.values?.toList() }}")
        assertEquals(listOf(doubleArrayOf(1.0, 2.0).toList(), null, doubleArrayOf(3.5).toList()), decoded.map { it.values?.toList() })
    }

    private data class WithNestedArrays(
        val id: Int,
        val matrix: List<DoubleArray>,
    )

    @Test
    fun `List of primitive arrays nests correctly`() {
        val rows =
            listOf(
                WithNestedArrays(1, listOf(doubleArrayOf(1.0, 2.0), doubleArrayOf(3.0))),
                WithNestedArrays(2, listOf(doubleArrayOf())),
                WithNestedArrays(3, emptyList()),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithNestedArrays>().toList()
        println("decoded nested: ${decoded.map { it.matrix.map { a -> a.toList() } }}")
        assertEquals(rows.size, decoded.size)
        rows.zip(decoded).forEach { (expected, actual) ->
            assertEquals(expected.matrix.size, actual.matrix.size)
            expected.matrix.zip(actual.matrix).forEach { (e, a) -> assertTrue(e.contentEquals(a)) }
        }
    }

    @Test
    fun `primitive array inside a nested struct round-trips`() {
        data class Inner(
            val tag: String,
            val weights: DoubleArray,
        )
        data class Outer(
            val id: Int,
            val inner: Inner,
        )
        val rows =
            listOf(
                Outer(1, Inner("a", doubleArrayOf(0.5, 1.5))),
                Outer(2, Inner("b", doubleArrayOf())),
            )
        val decoded = spark.createDataFrame(rows).asSequence<Outer>().toList()
        println("decoded nested-struct: ${decoded}")
        assertEquals(rows.size, decoded.size)
        rows.zip(decoded).forEach { (e, a) ->
            assertEquals(e.inner.tag, a.inner.tag)
            assertTrue(e.inner.weights.contentEquals(a.inner.weights))
        }
    }

    @Test
    fun `provided ArrayType(DoubleType) schema is accepted for double arrays`() {
        val schema =
            StructType(
                arrayOf(
                    StructField("id", DataTypes.IntegerType, false, Metadata.empty()),
                    StructField(
                        "values",
                        DataTypes.createArrayType(DataTypes.DoubleType, false),
                        false,
                        Metadata.empty(),
                    ),
                ),
            )
        val rows = listOf(WithDoubleArray(1, doubleArrayOf(1.0, 2.0, 3.0)))
        val decoded = spark.createDataFrame(rows, schema).asSequence<WithDoubleArray>().toList()
        println("decoded with provided schema: ${decoded.map { it.values.toList() }}")
        assertTrue(decoded[0].values.contentEquals(doubleArrayOf(1.0, 2.0, 3.0)))
    }

    @Test
    fun `mismatched provided element type is rejected`() {
        val schema =
            StructType(
                arrayOf(
                    StructField("id", DataTypes.IntegerType, false, Metadata.empty()),
                    StructField(
                        "values",
                        DataTypes.createArrayType(DataTypes.IntegerType, false),
                        false,
                        Metadata.empty(),
                    ),
                ),
            )
        val rows = listOf(WithDoubleArray(1, doubleArrayOf(1.0)))
        val failure =
            kotlin.runCatching { spark.createDataFrame(rows, schema) }.exceptionOrNull()
        println("rejected mismatched schema: ${failure?.message}")
        assertTrue(failure != null, "expected provided schema with Int element type to be rejected for a DoubleArray column")
    }
}
