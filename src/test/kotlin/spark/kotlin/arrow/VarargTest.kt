package spark.kotlin.arrow

import classes.SparkTestBase
import org.apache.spark.sql.RowFactory
import org.apache.spark.sql.types.DataTypes
import org.apache.spark.sql.types.Metadata
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.junit.jupiter.api.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Vararg constructor parameters are REJECTED at resolution with a clear
 * error — not supported. Measured during the javaNewInstance work
 * (2026-12-20): the JVM vararg ABI (one array argument) breaks the
 * newInstance fast path, and even the KFunction.call fallback fails
 * (`ClassCastException: Object[] -> String[]` for reference varargs;
 * primitive varargs failed earlier at schema resolution). The supported
 * shape is a List/Array constructor parameter.
 *
 * Plain (non-data) classes because Kotlin prohibits vararg in data-class
 * primary constructors.
 */
class VarargTest : SparkTestBase() {
    class WithVarargStrings(
        val id: Int,
        val name: String,
        vararg val tags: String,
    )

    class WithVarargInts(
        val id: Int,
        vararg val nums: Int,
    )

    private fun oneRowDf() =
        spark.createDataFrame(
            listOf(RowFactory.create(1, "x")),
            StructType(
                arrayOf(
                    StructField("id", DataTypes.IntegerType, false, Metadata.empty()),
                    StructField("name", DataTypes.StringType, false, Metadata.empty()),
                ),
            ),
        )

    @Test
    fun `reference vararg constructor is rejected at resolution with a clear error`() {
        val exception =
            assertFailsWith<IllegalStateException> {
                oneRowDf().asSequence<WithVarargStrings>()
            }
        println("surfaced: ${exception.message}")
        assertTrue(
            exception.message?.contains("vararg") == true &&
                exception.message?.contains("tags") == true,
            "expected a clear vararg rejection naming the parameter, got: ${exception.message}",
        )
    }

    @Test
    fun `primitive vararg constructor is rejected at resolution with a clear error`() {
        val exception =
            assertFailsWith<IllegalStateException> {
                oneRowDf().asSequence<WithVarargInts>()
            }
        println("surfaced: ${exception.message}")
        assertTrue(
            exception.message?.contains("vararg") == true &&
                exception.message?.contains("nums") == true,
            "expected a clear vararg rejection naming the parameter, got: ${exception.message}",
        )
    }
}
