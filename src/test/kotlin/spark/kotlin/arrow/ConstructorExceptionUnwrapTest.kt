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
 * Constructor-body exceptions must surface as the ORIGINAL exception, not
 * wrapped in java.lang.reflect.InvocationTargetException — KFunction.call
 * reports them directly; newInstance wraps. constructorInvokerOf unwraps
 * InvocationTargetException to keep error quality identical between the two
 * invocation strategies.
 *
 * Input rows are built RAW (RowFactory + StructType) so the Validated
 * constructor never runs in the test JVM: the init require fires only when
 * the decode path constructs objects.
 */
class ConstructorExceptionUnwrapTest : SparkTestBase() {
    private data class Validated(
        val id: Int,
        val name: String,
    ) {
        init {
            require(id >= 0) { "id must be non-negative, was $id" }
        }
    }

    @Test
    fun `constructor require failure surfaces as IllegalArgumentException with original message`() {
        val df =
            spark.createDataFrame(
                listOf(RowFactory.create(1, "ok"), RowFactory.create(-1, "bad")),
                StructType(
                    arrayOf(
                        StructField("id", DataTypes.IntegerType, false, Metadata.empty()),
                        StructField("name", DataTypes.StringType, false, Metadata.empty()),
                    ),
                ),
            )
        val exception =
            assertFailsWith<IllegalArgumentException> {
                df.asSequence<Validated>().toList()
            }
        println("surfaced: ${exception::class.simpleName}: ${exception.message}")
        assertTrue(
            exception.message?.contains("id must be non-negative") == true,
            "expected the constructor's own require message, got: ${exception.message}",
        )
    }
}
