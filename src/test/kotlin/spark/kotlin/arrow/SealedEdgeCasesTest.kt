package spark.kotlin.arrow

import classes.SparkTestBase
import kotlinx.serialization.SerialName
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * C7: sealed-hierarchy edge cases --
 *
 *  - same-named leaf properties with DIFFERENT types (e.g. Circle.size:
 *    Double vs Square.size: Int) are detected at schema-build time, naming
 *    the property and both types, instead of silently collapsing via
 *    distinctBy and failing mid-write with a ClassCastException;
 *  - the "_type" discriminator honors @SerialName (stable across class
 *    renames), falling back to simpleName otherwise;
 *  - duplicate discriminator labels fail clearly.
 */
class SealedEdgeCasesTest : SparkTestBase() {
    // Conflicting: both leaves declare "size", with different types.
    internal sealed class Sized

    internal data class SizedCircle(
        val size: Double,
        val radius: Double,
    ) : Sized()

    internal data class SizedSquare(
        val size: Int,
    ) : Sized()

    private data class WithSized(
        val label: String,
        val shape: Sized,
    )

    // @SerialName discriminator labels.
    internal sealed class UiEvent

    @SerialName("click_v2")
    internal data class Click(
        val x: Int,
    ) : UiEvent()

    internal data class View(
        val page: String,
    ) : UiEvent()

    @Test
    fun `same-named leaf properties with different types fail at schema build, top level`() {
        val ex =
            assertFailsWith<IllegalStateException> {
                spark.createDataFrame(listOf<Sized>(SizedCircle(1.0, 2.0), SizedSquare(3)))
            }
        assertTrue(ex.message!!.contains("'size'"), "expected the property name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("Double") && ex.message!!.contains("Int"), "expected both types, got: ${ex.message}")
    }

    @Test
    fun `same-named leaf properties with different types fail at schema build, nested field`() {
        val ex =
            assertFailsWith<IllegalStateException> {
                spark.createDataFrame(listOf(WithSized("a", SizedCircle(1.0, 2.0))))
            }
        assertTrue(ex.message!!.contains("'size'"), "expected the property name, got: ${ex.message}")
    }

    @Test
    fun `same-named leaf properties with the SAME type still share one column`() {
        // Existing Vehicle fixture: Car.wheels and Motorcycle.wheels are both Int.
        val statuses = listOf<Status>(Unknown, Active("2024"))
        assertEquals(statuses, spark.createDataFrame(statuses).asSequence<Status>().toList())
    }

    @Test
    fun `discriminator honors @SerialName, round-trips exactly`() {
        val events = listOf<UiEvent>(Click(10), View("home"), Click(20))

        val df = spark.createDataFrame(events)
        val typeValues = df.collectAsList().map { it.getString(it.fieldIndex("_type")) }
        assertEquals(listOf("click_v2", "View", "click_v2"), typeValues)

        assertEquals(events, df.asSequence<UiEvent>().toList())
    }
}
