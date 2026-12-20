package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

enum class Color { RED, GREEN, BLUE }

private data class WithColorEnum(
    val color: Color,
)

private data class WithSingleChar(
    val letter: Char,
)

/**
 * B6: top-level sealed classes decode through the "_type" discriminator
 * (round-trip with the B5 flattened encoding), plus fail-fast messages for
 * Char (empty/multi-character values) and enum (unknown constant).
 */
class SealedTopLevelDecodeTest : SparkTestBase() {
    @Test
    fun `top-level sealed round-trips exactly through flattened columns`() {
        val shapes = listOf<Shape>(Circle(1.5), Square(2.0), Circle(3.0))

        val decoded = spark.createDataFrame(shapes).asSequence<Shape>().toList()

        assertEquals(shapes, decoded)
    }

    @Test
    fun `top-level sealed with abstract declared property round-trips exactly`() {
        val shapes = listOf<ShapeWithColor>(ColoredCircle("red", 1.5))

        val decoded = spark.createDataFrame(shapes).asSequence<ShapeWithColor>().toList()

        assertEquals(shapes, decoded)
    }

    @Test
    fun `multi-level hierarchy round-trips through the intermediate sealed level`() {
        val vehicles = listOf<Vehicle>(Car(4), Bicycle(2))

        val decoded = spark.createDataFrame(vehicles).asSequence<Vehicle>().toList()

        assertEquals(vehicles, decoded)
    }

    @Test
    fun `data object leaf round-trips via objectInstance, not constructor`() {
        val statuses = listOf<Status>(Unknown, Active("2024-01-01"), Unknown)

        val decoded = spark.createDataFrame(statuses).asSequence<Status>().toList()

        assertEquals(statuses, decoded)
        assertTrue(decoded[0] === Unknown, "data object leaf should decode to the singleton instance")
    }

    @Test
    fun `unknown discriminator value fails, naming the value and known leaves`() {
        val df = spark.sql("SELECT CAST(1.5 AS DOUBLE) AS radius, CAST(NULL AS DOUBLE) AS side, 'Hexagon' AS _type")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<Shape>().toList() }
        assertTrue(ex.message!!.contains("Hexagon"), "expected the unknown value, got: ${ex.message}")
        assertTrue(ex.message!!.contains("Circle"), "expected the known leaves, got: ${ex.message}")
    }

    @Test
    fun `missing required column for a leaf fails, naming the column and the leaf`() {
        // Only "radius" present -- Square's required "side" has no default.
        val df = spark.sql("SELECT CAST(1.0 AS DOUBLE) AS radius, CAST('Square' AS STRING) AS _type")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<Shape>().toList() }
        assertTrue(ex.message!!.contains("'side'"), "expected the column name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("Square"), "expected the leaf name, got: ${ex.message}")
    }

    @Test
    fun `Char decode fails on an empty string instead of throwing an opaque index error`() {
        val df = spark.sql("SELECT '' AS letter")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<WithSingleChar>().toList() }
        assertTrue(ex.message!!.contains("letter"), "expected the column name, got: ${ex.message}")
        assertTrue(ex.message!!.contains("exactly one character"), "expected the reason, got: ${ex.message}")
    }

    @Test
    fun `Char decode fails on a multi-character string instead of silently truncating`() {
        val df = spark.sql("SELECT 'ab' AS letter")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<WithSingleChar>().toList() }
        assertTrue(ex.message!!.contains("\"ab\""), "expected the offending value, got: ${ex.message}")
    }

    @Test
    fun `single-character string still decodes to Char`() {
        val df = spark.sql("SELECT 'x' AS letter")

        assertEquals(listOf(WithSingleChar('x')), df.asSequence<WithSingleChar>().toList())
    }

    @Test
    fun `unknown enum constant fails, naming the enum, the value, and allowed constants`() {
        val df = spark.sql("SELECT 'PURPLE' AS color")

        val ex = assertFailsWith<IllegalStateException> { df.asSequence<WithColorEnum>().toList() }
        assertTrue(ex.message!!.contains("PURPLE"), "expected the bad value, got: ${ex.message}")
        assertTrue(ex.message!!.contains("Color"), "expected the enum class, got: ${ex.message}")
        assertTrue(ex.message!!.contains("RED"), "expected the allowed values, got: ${ex.message}")
    }
}
