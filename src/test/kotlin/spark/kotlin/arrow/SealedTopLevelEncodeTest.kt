package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * B5: a top-level sealed class used directly as T encodes as FLATTENED
 * top-level columns (matching reflect/'s top-level sealed inference): one
 * nullable column per distinct property name across all leaf subclasses,
 * plus a non-nullable "_type" discriminator. Only the row's actual leaf
 * populates its own fields; every other leaf's columns are null.
 * Replaces the B1 interim guard -- the review's silent-single-column bug
 * is now a supported, tested behavior.
 */
class SealedTopLevelEncodeTest : SparkTestBase() {
    // Leaf property named "_type" collides with the discriminator column.
    internal sealed class BadCollision

    internal data class CollidingLeaf(
        val _type: String,
    ) : BadCollision()

    @Test
    fun `top-level sealed encodes as flattened columns with discriminator`() {
        val df = spark.createDataFrame(listOf<Shape>(Circle(1.5), Square(2.0)))

        assertEquals(listOf("radius", "side", "_type"), df.schema().fields().map { it.name() })
        assertEquals(listOf(true, true, false), df.schema().fields().map { it.nullable() })

        val rows = df.collectAsList()
        assertEquals(2, rows.size)
        assertEquals(1.5, rows[0].getDouble(0), 1e-9)
        assertTrue(rows[0].isNullAt(1))
        assertEquals("Circle", rows[0].getString(2))
        assertTrue(rows[1].isNullAt(0))
        assertEquals(2.0, rows[1].getDouble(1), 1e-9)
        assertEquals("Square", rows[1].getString(2))
    }

    @Test
    fun `top-level sealed with an abstract declared property encodes all columns`() {
        // The exact review case: previously encoded a single "color" column,
        // silently dropping _type and subclass fields.
        val df = spark.createDataFrame(listOf<ShapeWithColor>(ColoredCircle("red", 1.0)))

        assertEquals(listOf("color", "radius", "_type"), df.schema().fields().map { it.name() })
        val row = df.collectAsList().single()
        assertEquals("red", row.getString(0))
        assertEquals(1.0, row.getDouble(1), 1e-9)
        assertEquals("ColoredCircle", row.getString(2))
    }

    @Test
    fun `multi-level hierarchy flattens through the intermediate sealed level, same-named leaf properties share one column`() {
        val df = spark.createDataFrame(listOf<Vehicle>(Car(4), Bicycle(2)))

        // Car and Motorcycle both declare "wheels" -- one shared column.
        // Column order follows sealedSubclasses leaf order (Bicycle before
        // Car/Motorcycle here).
        assertEquals(listOf("pedals", "wheels", "_type"), df.schema().fields().map { it.name() })
        val rows = df.collectAsList()
        assertEquals(4, rows[0].getInt(1))
        assertEquals("Car", rows[0].getString(2))
        assertTrue(rows[1].isNullAt(1))
        assertEquals(2, rows[1].getInt(0))
        assertEquals("Bicycle", rows[1].getString(2))
    }

    @Test
    fun `data object leaf encodes with all property columns null and only the discriminator set`() {
        val df = spark.createDataFrame(listOf<Status>(Unknown, Active("2024-01-01")))

        assertEquals(listOf("since", "_type"), df.schema().fields().map { it.name() })
        val rows = df.collectAsList()
        assertTrue(rows[0].isNullAt(0))
        assertEquals("Unknown", rows[0].getString(1))
        assertEquals("2024-01-01", rows[1].getString(0))
        assertEquals("Active", rows[1].getString(1))
    }

    @Test
    fun `leaf property named _type collides with the discriminator and fails at schema build`() {
        val ex = assertFailsWith<IllegalArgumentException> { spark.createDataFrame(listOf<BadCollision>(CollidingLeaf("x"))) }
        assertTrue(ex.message!!.contains("_type"), "expected the error to mention the collision, got: ${ex.message}")
        assertTrue(ex.message!!.contains("BadCollision"), "expected the error to name the hierarchy, got: ${ex.message}")
    }
}
