package spark.kotlin.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.complex.StructVector
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.arrow.vector.VectorSchemaRoot
import kotlin.reflect.full.createType
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Pure unit test (no Spark container) for finding N11: a NESTED sealed
 * struct whose data is missing a child column must still decode when the
 * corresponding leaf constructor parameter declares a default (callBy
 * substitutes it). Before the fix, nested sealed decode always used
 * positional call() and NPE'd on the missing child.
 */
class NestedSealedMissingChildTest {
    sealed class Shape {
        data class Circle(
            val radius: Double,
        ) : Shape()

        data class Square(
            val size: Double,
            val label: String = "sq",
        ) : Shape()
    }

    @Test
    fun `nested sealed leaf decodes with default when its child column is absent`() {
        RootAllocator(Long.MAX_VALUE).use { allocator ->
            // The struct carries _type + radius + size, but NOT Square.label —
            // simulating schema drift where that column was removed.
            val schema =
                Schema(
                    listOf(
                        Field("shape", FieldType.notNullable(ArrowType.Struct()), null),
                    ),
                )
            val root = VectorSchemaRoot.create(schema, allocator)
            root.use {
                val struct = root.getVector("shape") as StructVector
                val type = struct.addOrGet("_type", FieldType.notNullable(ArrowType.Utf8()), VarCharVector::class.java)
                // Build the children explicitly to control exactly which exist.
                val radius = struct.addOrGet("radius", FieldType.nullable(ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), org.apache.arrow.vector.Float8Vector::class.java)
                val size = struct.addOrGet("size", FieldType.nullable(ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)), org.apache.arrow.vector.Float8Vector::class.java)
                type.allocateNew(1)
                radius.allocateNew(1)
                size.allocateNew(1)
                type.setSafe(0, "Square".toByteArray())
                radius.setNull(0)
                size.set(0, 2.0)
                struct.setIndexDefined(0)
                root.rowCount = 1

                val reader = resolveFieldReader(struct, Shape::class.createType())
                val decoded = reader.read(0)

                assertEquals(Shape.Square(2.0, "sq"), decoded)
            }
        }
    }
}
