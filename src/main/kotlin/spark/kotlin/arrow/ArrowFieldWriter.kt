package spark.kotlin.arrow

import kotlinx.datetime.toJavaInstant
import kotlinx.datetime.toJavaLocalDate
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.BitVector
import org.apache.arrow.vector.DateDayVector
import org.apache.arrow.vector.DecimalVector
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.Float4Vector
import org.apache.arrow.vector.Float8Vector
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.SmallIntVector
import org.apache.arrow.vector.TimeStampMicroTZVector
import org.apache.arrow.vector.TinyIntVector
import org.apache.arrow.vector.VarCharVector
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.complex.MapVector
import org.apache.arrow.vector.complex.StructVector
import java.math.BigDecimal
import java.math.RoundingMode
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate
import kotlin.reflect.KClass
import kotlin.reflect.KProperty1
import kotlin.reflect.full.memberProperties
import kotlin.reflect.jvm.isAccessible

/**
 * Writes one raw Kotlin value into an Arrow vector at `rowIndex`.
 * Direct field conversion avoids Spark Row representations, which cannot supply the offsets and
 * child-vector writes required by Arrow collection and struct fields.
 */
internal fun interface ArrowFieldWriter {
    fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    )
}

internal object DoubleFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as Float8Vector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Double)
    }
}

internal object IntFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as IntVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Int)
    }
}

internal object LongFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as BigIntVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Long)
    }
}

internal object BooleanFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as BitVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, if (value as Boolean) 1 else 0)
    }
}

internal object StringFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as VarCharVector
        if (value == null) {
            v.setNull(rowIndex)
        } else {
            v.setSafe(rowIndex, (value as String).toByteArray(StandardCharsets.UTF_8))
        }
    }
}

/** Writes a Short into [SmallIntVector], preserving its signed 16-bit representation. */
internal object ShortFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as SmallIntVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Short)
    }
}

/** Writes a Byte into [TinyIntVector], preserving its signed 8-bit representation. */
internal object ByteFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as TinyIntVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Byte)
    }
}

/** Writes a Float into [Float4Vector], preserving its single-precision representation. */
internal object FloatFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as Float4Vector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as Float)
    }
}

/**
 * Writes [BigDecimal] values at [DECIMAL_SCALE], Spark's default scale for an undeclared decimal.
 * DecimalVector requires a fixed scale, so values needing rounding are rejected rather than losing
 * fractional precision silently. Compare decoded values with `compareTo`, because `equals` includes scale.
 */
internal object DecimalFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as DecimalVector
        if (value == null) {
            v.setNull(rowIndex)
        } else {
            // Reject values that cannot be represented exactly at DECIMAL_SCALE.
            val unscaled = value as BigDecimal
            val rescaled =
                try {
                    unscaled.setScale(DECIMAL_SCALE, RoundingMode.UNNECESSARY)
                } catch (e: ArithmeticException) {
                    throw IllegalArgumentException(
                        "BigDecimal value $unscaled at row $rowIndex has more than $DECIMAL_SCALE fractional " +
                            "digits; it cannot be represented exactly at scale $DECIMAL_SCALE without rounding. " +
                            "Round the value explicitly before encoding.",
                        e,
                    )
                }
            v.setSafe(rowIndex, rescaled)
        }
    }
}

internal const val DECIMAL_PRECISION = 38
internal const val DECIMAL_SCALE = 18

/** Writes a Char as UTF-8 text because Arrow has no separate character vector type. */
internal object CharFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as VarCharVector
        if (value == null) {
            v.setNull(rowIndex)
        } else {
            v.setSafe(rowIndex, value.toString().toByteArray(StandardCharsets.UTF_8))
        }
    }
}

/** Writes an enum's [Enum.name] as UTF-8 text so decoding can resolve the constant by name. */
internal object EnumFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as VarCharVector
        if (value == null) {
            v.setNull(rowIndex)
        } else {
            v.setSafe(rowIndex, (value as Enum<*>).name.toByteArray(StandardCharsets.UTF_8))
        }
    }
}

/** Writes a value class through its backing property so it uses the backing type's Arrow representation. */
internal class ValueClassFieldWriter(
    private val inner: ArrowFieldWriter,
    private val unwrapper: (Any) -> Any?,
) : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        if (value == null) {
            inner.write(vector, rowIndex, null)
            return
        }
        inner.write(vector, rowIndex, unwrapper(value))
    }
}

/**
 * Writes a List/Set/Array into a [ListVector].
 * Arrow's offsets identify each row's range in one shared child vector, so [elementWriter]
 * can encode elements recursively without allocating a vector per row.
 */
internal class ListFieldWriter(
    private val elementWriter: ArrowFieldWriter,
) : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as ListVector
        if (value == null) {
            v.setNull(rowIndex)
            return
        }
        val childVector = v.dataVector
        val startIndex = v.startNewValue(rowIndex)
        var childIndex = startIndex
        val iterable: Iterable<*> =
            when (value) {
                is Iterable<*> -> value
                is Array<*> -> value.asIterable()
                else -> error("ListFieldWriter received a non-collection value: ${value::class.simpleName}")
            }
        for (element in iterable) {
            elementWriter.write(childVector, childIndex, element)
            childIndex++
        }
        v.endValue(rowIndex, childIndex - startIndex)
    }
}

/**
 * Writes a Pair, Triple, or data class into a StructVector.
 * Child writers share the parent's row index, allowing named properties to map directly to struct fields.
 */
internal class StructFieldWriter(
    private val childNames: List<String>,
    private val childWriters: List<ArrowFieldWriter>,
    private val valueExtractors: List<(Any) -> Any?>,
) : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as StructVector
        if (value == null) {
            v.setNull(rowIndex)
            return
        }
        v.setIndexDefined(rowIndex)
        for (i in childNames.indices) {
            val childValue = valueExtractors[i](value)
            childWriters[i].write(v.getChild(childNames[i]), rowIndex, childValue)
        }
    }
}

/** Writes a [LocalDate] as epoch days, the unit required by Arrow's day-resolution date vector. */
internal object LocalDateFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as DateDayVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, (value as LocalDate).toEpochDay().toInt())
    }
}

/** Writes an [Instant] as epoch microseconds; UTC labels the timestamp without changing its epoch value. */
internal object InstantFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as TimeStampMicroTZVector
        if (value == null) {
            v.setNull(rowIndex)
        } else {
            val instant = value as Instant
            val micros = instant.epochSecond * 1_000_000L + instant.nano / 1_000L
            v.setSafe(rowIndex, micros)
        }
    }
}

/** Writes a [ByteArray] directly because Arrow binary vectors use the same byte representation. */
internal object ByteArrayFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as org.apache.arrow.vector.VarBinaryVector
        if (value == null) v.setNull(rowIndex) else v.setSafe(rowIndex, value as ByteArray)
    }
}

/**
 * Writes kotlinx.datetime values through their java.time equivalents.
 * Conversion lets both APIs share the same epoch encoding and vector writers without duplicate date math.
 */
internal object KotlinxInstantFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        if (value == null) {
            InstantFieldWriter.write(vector, rowIndex, null)
        } else {
            InstantFieldWriter.write(vector, rowIndex, (value as kotlinx.datetime.Instant).toJavaInstant())
        }
    }
}

internal object KotlinxLocalDateFieldWriter : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        if (value == null) {
            LocalDateFieldWriter.write(vector, rowIndex, null)
        } else {
            LocalDateFieldWriter.write(vector, rowIndex, (value as kotlinx.datetime.LocalDate).toJavaLocalDate())
        }
    }
}

/**
 * Writes a Map as Arrow entries containing key/value children.
 * Reusing [entryWriter] preserves nested type conversion, while MapVector offsets delimit each row's entries.
 */
internal class MapFieldWriter(
    private val entryWriter: ArrowFieldWriter,
) : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as MapVector
        if (value == null) {
            v.setNull(rowIndex)
            return
        }
        val entryVector = v.dataVector
        val startIndex = v.startNewValue(rowIndex)
        var childIndex = startIndex
        for (entry in (value as Map<*, *>).entries) {
            entryWriter.write(entryVector, childIndex, entry)
            childIndex++
        }
        v.endValue(rowIndex, childIndex - startIndex)
    }
}

/**
 * Writes a sealed value into a flattened struct so all leaf types share one schema.
 * `_type` contains [sealedLabel], and fields absent from the runtime leaf are null.
 * Leaf property mappings are precomputed to avoid member lookup during each row write.
 */
internal class SealedClassFieldWriter(
    leaves: List<KClass<*>>,
    private val fieldNames: List<String>,
    private val fieldWriters: List<ArrowFieldWriter>,
) : ArrowFieldWriter {
    private val perLeafProperties: Map<KClass<*>, List<KProperty1<out Any, *>?>> =
        leaves.associateWith { leaf ->
            val props = leaf.memberProperties.onEach { it.isAccessible = true }
            fieldNames.map { fieldName -> props.find { it.name == fieldName } }
        }

    private val leafLabels: Map<KClass<*>, String> = leaves.associateWith { it.sealedLabel() }

    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as StructVector
        if (value == null) {
            v.setNull(rowIndex)
            return
        }
        v.setIndexDefined(rowIndex)
        val leafClass = value::class
        val leafProperties =
            perLeafProperties[leafClass]
                ?: error(
                    "SealedClassFieldWriter: ${leafClass.simpleName} is not one of the known leaf " +
                        "subclasses (${perLeafProperties.keys.map { it.simpleName }})",
                )

        for (i in fieldNames.indices) {
            val property = leafProperties[i]
            val fieldValue =
                if (property != null) {
                    @Suppress("UNCHECKED_CAST")
                    (property as KProperty1<Any, *>).call(value)
                } else {
                    null
                }
            fieldWriters[i].write(v.getChild(fieldNames[i]), rowIndex, fieldValue)
        }

        val typeVector = v.getChild("_type") as VarCharVector
        typeVector.setSafe(
            rowIndex,
            (leafLabels[leafClass] ?: error("SealedClassFieldWriter: no discriminator label for ${leafClass.simpleName}"))
                .toByteArray(StandardCharsets.UTF_8),
        )
    }
}

/**
 * Primitive multi-value columns (`DoubleArray`/`FloatArray`/`IntArray`/`LongArray`)
 * are encoded as `ArrowType.List` with a non-nullable child ("element"), NOT via
 * the generic List<*> path: Kotlin primitive arrays are neither Iterable nor
 * `Array<*>`, and boxing every element into Any? would defeat the entire
 * point (D1: embeddings/feature vectors without per-element boxing).
 * The child type matches the primitive exactly (Float8/Float4/Int32/Int64), so
 * Spark sees a normal ArrayType(DoubleType/FloatType/IntegerType/LongType).
 */
internal enum class PrimitiveArrayKind(
    val kClass: KClass<out Any>,
) {
    DOUBLE(DoubleArray::class),
    FLOAT(FloatArray::class),
    INT(IntArray::class),
    LONG(LongArray::class),
    ;

    companion object {
        fun of(kClass: KClass<*>): PrimitiveArrayKind? = entries.firstOrNull { it.kClass == kClass }
    }
}

internal class PrimitiveArrayFieldWriter(
    private val kind: PrimitiveArrayKind,
) : ArrowFieldWriter {
    override fun write(
        vector: org.apache.arrow.vector.FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        if (value == null) {
            (vector as ListVector).setNull(rowIndex)
            return
        }
        val list = vector as ListVector
        val size =
            when (kind) {
                PrimitiveArrayKind.DOUBLE -> (value as DoubleArray).size
                PrimitiveArrayKind.FLOAT -> (value as FloatArray).size
                PrimitiveArrayKind.INT -> (value as IntArray).size
                PrimitiveArrayKind.LONG -> (value as LongArray).size
            }
        val start = list.startNewValue(rowIndex)
        if (start.toLong() + size > Int.MAX_VALUE) {
            error(
                "column '${list.name}': row $rowIndex would exceed the Int32 offset space of the " +
                    "ListVector (Arrow lists are limited to 2^31-1 total elements). Split the write.",
            )
        }
        when (kind) {
            PrimitiveArrayKind.DOUBLE -> {
                val values = value as DoubleArray
                val child = list.dataVector as Float8Vector
                values.forEachIndexed { i, v -> child.setSafe(start + i, v) }
                list.endValue(rowIndex, values.size)
            }
            PrimitiveArrayKind.FLOAT -> {
                val values = value as FloatArray
                val child = list.dataVector as Float4Vector
                values.forEachIndexed { i, v -> child.setSafe(start + i, v) }
                list.endValue(rowIndex, values.size)
            }
            PrimitiveArrayKind.INT -> {
                val values = value as IntArray
                val child = list.dataVector as IntVector
                values.forEachIndexed { i, v -> child.setSafe(start + i, v) }
                list.endValue(rowIndex, values.size)
            }
            PrimitiveArrayKind.LONG -> {
                val values = value as LongArray
                val child = list.dataVector as BigIntVector
                values.forEachIndexed { i, v -> child.setSafe(start + i, v) }
                list.endValue(rowIndex, values.size)
            }
        }
    }
}
