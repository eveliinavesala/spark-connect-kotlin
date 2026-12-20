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
 * Writes a single Kotlin value into an Arrow [FieldVector] at a given row
 * index.
 *
 * Real correction from the first version of this file: writers used to
 * expect an already-Spark-converted value (post reflect/'s
 * convertKotlinValueToSpark). That was a no-op for the five original
 * primitives (convertKotlinValueToSpark's dispatch chain falls through to
 * a trivial passthrough for all of them), but would be actively wrong for
 * a List field -- convertKotlinValueToSpark converts a Kotlin collection
 * into a Scala Seq (the right shape for a Spark Row, the wrong shape for
 * Arrow's ListVector, which needs raw element-by-element writes via
 * startNewValue/endValue, not a pre-built Seq object). Writers now consume
 * raw Kotlin values directly, symmetric with how readers produce final
 * Kotlin values directly on the decode side -- no separate conversion step
 * anywhere in the hot path, on either side.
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

/** SmallIntVector.setSafe(index, Short) -- confirmed by direct structural analogy to IntVector/BigIntVector/TinyIntVector (the last already proven in the ml/ package's ArrowBatchDecoder for the Vector/Matrix UDT's type discriminator), not independently verified against Arrow's own source the way Float4Vector/DecimalVector were. */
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

/** TinyIntVector.setSafe(index, Byte) -- the read direction (TinyIntVector.get(index): Byte) was already confirmed directly in the ml/ package (Vector/Matrix UDT's "type" discriminator field); the write direction follows the same, already-established BaseFixedWidthVector setSafe(int, T) pattern every other leaf writer here uses. */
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

/** Float4Vector.setSafe(index, Float) -- Float4Vector.get(index): Float was already confirmed directly in the ml/ package's ArrowBatchDecoder (ALS's FloatType prediction column); this is the write-direction counterpart of that same, already-proven type. */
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
 * Writes a Kotlin BigDecimal into a DecimalVector -- genuinely different
 * from every other leaf writer here, because DecimalVector.setSafe(index,
 * BigDecimal) requires the value's scale to EXACTLY match the vector's
 * configured scale, confirmed by a real production error found while
 * researching this: "BigDecimal scale must equal that in the Arrow
 * vector: 15 != 10" (DecimalUtility.checkPrecisionAndScale, called
 * internally by setSafe). Unlike Spark SQL, where a DecimalType(p,s) is
 * declared explicitly per column, a Kotlin BigDecimal field carries no
 * such declaration -- every value in the list could carry a genuinely
 * different scale. Resolved the same way Spark itself resolves an
 * otherwise-undeclared decimal: DECIMAL_SCALE/DECIMAL_PRECISION below
 * match DecimalType.SYSTEM_DEFAULT (38, 18), and every value is rescaled
 * to exactly that scale before being written -- with RoundingMode.
 * UNNECESSARY, so a value needing rounding fails loudly instead of being
 * silently altered.
 *
 * Real, deliberate consequence, not a bug: round-trip equality has to be
 * checked by numeric value (BigDecimal.compareTo() == 0), not
 * BigDecimal.equals() -- the decoded value's scale will be 18 regardless
 * of what scale the original Kotlin value had, the same normalization
 * Spark's own DecimalType(38,18) would apply.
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
            // RoundingMode.UNNECESSARY, not HALF_UP: silently rounding a
            // value with more than DECIMAL_SCALE fractional digits would
            // corrupt financial data without any signal. Round-trip equality
            // is still by numeric value (compareTo), since the decoded
            // value's scale is DECIMAL_SCALE regardless.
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

/**
 * Writes a Char into a String-typed vector -- the write-direction mirror
 * of CharFieldValueReader. Real gap this class fixes: before this, Char
 * fields worked only by accident, because convertKotlinValueToSpark used
 * to convert a Char to a String before the writer ever saw it. Once that
 * conversion step was removed from the row loop (correctly, for the List/
 * Struct work), nothing was left to make this conversion happen -- caught
 * by an actual test failure ("arrowTypeFor does not yet support Char"),
 * not anticipated up front.
 */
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

/**
 * Writes an Enum's name() into a String-typed vector -- the write-direction
 * mirror of EnumFieldValueReader. Same real gap as CharFieldWriter: relied
 * on convertKotlinValueToSpark's Enum->name() conversion happening upstream,
 * which stopped happening once that call was removed from the row loop.
 */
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

/**
 * Unwraps a value class and writes its backing value via the
 * recursively-resolved [inner] writer -- the write-direction mirror of
 * ValueClassFieldValueReader. Same real gap: relied on
 * convertKotlinValueToSpark's convertValueClassToSpark unwrapping, which
 * stopped happening once that call was removed from the row loop.
 */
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
 * Writes a Kotlin Collection (List/Set) or Array into a [ListVector] --
 * the CSR-style (offsets + flat child data) representation Arrow uses for
 * variable-length lists, matching Spark's own ArraySerializer exactly:
 * `startNewValue(rowIndex)` marks where this row's slice begins in the
 * (single, shared, flattened) child vector, then each element is written
 * via the recursively-resolved [elementWriter] at a running child index,
 * and `endValue(rowIndex, count)` finalizes the slice length. One flat
 * child vector serves every row -- not one vector-per-row, which is
 * exactly why this representation exists: cache-friendly, GC-friendly,
 * the same idea as a CSR sparse matrix or a graph's adjacency-list layout.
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
 * Writes a Kotlin object (Pair, Triple, or a plain nested data class) into
 * a StructVector -- Arrow's fixed-arity record type, where every named
 * child vector is aligned 1:1 with the SAME row index as its parent
 * (unlike ListVector's variable-length CSR layout, a struct's children are
 * just as many fixed-length columns as a top-level VectorSchemaRoot has,
 * nested one level deeper).
 *
 * Matches Spark's own StructSerializer exactly (confirmed directly from
 * ArrowSerializer.scala): struct.setNull(index) for a null value,
 * struct.setIndexDefined(index) otherwise, then each child field is
 * written independently via its own recursively-resolved writer.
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
        val v = vector as org.apache.arrow.vector.complex.StructVector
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

/**
 * Writes a java.time.LocalDate into a DateDayVector (days since epoch),
 * confirmed against Spark's own ArrowSerializer.scala (LocalDateEncoder
 * case, DateDayVector, days computed the same underlying way
 * SparkDateTimeUtils.localDateToDays does -- LocalDate.toEpochDay() is the
 * standard java.time equivalent, not an internal Spark utility, so it's
 * called directly here rather than reimplementing Spark's private helper).
 *
 * No elvis operator anywhere in this conversion -- LocalDate.toEpochDay()
 * is a plain, non-nullable Long, cast directly to Int with no fallback
 * path that could silently mask a bad value.
 */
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

/**
 * Writes a java.time.Instant into a TimeStampMicroTZVector (microseconds
 * since epoch, WITH a timezone declared in the schema -- confirmed
 * directly from Spark's own ArrowSerializer.scala: InstantEncoder pairs
 * with TimeStampMicroTZVector specifically, not the plain
 * TimeStampMicroVector that LocalDateTime uses, even though an Instant
 * itself carries no timezone. "UTC" is the correct, unambiguous choice
 * for that declared timezone: an Instant's epoch-micros value doesn't
 * depend on any timezone to begin with, so there's no real ambiguity to
 * resolve by picking a different one.
 *
 * epochSecond/nano are both plain, non-nullable Long/Int from a real
 * Instant -- no elvis operator, no cast-with-fallback anywhere in this
 * conversion. Worth being explicit about that here specifically: this is
 * exactly the type family (Instant/Timestamp) where a silent elvis-operator
 * fallback in this project's serialization/ package previously masked a
 * real bug (a type-mismatch case falling through to re-reading a column
 * instead of throwing) -- the discipline for this file is a hard cast that
 * throws loudly on a genuine type mismatch, not a safe-cast-with-fallback
 * that could paper over one.
 */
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

/**
 * Writes a Kotlin ByteArray into a VarBinaryVector -- the simplest of every
 * writer in this file, since VarBinaryVector shares BaseVariableWidthVector
 * with VarCharVector and needs no encoding step at all (raw bytes in, raw
 * bytes out, unlike String's UTF-8 conversion).
 */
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
 * kotlinx.datetime.Instant/LocalDate delegate to the already-proven
 * InstantFieldWriter/LocalDateFieldWriter rather than reimplementing
 * epoch-math for a second time -- converted via toJavaInstant()/
 * toJavaLocalDate(), the same real, already-used conversion functions
 * this project's reflect/ and serialization/ packages already depend on
 * (confirmed directly from ValueConverters.kt/SparkRowEncoder.kt, not
 * assumed). Same Arrow vector types either way (TimeStampMicroTZVector,
 * DateDayVector) -- kotlinx.datetime.Instant and java.time.Instant are
 * just two different Kotlin-facing representations of the identical
 * underlying epoch value.
 *
 * Explicit null check + hard cast, not `(value as? X)?.toY()` -- that
 * shape would silently produce null (and silently write a null value,
 * even into a non-nullable field) on a genuine type mismatch instead of
 * throwing loudly, exactly the elvis-operator gotcha this whole type
 * family was already being careful about.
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
 * Writes a Kotlin Map<K, V> into a MapVector -- confirmed directly from
 * Spark's own ArrowSerializer.scala (MapEncoder case) and Arrow's real
 * Java class hierarchy: MapVector extends ListVector directly, so
 * startNewValue/endValue/getDataVector are inherited, not reimplemented --
 * the exact same CSR-style (offsets + flat child data) mechanism
 * ListFieldWriter already uses, just with the child ALWAYS being a
 * Struct{key, value} entry rather than an arbitrary element type. The
 * entry struct itself is written via the already-existing
 * StructFieldWriter, not a new implementation.
 *
 * MapVector.KEY_NAME/VALUE_NAME are Arrow's own real constants (used here
 * directly, not hardcoded "key"/"value" strings), and Arrow's own
 * documented constraint -- confirmed directly from the real MapVector
 * javadoc, not assumed -- is that the entry struct itself and its "key"
 * field are both non-nullable; only "value" can be null. entryWriter
 * (a StructFieldWriter) is built with that non-nullability baked into its
 * corresponding Field/FieldType by the schema builder, not enforced here.
 */
internal class MapFieldWriter(
    private val entryWriter: ArrowFieldWriter,
) : ArrowFieldWriter {
    override fun write(
        vector: FieldVector,
        rowIndex: Int,
        value: Any?,
    ) {
        val v = vector as org.apache.arrow.vector.complex.MapVector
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
 * Writes a sealed class hierarchy's instance into a flattened-union
 * StructVector: a non-nullable "_type" discriminator column (the actual
 * leaf's simple name) plus one column per distinct property name across
 * ALL leaves -- only the row's actual leaf's own fields get written;
 * every other leaf's columns get an explicit null for that row. Mirrors
 * reflect/'s own SchemaInference.kt design exactly.
 *
 * perLeafProperties is resolved ONCE per field (mapping each leaf class to
 * which of the flattened field slots it actually has, by index), not
 * once per row -- same "resolve once" discipline as everywhere else in
 * this file.
 *
 * `?: error(...)` below is a safe, intentional use of elvis, not the
 * dangerous shape flagged earlier in this project's serialization/
 * package: if value::class genuinely isn't one of the known leaves (a
 * real bug elsewhere, since the schema was built from exactly this leaf
 * set), this surfaces loudly and immediately -- it doesn't silently fall
 * through to some other behavior.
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
        val v = vector as org.apache.arrow.vector.complex.StructVector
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
