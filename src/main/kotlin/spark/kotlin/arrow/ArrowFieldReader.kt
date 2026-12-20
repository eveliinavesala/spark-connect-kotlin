package spark.kotlin.arrow

import kotlinx.datetime.toKotlinInstant
import kotlinx.datetime.toKotlinLocalDate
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
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate
import kotlin.reflect.KClass
import kotlin.reflect.KType
import kotlin.reflect.full.createType
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.memberProperties
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.javaConstructor
import kotlin.reflect.jvm.jvmErasure

/**
 * One reader per field, bound to a specific (vector, target Kotlin type)
 * pair at construction time -- matching Spark's own ArrowDeserializer.scala
 * exactly: `(encoder, data) match { ... }` builds one dedicated
 * LeafFieldDeserializer subclass per case, resolved once per field, with a
 * monomorphic value(i) call site. Confirmed via three separate isolation
 * tests (ParseVsConstructTest, ReadVsConvertTest, ConvertVsCallByTest) that
 * a generic per-call dispatch through convertSparkValueToKotlin -- built
 * for the Row-based reflect/ decode path, not this one -- was the real,
 * dominant cost, not Arrow parsing or construction itself.
 *
 * Char/Enum/value-class-wrapping-a-supported-primitive need NO new Arrow
 * vector type at all -- they already flow through String/Int/etc. vectors
 * (matching ValueConverters.kt's own encode-side conversions), only the
 * reader needs to know how to convert back. Short/Byte/Float/BigDecimal
 * now have their own dedicated vector types too (SmallIntVector,
 * TinyIntVector, Float4Vector, DecimalVector) -- BigDecimal's reader
 * normalizes to whatever scale the vector was built with
 * (DECIMAL_SCALE = 18, matching Spark's DecimalType.SYSTEM_DEFAULT), so
 * round-trip correctness for BigDecimal has to be checked by numeric
 * value (compareTo() == 0), not equals() -- the same real, deliberate
 * consequence DecimalFieldWriter's own doc comment explains.
 **/
internal fun interface ArrowFieldValueReader {
    fun read(rowIndex: Int): Any?
}

private class StringFieldValueReader(
    private val vector: VarCharVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else String(vector.get(rowIndex), StandardCharsets.UTF_8)
}

private class IntFieldValueReader(
    private val vector: IntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

private class LongFieldValueReader(
    private val vector: BigIntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

private class BooleanFieldValueReader(
    private val vector: BitVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex) == 1
}

private class DoubleFieldValueReader(
    private val vector: Float8Vector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** SmallIntVector.get(index): Short -- read direction of ShortFieldWriter, same confirmation basis (structural analogy to already-proven IntVector/BigIntVector/TinyIntVector). */
private class ShortFieldValueReader(
    private val vector: SmallIntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** TinyIntVector.get(index): Byte -- already confirmed directly in the ml/ package's ArrowBatchDecoder (Vector/Matrix UDT's "type" discriminator field). */
private class ByteFieldValueReader(
    private val vector: TinyIntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** Float4Vector.get(index): Float -- already confirmed directly in the ml/ package's ArrowBatchDecoder (ALS's FloatType prediction column). */
private class FloatFieldValueReader(
    private val vector: Float4Vector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** DecimalVector.getObject(index): BigDecimal -- returns a value scaled to whatever DECIMAL_SCALE the vector was built with (18), regardless of the original Kotlin value's own scale. See DecimalFieldWriter's doc comment for why this is a real, deliberate consequence, not a bug. */
private class DecimalFieldValueReader(
    private val vector: DecimalVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.getObject(rowIndex)
}

/**
 * DateDayVector.get(index): Int (days since epoch) -> LocalDate.ofEpochDay.
 * Plain, non-nullable Int->Long widening, no elvis operator or fallback
 * cast anywhere in this conversion.
 */
private class LocalDateFieldValueReader(
    private val vector: DateDayVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? =
        if (!assumeNonNull && vector.isNull(rowIndex)) null else LocalDate.ofEpochDay(vector.get(rowIndex).toLong())
}

/**
 * TimeStampMicroTZVector.get(index): Long (microseconds since epoch) ->
 * Instant.ofEpochSecond(seconds, nanoAdjustment). Instant.ofEpochSecond's
 * two-arg overload is documented to correctly normalize a negative or
 * out-of-range nanoAdjustment on its own, so integer division/remainder
 * truncating toward zero for a negative `micros` (a pre-1970 timestamp)
 * still produces the correct Instant -- not something assumed, the JDK
 * itself guarantees this normalization.
 *
 * No elvis operator, no safe-cast-with-fallback anywhere in this
 * conversion -- deliberately, given this is exactly the type family
 * (Instant/Timestamp) where a silent `as? X ?: fallback` in this
 * project's serialization/ package previously masked a real bug.
 */
private class InstantFieldValueReader(
    private val vector: TimeStampMicroTZVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (!assumeNonNull && vector.isNull(rowIndex)) return null
        val micros = vector.get(rowIndex)
        return Instant.ofEpochSecond(micros / 1_000_000L, (micros % 1_000_000L) * 1_000L)
    }
}

/** VarBinaryVector.get(index): ByteArray -- the simplest reader in this file, no decoding step at all. */
private class ByteArrayFieldValueReader(
    private val vector: org.apache.arrow.vector.VarBinaryVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/**
 * kotlinx.datetime.Instant/LocalDate delegate to the already-proven
 * InstantFieldValueReader/LocalDateFieldValueReader, converting the
 * result back via toKotlinInstant()/toKotlinLocalDate() -- the same real,
 * already-used conversion functions this project's reflect/ and
 * serialization/ packages already depend on. No elvis operator or
 * safe-cast-with-fallback here either: the inner reader already returns
 * null correctly for a null value, so a plain ?.let{} on its result
 * (never a cast) is enough, nothing to mask.
 */
private class KotlinxInstantFieldValueReader(
    private val inner: InstantFieldValueReader,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = (inner.read(rowIndex) as Instant?)?.toKotlinInstant()
}

private class KotlinxLocalDateFieldValueReader(
    private val inner: LocalDateFieldValueReader,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = (inner.read(rowIndex) as LocalDate?)?.toKotlinLocalDate()
}

/**
 * Reads one Map entry's key and value directly, returning a Pair<Any?,
 * Any?> -- deliberately simpler than the general StructFieldValueReader,
 * which constructs a target object via a real constructor. A Map entry
 * isn't a Kotlin object with its own constructor, just a raw (key, value)
 * pair MapFieldValueReader collects into a real Map afterward.
 */
private class MapEntryFieldValueReader(
    private val keyReader: ArrowFieldValueReader,
    private val valueReader: ArrowFieldValueReader,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = keyReader.read(rowIndex) to valueReader.read(rowIndex)
}

/**
 * Reads a MapVector into a Kotlin Map<K, V> -- the read-direction mirror
 * of MapFieldWriter, walking the same CSR-style (offsets + flat child
 * data) layout ListVector uses (MapVector extends ListVector directly),
 * via the same getElementStartIndex/getElementEndIndex
 * ListFieldValueReader already uses. Each position in that range is one
 * entry, read via the recursively-resolved [entryReader].
 */
private class MapFieldValueReader(
    private val vector: org.apache.arrow.vector.complex.MapVector,
    private val entryReader: MapEntryFieldValueReader,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        return (start until end).associate {
            @Suppress("UNCHECKED_CAST")
            entryReader.read(it) as Pair<Any?, Any?>
        }
    }
}

/**
 * Reads a sealed class hierarchy's flattened-union StructVector: reads
 * "_type" first to determine which leaf this row actually is, then
 * constructs THAT leaf using only its own parameters, each mapped to the
 * corresponding shared flattened-field reader (leaves share the same
 * underlying column readers, just used in different orders/subsets).
 *
 * `?: error(...)` here is the same safe, intentional elvis use as the
 * writer's: an unknown "_type" value would mean the actual data doesn't
 * match the schema this reader was resolved against, a real, loud failure
 * condition, not something to paper over.
 */
private class SealedClassFieldValueReader(
    private val vector: org.apache.arrow.vector.complex.StructVector,
    private val typeReader: ArrowFieldValueReader,
    private val leafFactories: Map<String, (Int) -> Any?>,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        val typeName = typeReader.read(rowIndex) as String
        val factory =
            leafFactories[typeName]
                ?: error("SealedClassFieldValueReader: unknown leaf type '$typeName', known leaves: ${leafFactories.keys}")
        return factory(rowIndex)
    }
}

/** String vector, Char target -- matching ValueConverters' Char->String encode, reversed at the leaf. Values must be exactly one character: an empty string has no first char, and a multi-character string would be silently truncated otherwise. */
private class CharFieldValueReader(
    private val vector: VarCharVector,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        val value = String(vector.get(rowIndex), StandardCharsets.UTF_8)
        if (value.length != 1) {
            error(
                "Char target: column '${vector.name}' has a ${value.length}-character value at row $rowIndex " +
                    "(\"$value\") — expecting exactly one character.",
            )
        }
        return value[0]
    }
}

/**
 * String vector, Enum target -- matching Spark's own JavaEnumEncoder
 * reader exactly (reader.getString(i), then a name-based lookup), and
 * ValueConverters' Enum->name() encode-side conversion, reversed.
 *
 * Real bug caught before this shipped: the first version of this class
 * did `enumConstants.first { it.name == name }` -- an O(n) linear scan
 * repeated on EVERY row, the exact per-row-reflection problem this whole
 * reader architecture exists to eliminate, just moved into the enum case
 * specifically. Fixed by building the name->constant lookup map ONCE, in
 * the constructor (so it's resolved once per field, not once per row),
 * giving genuine O(1) lookup per row afterward.
 */
private class EnumFieldValueReader(
    private val vector: VarCharVector,
    private val enumClass: KClass<*>,
) : ArrowFieldValueReader {
    private val constantsByName: Map<String, Enum<*>> =
        (enumClass.java as Class<out Enum<*>>).enumConstants.associateBy { it.name }

    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        val name = String(vector.get(rowIndex), StandardCharsets.UTF_8)
        return constantsByName[name]
            ?: error(
                "no constant named '$name' in enum ${enumClass.simpleName} " +
                    "(column '${vector.name}', row $rowIndex); allowed values: ${constantsByName.keys}",
            )
    }
}

/**
 * Wraps another reader's result in a value class's constructor -- matching
 * ValueConverters' convertValueClassToSpark (unwrap on encode) reversed.
 * The inner reader is resolved once too (recursively, via resolveFieldReader
 * on the backing property's type), so a value class wrapping e.g. Int is
 * still a fully monomorphic two-level call, not a fresh dispatch per row.
 */
private class ValueClassFieldValueReader(
    private val inner: ArrowFieldValueReader,
    private val valueClass: KClass<*>,
) : ArrowFieldValueReader {
    private val constructor = valueClass.primaryConstructor!!.also { it.isAccessible = true }

    override fun read(rowIndex: Int): Any? {
        val innerValue = inner.read(rowIndex) ?: return null
        return constructor.call(innerValue)
    }
}

/**
 * Reads a List/Set/Array field out of a ListVector -- the read-direction
 * mirror of ListFieldWriter, walking the CSR-style (offsets + flat child
 * data) layout Arrow uses: getElementStartIndex/getElementEndIndex give
 * the [start, end) range in the shared child vector for this row, and
 * each position in that range is read via the recursively-resolved
 * [elementReader] -- resolved once per field (against the single shared
 * child vector), not once per row or per element.
 *
 * [toTargetCollection] converts the built List<Any?> into whatever the
 * actual target type needs (List itself, a Set, or an Array) -- resolved
 * once alongside the reader, not re-checked per row.
 */
private class ListFieldValueReader(
    private val vector: org.apache.arrow.vector.complex.ListVector,
    private val elementReader: ArrowFieldValueReader,
    private val toTargetCollection: (List<Any?>) -> Any?,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        val values = (start until end).map { elementReader.read(it) }
        return toTargetCollection(values)
    }
}

/*
 * Real gap caught by an actual question, not anticipated up front: none of
 * the struct-child lookups here checked whether a child was actually
 * present in the real data before handing (possibly null) vector.getChild()
 * results straight into resolveFieldReader -- a genuinely missing field
 * would surface as a confusing NullPointerException/ClassCastException
 * deep inside resolveFieldReader, not a clear message naming what's
 * missing and why.
 *
 * childReaders now allows null entries, meaning "this child is genuinely
 * absent from the data, but the corresponding Kotlin parameter has a
 * declared default value" -- confirmed possible (and desirable) for
 * regular nested data classes, matching the same SCD-2/3 tolerance the
 * top-level decode loop already has. Deliberately NOT offered for Pair/
 * Triple: their _1/_2/_3 components have no default-value concept at all
 * (Pair/Triple's constructors always require every argument), so a
 * missing component there fails with a clear, honest explanation instead
 * of pretending graceful tolerance is possible where it structurally
 * isn't -- checked and enforced at the resolution call site below, not
 * here.
 *
 * Same fast/slow-path split as the top-level decode loop: positional
 * call() when every child is present (the common case), callBy(Map) only
 * when at least one child is genuinely missing-with-a-default.
 */

/**
 * Reads a Pair/Triple/nested data class out of a StructVector -- each
 * child's value is read via its own recursively-resolved reader, then the
 * whole set of values is passed to the target type's real constructor
 * (Pair(a,b), Triple(a,b,c), or a data class's primary constructor), all
 * resolved once per field, not once per row.
 **/

private class StructFieldValueReader(
    private val vector: org.apache.arrow.vector.complex.StructVector,
    private val parameters: List<kotlin.reflect.KParameter>,
    private val childReaders: List<ArrowFieldValueReader?>,
    private val constructor: kotlin.reflect.KFunction<*>,
    /**
     * The same constructor downgraded to a plain java.lang.reflect.Constructor,
     * resolved ONCE here so the positional fast path can use
     * javaConstructor.newInstance(*args) instead of KFunction.call(*args) --
     * JMH (2026-12-20) measured Constructor.newInstance ~1.2-1.5x faster than
     * kotlin-reflect's KFunction.call for plain positional construction
     * (kotlin-reflect adds argument-mapping/convenience overhead the positional
     * path doesn't need). callBy's slow path (missing-with-default children)
     * still goes through kotlin-reflect, which is the only thing that can
     * substitute Kotlin defaults.
     * Null when the JVM signature differs from the Kotlin one (value-class
     * parameters append a synthetic DefaultConstructorMarker, and vararg
     * parameters have JVM-array ABI) — see fastJavaConstructor; then the fast
     * path falls back to KFunction.call. Two-strategy design, guarantees, and
     * InvocationTargetException unwrapping are documented on
     * constructorInvokerOf itself (ArrowDecoder.kt) -- that is the single
     * source of truth for this split; this site and the sealed-leaf factories
     * below just consume it.
     */
    private val javaConstructor: java.lang.reflect.Constructor<*>?,
) : ArrowFieldValueReader {
    private val hasMissingOptionals = childReaders.any { it == null }
    private val invoke = constructorInvokerOf(constructor, javaConstructor)

    /**
     * Positional argument array for the fast path, allocated ONCE at resolution
     * and reused for every row of the batch -- the same reusable-positional-array
     * pattern top-level decode (ArrowDecoder's ConstructorDecodeIterator) uses.
     * A per-row `map{}.toTypedArray()` allocates both an intermediate list AND a
     * fresh array for every single row; nested structs previously paid that tax
     * on top of the already-recursive child reads, making it the dominant
     * allocation cost for the exact deep-nesting case this reader resolves.
     * Safe to share across rows: a batch's rows are decoded single-threaded and
     * sequentially, and newInstance/KFunction.call spread the array into their
     * own call frame (newInstance copies the arguments before invoking), so the
     * next row's overwrite can never observe the previous call.
     * The invocation itself is javaConstructor.newInstance, not
     * constructor.call -- JMH (2026-12-20) showed plain
     * java.lang.reflect.Constructor.newInstance ~1.2-1.5x faster than
     * kotlin-reflect for positional construction; callBy's slow path keeps
     * kotlin-reflect, since only it can substitute Kotlin defaults.
     */
    private val positionalArgs = arrayOfNulls<Any?>(childReaders.size)

    override fun read(rowIndex: Int): Any? {
        if (vector.isNull(rowIndex)) return null
        return if (!hasMissingOptionals) {
            for (i in childReaders.indices) {
                positionalArgs[i] = childReaders[i]!!.read(rowIndex)
            }
            invoke(positionalArgs)
        } else {
            val args =
                parameters.indices
                    .mapNotNull { i ->
                        childReaders[i]?.let { parameters[i] to it.read(rowIndex) }
                    }.toMap()
            constructor.callBy(args)
        }
    }
}

/**
 * The (Arrow field name, child KType) pairs for a struct-like target type
 * -- the decode-side mirror of ArrowSchemaBuilder's structChildren.
 * Pair<A,B>/Triple<A,B,C>'s child types come from the type's OWN generic
 * arguments (targetType.arguments); a plain data class's child types come
 * from its primary constructor's parameters directly. Field naming
 * ("_1"/"_2"/"_3" vs real property names) must match the encode side
 * exactly, or a value encoded as one would fail to resolve by name when
 * decoded as the other.
 **/
private fun structChildTypes(
    targetClass: KClass<*>,
    targetType: KType,
): List<Pair<String, KType>> =
    when (targetClass) {
        Pair::class -> listOf("_1" to targetType.arguments[0].type!!, "_2" to targetType.arguments[1].type!!)
        Triple::class ->
            listOf(
                "_1" to targetType.arguments[0].type!!,
                "_2" to targetType.arguments[1].type!!,
                "_3" to targetType.arguments[2].type!!,
            )
        else -> {
            val constructor =
                targetClass.primaryConstructor ?: error("resolveFieldReader requires a primary constructor on ${targetClass.simpleName}")
            constructor.parameters.map { it.name!! to it.type }
        }
    }
// Same recursion guard as ArrowSchemaBuilder.resolveArrowFieldMapping, same
// reasoning: a genuinely recursive type (Tree containing other Tree
// values) has no finite Arrow schema, so decode-side resolution needs the
// same protection encode-side resolution does -- both are equally
// recursive (through List/Struct/Map/value-class/sealed-class branches).

/**
 * Resolves the correct reader for ([vector], [targetType]) ONCE -- all type
 * checks happen here, a fixed number of times per batch (once per field),
 * never per row. Scoped, for now, to the types that need no new Arrow
 * vector support: the five original primitives, Char, Enum, value
 * classes, List/Set/Array, and now Pair/Triple/nested data classes -- all
 * recursively, so any combination of these nests just as naturally as a
 * single level would.
 **/

private val arrowReaderInProgress = ThreadLocal.withInitial<MutableSet<KType>> { mutableSetOf() }

internal fun resolveFieldReader(
    vector: FieldVector,
    targetType: KType,
): ArrowFieldValueReader {
    val normalizedType = targetType.jvmErasure.let { it.createType(targetType.arguments, nullable = false) }
    val inProgress = arrowReaderInProgress.get()
    if (normalizedType in inProgress) {
        error(
            "resolveFieldReader: recursive type detected " +
                "('${targetType.jvmErasure.simpleName}' contains a direct or indirect reference to itself). " +
                "Recursive schemas are not supported -- flatten the type or use a UDT.",
        )
    }
    inProgress.add(normalizedType)
    try {
        return resolveFieldReaderInternal(vector, targetType)
    } finally {
        inProgress.remove(normalizedType)
    }
}

private fun resolveFieldReaderInternal(
    vector: FieldVector,
    targetType: KType,
): ArrowFieldValueReader {
    val targetClass = targetType.jvmErasure

    // ByteArray excluded here for the same real reason as the encode side
    // (ArrowSchemaBuilder.resolveArrowFieldMapping): targetClass.java.isArray
    // is true for it too, but it has no generic element type argument at
    // all, unlike Array<T> -- needs its own dedicated branch, not this one.
    if (targetClass != ByteArray::class && (targetClass.java.isArray || targetClass.isSubclassOf(Collection::class))) {
        require(vector is org.apache.arrow.vector.complex.ListVector) {
            "List/Set/Array target ${targetClass.simpleName} expected an Arrow ListVector, got ${vector::class.simpleName}"
        }
        val elementType =
            targetType.arguments.firstOrNull()?.type
                ?: error("could not resolve the element type for List/Set/Array target ${targetClass.simpleName}")
        val elementReader = resolveFieldReader(vector.dataVector, elementType)
        val toTargetCollection: (List<Any?>) -> Any? =
            when {
                targetClass.isSubclassOf(Set::class) -> { values -> values.toSet() }
                targetClass.java.isArray -> { values -> values.toTypedArray() }
                else -> { values -> values } // List, or a supertype like Collection/Iterable
            }
        return ListFieldValueReader(vector, elementReader, toTargetCollection)
    }

    if (targetClass.isSubclassOf(Map::class)) {
        require(vector is org.apache.arrow.vector.complex.MapVector) {
            "Map target ${targetClass.simpleName} expected an Arrow MapVector, got ${vector::class.simpleName}"
        }
        val keyType = targetType.arguments[0].type ?: error("could not resolve the key type for Map target ${targetClass.simpleName}")
        val valueType = targetType.arguments[1].type ?: error("could not resolve the value type for Map target ${targetClass.simpleName}")
        val entryStruct = vector.dataVector as org.apache.arrow.vector.complex.StructVector
        val keyReader = resolveFieldReader(entryStruct.getChild(org.apache.arrow.vector.complex.MapVector.KEY_NAME), keyType)
        val valueReader = resolveFieldReader(entryStruct.getChild(org.apache.arrow.vector.complex.MapVector.VALUE_NAME), valueType)
        return MapFieldValueReader(vector, MapEntryFieldValueReader(keyReader, valueReader))
    }

    if (targetClass.isSealed) {
        require(vector is org.apache.arrow.vector.complex.StructVector) {
            "Sealed class target ${targetClass.simpleName} expected an Arrow StructVector, got ${vector::class.simpleName}"
        }
        val leaves = targetClass.allArrowLeafSubclasses()
        val leafProperties = sealedLeafProperties(targetClass, leaves)
        val fieldNames = leafProperties.map { it.name }
        val presentChildren = vector.field.children.map { it.name }.toSet()
        // A null entry = the child column is genuinely absent from the data.
        // Tolerated per-leaf below only where the leaf's constructor declares
        // a default (callBy substitutes it) — the same missing-column
        // tolerance top-level sealed decode (SealedDecodeIterator) and plain
        // nested structs (StructFieldValueReader) already have; nested sealed
        // structs previously had NO such fallback and would NPE in
        // resolveFieldReader on the missing child instead (finding N11).
        val fieldReaders: List<ArrowFieldValueReader?> =
            leafProperties.map { property ->
                if (property.name in presentChildren) {
                    resolveFieldReader(vector.getChild(property.name), property.returnType)
                } else {
                    null
                }
            }
        val typeReader = StringFieldValueReader(vector.getChild("_type") as VarCharVector, vector.nullCount == 0)

        // objectInstance checked FIRST, matching RowDeserializer.create()'s
        // own established pattern exactly: a `data object` leaf has no
        // usable primaryConstructor the way a regular class does.
        val leafFactories: Map<String, (Int) -> Any?> =
            leaves.associate { leaf ->
                val objectInstance = leaf.objectInstance
                if (objectInstance != null) {
                    leaf.sealedLabel() to { _: Int -> objectInstance }
                } else {
                    val constructor = leaf.primaryConstructor!!.also { it.isAccessible = true }
                    rejectVarargConstructor(constructor, "nested sealed leaf ${leaf.sealedLabel()}")
                    // Java constructor resolved once per leaf (not per row), for
                    // the positional fast path: plain
                    // java.lang.reflect.Constructor.newInstance is measured (JMH,
                    // 2026-12-20) ~1.2-1.5x faster than kotlin-reflect's
                    // KFunction.call for plain positional construction.
                    val javaConstructor = constructor.fastJavaConstructor()
                    // Two-strategy invocation design: see constructorInvokerOf
                    // (ArrowDecoder.kt) — single source of truth.
                    val invoke = constructorInvokerOf(constructor, javaConstructor)
                    val parameters = constructor.parameters
                    val paramReaders: List<ArrowFieldValueReader?> =
                        parameters.map { param ->
                            val reader = fieldReaders[fieldNames.indexOf(param.name)]
                            if (reader == null && !param.isOptional) {
                                error(
                                    "sealed leaf ${leaf.sealedLabel()}: required struct child '${param.name}' is missing " +
                                        "from the actual data and declares no default value. Children present: $presentChildren",
                                )
                            }
                            reader
                        }
                    if (paramReaders.any { it == null }) {
                        // Slow path: at least one child missing-with-default —
                        // callBy omits it so the Kotlin default applies.
                        leaf.sealedLabel() to { rowIndex: Int ->
                            val args = LinkedHashMap<kotlin.reflect.KParameter, Any?>(parameters.size)
                            for (i in parameters.indices) {
                                val reader = paramReaders[i]
                                if (reader != null) args[parameters[i]] = reader.read(rowIndex)
                            }
                            constructor.callBy(args)
                        }
                    } else {
                        // Reusable positional array per leaf, allocated ONCE when the
                        // factory map is built (once per batch/field, matching every
                        // other reader here) -- NOT per row. Without this, each row
                        // paid a `map{}.toTypedArray()` double allocation (fresh list
                        // + fresh array) just to spread into the constructor
                        // invocation, the same per-row-allocation problem
                        // StructFieldValueReader's
                        // fast path fixed. Safe to reuse across rows: values are read
                        // sequentially and single-threaded per batch, and
                        // javaConstructor.newInstance copies arguments into its own
                        // call frame, so later overwrites never affect an
                        // in-flight/finished call. The invocation itself is
                        // javaConstructor.newInstance, not constructor.call -- JMH
                        // (2026-12-20): ~1.2-1.5x faster for positional construction.
                        val callArgs = arrayOfNulls<Any?>(paramReaders.size)
                        leaf.sealedLabel() to { rowIndex: Int ->
                            for (i in paramReaders.indices) {
                                callArgs[i] = paramReaders[i]!!.read(rowIndex)
                            }
                            invoke(callArgs)
                        }
                    }
                }
            }
        return SealedClassFieldValueReader(vector, typeReader, leafFactories)
    }

    if (targetClass == Pair::class || targetClass == Triple::class || targetClass.isData) {
        require(vector is org.apache.arrow.vector.complex.StructVector) {
            "${targetClass.simpleName} target expected an Arrow StructVector, got ${vector::class.simpleName}"
        }
        val children = structChildTypes(targetClass, targetType)
        val constructor =
            targetClass.primaryConstructor?.also { it.isAccessible = true }
                ?.also { rejectVarargConstructor(it, targetClass.simpleName ?: "$targetClass") }
                ?: error("resolveFieldReader requires a primary constructor on ${targetClass.simpleName}")
        val parameters = constructor.parameters
        val availableChildNames =
            vector.field.children
                .map { it.name }
                .toSet()
        val isPositionalTuple = targetClass == Pair::class || targetClass == Triple::class

        val childReaders: List<ArrowFieldValueReader?> =
            children.mapIndexed { i, (childName, childType) ->
                if (childName in availableChildNames) {
                    resolveFieldReader(vector.getChild(childName), childType)
                } else if (!isPositionalTuple && parameters.getOrNull(i)?.isOptional == true) {
                    null
                } else {
                    val reason =
                        if (isPositionalTuple) {
                            "Pair/Triple components have no default-value concept at all -- every one of " +
                                "_1/_2${if (targetClass == Triple::class) "/_3" else ""} is always required by the constructor"
                        } else {
                            "no default value is declared for the corresponding Kotlin parameter"
                        }
                    error(
                        "Struct field '$childName' (a component of ${targetClass.simpleName}) is missing from " +
                            "the actual data, and $reason. Fields present: $availableChildNames",
                    )
                }
            }
        return StructFieldValueReader(
            vector,
            parameters,
            childReaders,
            constructor,
            // Downgraded to a plain Constructor once, for the positional fast
            // path (JMH 2026-12-20: javaConstructor.newInstance ~1.2-1.5x faster
            // than kotlin-reflect KFunction.call for positional construction --
            // kotlin-reflect adds argument handling overhead the positional path
            // doesn't need; callBy, which must substitute Kotlin defaults, keeps
            // using kotlin-reflect).
            // Null when the Kotlin/JVM signatures differ (value-class marker) —
            // the reader then falls back to KFunction.call.
            constructor.fastJavaConstructor(),
        )
    }

    if (targetClass.isValue) {
        val backingType =
            targetClass.primaryConstructor!!
                .parameters
                .first()
                .type
        val innerReader = resolveFieldReader(vector, backingType)
        return ValueClassFieldValueReader(innerReader, targetClass)
    }

    if (targetClass.isSubclassOf(Enum::class)) {
        require(vector is VarCharVector) {
            "Enum target ${targetClass.simpleName} expected a String-typed Arrow vector, got ${vector::class.simpleName}"
        }
        return EnumFieldValueReader(vector, targetClass)
    }

    if (targetClass == Char::class) {
        require(vector is VarCharVector) { "Char target expected a String-typed Arrow vector, got ${vector::class.simpleName}" }
        return CharFieldValueReader(vector)
    }

    if (targetClass == java.math.BigDecimal::class) {
        require(vector is DecimalVector) { "BigDecimal target expected an Arrow DecimalVector, got ${vector::class.simpleName}" }
        return DecimalFieldValueReader(vector, vector.nullCount == 0)
    }

    if (targetClass == LocalDate::class) {
        require(vector is DateDayVector) { "LocalDate target expected an Arrow DateDayVector, got ${vector::class.simpleName}" }
        return LocalDateFieldValueReader(vector, vector.nullCount == 0)
    }

    if (targetClass == Instant::class) {
        require(
            vector is TimeStampMicroTZVector,
        ) { "Instant target expected an Arrow TimeStampMicroTZVector, got ${vector::class.simpleName}" }
        return InstantFieldValueReader(vector, vector.nullCount == 0)
    }

    if (targetClass == ByteArray::class) {
        require(vector is org.apache.arrow.vector.VarBinaryVector) {
            "ByteArray target expected an Arrow VarBinaryVector, got ${vector::class.simpleName}"
        }
        return ByteArrayFieldValueReader(vector, vector.nullCount == 0)
    }

    if (targetClass == kotlinx.datetime.Instant::class) {
        require(vector is TimeStampMicroTZVector) {
            "kotlinx.datetime.Instant target expected an Arrow TimeStampMicroTZVector, got ${vector::class.simpleName}"
        }
        return KotlinxInstantFieldValueReader(InstantFieldValueReader(vector, vector.nullCount == 0))
    }

    if (targetClass == kotlinx.datetime.LocalDate::class) {
        require(
            vector is DateDayVector,
        ) { "kotlinx.datetime.LocalDate target expected an Arrow DateDayVector, got ${vector::class.simpleName}" }
        return KotlinxLocalDateFieldValueReader(LocalDateFieldValueReader(vector, vector.nullCount == 0))
    }

    // Unresolved generic target (e.g. Pair<T1,T2>'s type parameters reflect
    // as Any at the tuple component level): fall back to vector-driven
    // dispatch, matching the pre-validation behavior for those cases.
    if (targetClass == Any::class) {
        // Same batch-level null-free specialization as the leaf dispatch below:
        // a column with nullCount == 0 has no nulls in THIS batch, so the
        // per-cell vector.isNull(rowIndex) check can never fire -- skipping it
        // (via assumeNonNull) removes pure wasted work on every single row.
        return when (vector) {
            is VarCharVector -> StringFieldValueReader(vector, vector.nullCount == 0)
            is IntVector -> IntFieldValueReader(vector, vector.nullCount == 0)
            is BigIntVector -> LongFieldValueReader(vector, vector.nullCount == 0)
            is BitVector -> BooleanFieldValueReader(vector, vector.nullCount == 0)
            is Float8Vector -> DoubleFieldValueReader(vector, vector.nullCount == 0)
            is SmallIntVector -> ShortFieldValueReader(vector, vector.nullCount == 0)
            is TinyIntVector -> ByteFieldValueReader(vector, vector.nullCount == 0)
            is Float4Vector -> FloatFieldValueReader(vector, vector.nullCount == 0)
            else ->
                error(
                    "resolveFieldReader does not yet support ${vector::class.simpleName} for target " +
                        "${targetClass.simpleName} — deliberately scoped out of this iteration.",
                )
        }
    }

    /**
     * Leaf dispatch is TARGET-driven, not vector-driven: the vector type that
     * used to be picked blindly would produce a per-row argument-type failure
     * when the column's Arrow type didn't exactly match the Kotlin target
     * (e.g. a Spark INT column decoded into a Kotlin Long produced Integers).
     * Safe widening is allowed: AnyInt→Long/Int, Float4→Double, TinyInt→
     * Short/Int/Long. Anything else fails once per batch, naming the column,
     * the actual vector type, and the Kotlin target.
     */
    fun mismatch(expected: String): Nothing =
        error(
            "column '${vector.name}' (${vector::class.simpleName}) cannot be read into Kotlin target " +
                "${targetClass.simpleName}; supported: $expected.",
        )

    /**
     * Batch-level null-free specialization: Arrow's FieldVector.nullCount is
     * computed once over the whole batch, so when it is 0 the column has ZERO
     * nulls in this batch and the per-cell `vector.isNull(rowIndex)` check
     * inside each scalar reader is guaranteed no-op -- pure wasted work paid on
     * every one of the batch's rows. Readers are resolved once per batch
     * (not per row), so deciding here to pass assumeNonNull = (nullCount == 0)
     * costs nothing extra and lets each scalar reader skip the check entirely.
     * The specialization is per-BATCH by construction: a fresh reader (and a
     * fresh nullCount) is resolved for every batch, so a null-bearing batch
     * simply re-enables the check. Only the SCALAR named readers get this;
     * struct/list/sealed/value-class readers are excluded -- they must see the
     * outer vector's own nullness and per-element reads, not a batch-wide
     * guarantee about their outermost rows.
     */
    return when {
        targetClass == String::class ->
            if (vector is VarCharVector) StringFieldValueReader(vector, vector.nullCount == 0) else mismatch("String from VarCharVector")
        targetClass == Boolean::class ->
            if (vector is BitVector) BooleanFieldValueReader(vector, vector.nullCount == 0) else mismatch("Boolean from BitVector")
        targetClass == Int::class ->
            when (vector) {
                is IntVector -> IntFieldValueReader(vector, vector.nullCount == 0)
                is SmallIntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toInt() }
                is TinyIntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toInt() }
                else -> mismatch("Int from IntVector/SmallIntVector/TinyIntVector")
            }
        targetClass == Long::class ->
            when (vector) {
                is BigIntVector -> LongFieldValueReader(vector, vector.nullCount == 0)
                is IntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toLong() }
                is SmallIntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toLong() }
                is TinyIntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toLong() }
                else -> mismatch("Long from BigIntVector/IntVector/SmallIntVector/TinyIntVector")
            }
        targetClass == Double::class ->
            when (vector) {
                is Float8Vector -> DoubleFieldValueReader(vector, vector.nullCount == 0)
                is Float4Vector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toDouble() }
                else -> mismatch("Double from Float8Vector/Float4Vector")
            }
        targetClass == Float::class ->
            if (vector is Float4Vector) FloatFieldValueReader(vector, vector.nullCount == 0) else mismatch("Float from Float4Vector")
        targetClass == Short::class ->
            when (vector) {
                is SmallIntVector -> ShortFieldValueReader(vector, vector.nullCount == 0)
                is TinyIntVector -> ArrowFieldValueReader { row -> if (vector.isNull(row)) null else vector.get(row).toShort() }
                else -> mismatch("Short from SmallIntVector/TinyIntVector")
            }
        targetClass == Byte::class ->
            if (vector is TinyIntVector) ByteFieldValueReader(vector, vector.nullCount == 0) else mismatch("Byte from TinyIntVector")
        else ->
            error(
                "resolveFieldReader does not yet support target ${targetClass.simpleName} " +
                    "(vector ${vector::class.simpleName}) — deliberately scoped out of this iteration.",
            )
    }
}
