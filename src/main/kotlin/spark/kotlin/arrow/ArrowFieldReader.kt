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
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.complex.MapVector
import org.apache.arrow.vector.complex.StructVector
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.LocalDate
import java.util.concurrent.ConcurrentHashMap
import kotlin.reflect.KClass
import kotlin.reflect.KFunction
import kotlin.reflect.KParameter
import kotlin.reflect.KType
import kotlin.reflect.full.createType
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.memberProperties
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.javaConstructor
import kotlin.reflect.jvm.jvmErasure

/**
 * Reads Kotlin values directly from Arrow vectors without intermediate Spark Row conversion.
 * Resolving a reader once per field removes repeated type dispatch from row decoding;
 * the target Kotlin type determines how the vector representation is converted.
 */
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

/** Reads signed 16-bit values from [SmallIntVector] as Kotlin [Short]. */
private class ShortFieldValueReader(
    private val vector: SmallIntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** Reads signed 8-bit values from [TinyIntVector] as Kotlin [Byte]. */
private class ByteFieldValueReader(
    private val vector: TinyIntVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** Reads single-precision values from [Float4Vector] as Kotlin [Float]. */
private class FloatFieldValueReader(
    private val vector: Float4Vector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/** Reads [DecimalVector] values at the vector's scale, matching the scale applied during encoding. */
private class DecimalFieldValueReader(
    private val vector: DecimalVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.getObject(rowIndex)
}

/** Converts Arrow epoch-day values to [LocalDate], reversing the day-resolution encoding. */
private class LocalDateFieldValueReader(
    private val vector: DateDayVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? =
        if (!assumeNonNull && vector.isNull(rowIndex)) null else LocalDate.ofEpochDay(vector.get(rowIndex).toLong())
}

/**
 * Converts epoch microseconds to [Instant].
 * Splitting seconds and nanoseconds preserves values before 1970 through `Instant.ofEpochSecond` normalization.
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

/** Reads Arrow binary values as [ByteArray], requiring no character decoding. */
private class ByteArrayFieldValueReader(
    private val vector: org.apache.arrow.vector.VarBinaryVector,
    private val assumeNonNull: Boolean = false,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = if (!assumeNonNull && vector.isNull(rowIndex)) null else vector.get(rowIndex)
}

/**
 * Reads kotlinx.datetime values through java.time readers.
 * Sharing those readers keeps both APIs on the same epoch conversion and null handling.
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
 * Reads one Map entry as a key/value [Pair].
 * A pair avoids constructor resolution for an internal Arrow entry that has no Kotlin target class.
 */
private class MapEntryFieldValueReader(
    private val keyReader: ArrowFieldValueReader,
    private val valueReader: ArrowFieldValueReader,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? = keyReader.read(rowIndex) to valueReader.read(rowIndex)
}

/**
 * Reads a MapVector by walking the entry range assigned to each row.
 * [entryReader] converts shared child-vector positions into pairs, which are collected into a Kotlin Map.
 */
private class MapFieldValueReader(
    private val vector: MapVector,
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
 * Decodes a sealed struct by selecting the leaf factory associated with `_type`.
 * Shared field readers allow leaves to consume different subsets of the flattened schema.
 * Unknown discriminator values throw [IllegalStateException].
 */
private class SealedClassFieldValueReader(
    private val vector: StructVector,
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

/**
 * Reads a single-character string as [Char].
 * Length validation prevents empty values or silent truncation of longer strings.
 */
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
 * Reads an enum constant by [Enum.name].
 * The precomputed name map avoids scanning all constants for every row; unknown names are rejected.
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
 * Constructs a value class from its decoded backing value.
 * Delegating to [inner] keeps the backing type's vector dispatch out of the wrapper reader.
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
 * Reads a List/Set/Array by walking its row range in the shared child vector.
 * A preselected [toTargetCollection] function converts the decoded list without per-row type checks.
 */
private class ListFieldValueReader(
    private val vector: ListVector,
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

/**
 * Reconstructs a Pair, Triple, or data class from its struct children.
 * Positional invocation is used when all children are present; [kotlin.reflect.KFunction.callBy]
 * omits absent children with defaults so Kotlin can supply those values.
 */
private class StructFieldValueReader(
    private val vector: StructVector,
    private val parameters: List<kotlin.reflect.KParameter>,
    private val childReaders: List<ArrowFieldValueReader?>,
    private val constructor: kotlin.reflect.KFunction<*>,
    /** Enables direct positional construction when compatible; incompatible signatures use kotlin-reflect. */
    private val javaConstructor: java.lang.reflect.Constructor<*>?,
) : ArrowFieldValueReader {
    private val hasMissingOptionals = childReaders.any { it == null }
    private val invoke = constructorInvokerOf(constructor, javaConstructor)

    /** Reused during sequential batch decoding to avoid allocating an argument array per row. */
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
 * Returns child names and types used to resolve struct readers.
 * Matching encoder field names makes name-based decoding independent of physical column order;
 * tuple types come from [targetType] to retain their concrete generic arguments.
 */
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
// Reject recursive target types because Arrow schemas must be finite.

/**
 * Constructor metadata shared by nested struct/Pair/Triple decoding.
 *
 * Caches only cheap, vector-independent reflection work: the resolved [constructor],
 * its [parameters], the pre-positional [constructorInvoker], the compatible [javaConstructor]
 * (null falls back to kotlin-reflect), and the [structChildTypes] name/type list.
 *
 * NOT cached: vectors, per-batch `ArrowFieldValueReader` instances, child readers,
 * and any nullability information derived from a batch (`nullCount` of a vector),
 * since those differ per batch even for the same Kotlin type.
 */
private data class ResolvedNestedConstructor(
    val constructor: KFunction<*>,
    val constructorInvoker: (Array<Any?>) -> Any?,
    val parameters: List<KParameter>,
    val javaConstructor: java.lang.reflect.Constructor<*>?,
    val structChildTypes: List<Pair<String, KType>>,
)

/**
 * Per-leaf metadata for sealed-class decoding: the stable [label], optional [objectInstance],
 * and the reflection machinery (constructor, parameters, invoker) for data leaves.
 *
 * NOT cached: the per-batch `fieldReaders`/`paramReaders` built from vectors, the
 * `presentChildren` mapping (which struct children the current batch's schema contains),
 * and any nullability derived from the current batch.
 */
private data class ResolvedSealedLeafMetadata(
    val label: String,
    val objectInstance: Any?,
    val constructor: KFunction<*>?,
    val parameters: List<KParameter>,
    val javaConstructor: java.lang.reflect.Constructor<*>?,
    val constructorInvoker: (Array<Any?>) -> Any?,
)

/**
 * Kotlin type metadata caches for nested decoding.
 *
 * Thread-safe via [ConcurrentHashMap] (values are immutable data classes, populated
 * with `getOrPut`-style atomic `computeIfAbsent` semantics).
 *
 * Explicitly NOT cached here: vectors, vector-derived `ArrowFieldValueReader`s,
 * per-batch child readers, presence sets computed from a batch's schema
 * (`presentChildren`/`availableChildNames`), and batch nullability (`nullCount`).
 */
private val nestedConstructorCache = ConcurrentHashMap<KType, ResolvedNestedConstructor>()

/** Cache for [KClass.allArrowLeafSubclasses] results, keyed by the sealed class type. */
private val sealedLeavesCache = ConcurrentHashMap<KType, List<KClass<*>>>()

/** Cache for per-leaf sealed metadata, keyed by the leaf class. */
private val sealedLeafMetadataCache = ConcurrentHashMap<KClass<*>, ResolvedSealedLeafMetadata>()

/**
 * Resolves (or reuses) constructor metadata for a nested struct/Pair/Triple target.
 * Errors thrown during resolution (vararg rejection, missing primary constructor)
 * abort the computation so they are reported on every resolution attempt.
 */
private fun resolveNestedConstructor(
    targetClass: KClass<*>,
    targetType: KType,
    normalizedType: KType,
): ResolvedNestedConstructor = nestedConstructorCache.computeIfAbsent(normalizedType) {
    val constructor =
        targetClass.primaryConstructor?.also { it.isAccessible = true }
            ?.also { rejectVarargConstructor(it, targetClass.simpleName ?: "$targetClass") }
            ?: error("resolveFieldReader requires a primary constructor on ${targetClass.simpleName}")
    val javaConstructor = constructor.fastJavaConstructor()
    ResolvedNestedConstructor(
        constructor = constructor,
        constructorInvoker = constructorInvokerOf(constructor, javaConstructor),
        parameters = constructor.parameters,
        javaConstructor = javaConstructor,
        structChildTypes = structChildTypes(targetClass, targetType),
    )
}

/** Resolves (or reuses) the list of concrete leaf classes for a sealed target type. */
private fun resolveSealedLeaves(normalizedType: KType, targetClass: KClass<*>): List<KClass<*>> =
    sealedLeavesCache.computeIfAbsent(normalizedType) { targetClass.allArrowLeafSubclasses() }

/**
 * Resolves (or reuses) per-leaf metadata. Object leaves carry no constructor machinery.
 * The vararg rejection is re-checked on every use so existing error behavior is preserved
 * even when the metadata itself is already cached.
 */
private fun resolveSealedLeafMetadata(leaf: KClass<*>): ResolvedSealedLeafMetadata = sealedLeafMetadataCache.computeIfAbsent(leaf) {
    val objectInstance = leaf.objectInstance
    if (objectInstance != null) {
        ResolvedSealedLeafMetadata(leaf.sealedLabel(), objectInstance, null, emptyList(), null, { _ -> objectInstance })
    } else {
        val constructor = leaf.primaryConstructor!!.also { it.isAccessible = true }
        val javaConstructor = constructor.fastJavaConstructor()
        ResolvedSealedLeafMetadata(
            leaf.sealedLabel(),
            null,
            constructor,
            constructor.parameters,
            javaConstructor,
            constructorInvokerOf(constructor, javaConstructor),
        )
    }
}

/**
 * Resolves a reader for [vector] and [targetType] during batch setup.
 * Moving type checks out of row decoding reduces per-row work; recursive targets are rejected
 * because they cannot be represented by a finite Arrow schema.
 */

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

    // Primitive arrays (DoubleArray/FloatArray/IntArray/LongArray): no generic
    // element type argument — resolve against the child vector directly. Kept
    // ahead of the generic Array branch for the same reason ByteArray is.
    PrimitiveArrayKind.of(targetClass)?.let { kind ->
        require(vector is ListVector) {
            "${targetClass.simpleName} target expected an Arrow ListVector, got ${vector::class.simpleName}"
        }
        val child = vector.dataVector
        val childNonNull = child.nullCount == 0
        return when (kind) {
            PrimitiveArrayKind.DOUBLE -> {
                require(child is Float8Vector) { "${targetClass.simpleName} expected Float8Vector child, got ${child::class.simpleName}" }
                PrimitiveDoubleArrayValueReader(vector, child, assumeRowNonNull = vector.nullCount == 0, assumeElementsNonNull = childNonNull)
            }
            PrimitiveArrayKind.FLOAT -> {
                require(child is Float4Vector) { "${targetClass.simpleName} expected Float4Vector child, got ${child::class.simpleName}" }
                PrimitiveFloatArrayValueReader(vector, child, assumeRowNonNull = vector.nullCount == 0, assumeElementsNonNull = childNonNull)
            }
            PrimitiveArrayKind.INT -> {
                require(child is IntVector) { "${targetClass.simpleName} expected IntVector child, got ${child::class.simpleName}" }
                PrimitiveIntArrayValueReader(vector, child, assumeRowNonNull = vector.nullCount == 0, assumeElementsNonNull = childNonNull)
            }
            PrimitiveArrayKind.LONG -> {
                require(child is BigIntVector) { "${targetClass.simpleName} expected BigIntVector child, got ${child::class.simpleName}" }
                PrimitiveLongArrayValueReader(vector, child, assumeRowNonNull = vector.nullCount == 0, assumeElementsNonNull = childNonNull)
            }
        }
    }

    // ByteArray has no element type; it uses a dedicated branch below.
    if (targetClass != ByteArray::class && (targetClass.java.isArray || targetClass.isSubclassOf(Collection::class))) {
        require(vector is ListVector) {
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
        require(vector is MapVector) {
            "Map target ${targetClass.simpleName} expected an Arrow MapVector, got ${vector::class.simpleName}"
        }
        val keyType = targetType.arguments[0].type ?: error("could not resolve the key type for Map target ${targetClass.simpleName}")
        val valueType = targetType.arguments[1].type ?: error("could not resolve the value type for Map target ${targetClass.simpleName}")
        val entryStruct = vector.dataVector as StructVector
        val keyReader = resolveFieldReader(entryStruct.getChild(MapVector.KEY_NAME), keyType)
        val valueReader = resolveFieldReader(entryStruct.getChild(MapVector.VALUE_NAME), valueType)
        return MapFieldValueReader(vector, MapEntryFieldValueReader(keyReader, valueReader))
    }

    if (targetClass.isSealed) {
        require(vector is StructVector) {
            "Sealed class target ${targetClass.simpleName} expected an Arrow StructVector, got ${vector::class.simpleName}"
        }
        val normalizedType = targetType.jvmErasure.let { it.createType(targetType.arguments, nullable = false) }
        val leaves = resolveSealedLeaves(normalizedType, targetClass)
        val leafProperties = sealedLeafProperties(targetClass, leaves)
        val fieldNames = leafProperties.map { it.name }
        val presentChildren = vector.field.children.map { it.name }.toSet()
        // Null means absent; defaults are applied where the target constructor permits them.
        val fieldReaders: List<ArrowFieldValueReader?> =
            leafProperties.map { property ->
                if (property.name in presentChildren) {
                    resolveFieldReader(vector.getChild(property.name), property.returnType)
                } else {
                    null
                }
            }
        val typeReader = StringFieldValueReader(vector.getChild("_type") as VarCharVector, vector.nullCount == 0)

        // Metadata (label, object instance, constructor, invoker) comes from the cache;
        // paramReaders are rebuilt per batch because they depend on this batch's vectors.
        val leafFactories: Map<String, (Int) -> Any?> =
            leaves.associate { leaf ->
                val metadata = resolveSealedLeafMetadata(leaf)
                val objectInstance = metadata.objectInstance
                if (objectInstance != null) {
                    metadata.label to { _: Int -> objectInstance }
                } else {
                    val constructor = metadata.constructor!!
                    // Re-checked per resolution so cached metadata never hides this error.
                    rejectVarargConstructor(constructor, "nested sealed leaf ${metadata.label}")
                    val invoke = metadata.constructorInvoker
                    val parameters = metadata.parameters
                    val paramReaders: List<ArrowFieldValueReader?> =
                        parameters.map { param ->
                            val reader = fieldReaders[fieldNames.indexOf(param.name)]
                            if (reader == null && !param.isOptional) {
                                error(
                                    "sealed leaf ${metadata.label}: required struct child '${param.name}' is missing " +
                                        "from the actual data and declares no default value. Children present: $presentChildren",
                                )
                            }
                            reader
                        }
                    if (paramReaders.any { it == null }) {
                        // Omit absent defaults so callBy can keep Kotlin's default substitution.
                        metadata.label to { rowIndex: Int ->
                            val args = LinkedHashMap<kotlin.reflect.KParameter, Any?>(parameters.size)
                            for (i in parameters.indices) {
                                val reader = paramReaders[i]
                                if (reader != null) args[parameters[i]] = reader.read(rowIndex)
                            }
                            constructor.callBy(args)
                        }
                    } else {
                        // Reuse one positional argument array per leaf.
                        val callArgs = arrayOfNulls<Any?>(paramReaders.size)
                        metadata.label to { rowIndex: Int ->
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
        require(vector is StructVector) {
            "${targetClass.simpleName} target expected an Arrow StructVector, got ${vector::class.simpleName}"
        }
        // Metadata (constructor, parameters, child-name/type list) is cached per normalized type;
        // child readers and this batch's available-child set are rebuilt per batch.
        val normalizedType = targetType.jvmErasure.let { it.createType(targetType.arguments, nullable = false) }
        val resolved = resolveNestedConstructor(targetClass, targetType, normalizedType)
        val children = resolved.structChildTypes
        val constructor = resolved.constructor
        val parameters = resolved.parameters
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
            // null falls back to KFunction.call.
            resolved.javaConstructor,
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

    // Generic type parameters reflect as Any; dispatch on the vector instead.
    if (targetClass == Any::class) {
        // Skip null checks when the batch has none.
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

    /** Reports incompatible vector and target types during resolution instead of failing during row reads. */
    fun mismatch(expected: String): Nothing =
        error(
            "column '${vector.name}' (${vector::class.simpleName}) cannot be read into Kotlin target " +
                "${targetClass.simpleName}; supported: $expected.",
        )

    /**
     * Uses the batch-level null count to omit redundant per-cell checks for scalar readers.
     * Nested readers retain their checks because parent and element nullability vary independently.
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

// ---------------------------------------------------------------------------
// Primitive arrays (D1): unboxed element loops from the child vector. Row
// null -> null (when the row itself is nullable); a NULL ELEMENT in the
// child is an error naming the column/row (Kotlin primitive arrays cannot
// represent nulls). Null-checks elided per-vector when the vector reports no
// nulls (nullCount == 0), mirroring the scalar readers' batch-level specialization.
// ---------------------------------------------------------------------------

private class PrimitiveDoubleArrayValueReader(
    private val vector: ListVector,
    private val child: Float8Vector,
    private val assumeRowNonNull: Boolean,
    private val assumeElementsNonNull: Boolean,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (!assumeRowNonNull && vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        val out = DoubleArray(end - start)
        for (i in start until end) {
            if (!assumeElementsNonNull && child.isNull(i)) {
                error("column '${vector.name}': element $i is null and cannot be read into a DoubleArray")
            }
            out[i - start] = child.get(i)
        }
        return out
    }
}

private class PrimitiveFloatArrayValueReader(
    private val vector: ListVector,
    private val child: Float4Vector,
    private val assumeRowNonNull: Boolean,
    private val assumeElementsNonNull: Boolean,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (!assumeRowNonNull && vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        val out = FloatArray(end - start)
        for (i in start until end) {
            if (!assumeElementsNonNull && child.isNull(i)) {
                error("column '${vector.name}': element $i is null and cannot be read into a FloatArray")
            }
            out[i - start] = child.get(i)
        }
        return out
    }
}

private class PrimitiveIntArrayValueReader(
    private val vector: ListVector,
    private val child: IntVector,
    private val assumeRowNonNull: Boolean,
    private val assumeElementsNonNull: Boolean,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (!assumeRowNonNull && vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        val out = IntArray(end - start)
        for (i in start until end) {
            if (!assumeElementsNonNull && child.isNull(i)) {
                error("column '${vector.name}': element $i is null and cannot be read into an IntArray")
            }
            out[i - start] = child.get(i)
        }
        return out
    }
}

private class PrimitiveLongArrayValueReader(
    private val vector: ListVector,
    private val child: BigIntVector,
    private val assumeRowNonNull: Boolean,
    private val assumeElementsNonNull: Boolean,
) : ArrowFieldValueReader {
    override fun read(rowIndex: Int): Any? {
        if (!assumeRowNonNull && vector.isNull(rowIndex)) return null
        val start = vector.getElementStartIndex(rowIndex)
        val end = vector.getElementEndIndex(rowIndex)
        val out = LongArray(end - start)
        for (i in start until end) {
            if (!assumeElementsNonNull && child.isNull(i)) {
                error("column '${vector.name}': element $i is null and cannot be read into a LongArray")
            }
            out[i - start] = child.get(i)
        }
        return out
    }
}
