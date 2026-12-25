package spark.kotlin.arrow

import kotlinx.serialization.SerialName
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.spark.sql.types.DataTypes
import java.math.BigDecimal
import java.time.Instant
import java.time.LocalDate
import kotlin.reflect.KClass
import kotlin.reflect.KProperty1
import kotlin.reflect.KType
import kotlin.reflect.full.createType
import kotlin.reflect.full.findAnnotation
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.memberProperties
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.jvmErasure

/**
 * Associates an Arrow [Field] with the writer for the same Kotlin [KType].
 * Keeping both mappings together prevents schema construction and value encoding from diverging.
 */
internal data class ArrowFieldMapping(
    val arrowField: Field,
    val writer: ArrowFieldWriter,
)

/**
 * Returns field name, child type, and property metadata for struct-like types.
 * Positional tuple names match Spark's `_1`/`_2`/`_3` convention, while tuple child types come
 * from the outer [kType] to preserve generic arguments that tuple properties alone do not retain.
 */
private fun structChildren(
    kClass: KClass<*>,
    kType: KType,
): List<Triple<String, KType, KProperty1<out Any, *>>> {
    val properties = kClass.memberProperties.onEach { it.isAccessible = true }
    return when (kClass) {
        Pair::class ->
            listOf(
                Triple("_1", kType.arguments[0].type!!, properties.first { it.name == "first" }),
                Triple("_2", kType.arguments[1].type!!, properties.first { it.name == "second" }),
            )
        Triple::class ->
            listOf(
                Triple("_1", kType.arguments[0].type!!, properties.first { it.name == "first" }),
                Triple("_2", kType.arguments[1].type!!, properties.first { it.name == "second" }),
                Triple("_3", kType.arguments[2].type!!, properties.first { it.name == "third" }),
            )
        else -> {
            val constructor =
                kClass.primaryConstructor ?: error("resolveArrowFieldMapping requires a primary constructor on ${kClass.simpleName}")
            constructor.parameters.map { param ->
                val name = param.name!!
                Triple(name, param.type, properties.first { it.name == name })
            }
        }
    }
}

// Reject recursive types; a finite schema cannot represent them.
private val arrowSchemaInProgress = ThreadLocal.withInitial<MutableSet<KType>> { mutableSetOf() }

internal fun resolveArrowFieldMapping(
    name: String,
    kType: KType,
): ArrowFieldMapping {
    val normalizedType = kType.jvmErasure.createType(kType.arguments, nullable = false)
    val inProgress = arrowSchemaInProgress.get()
    if (normalizedType in inProgress) {
        error(
            "resolveArrowFieldMapping: recursive type detected for field '$name' " +
                "('${kType.jvmErasure.simpleName}' contains a direct or indirect reference to itself). " +
                "Recursive schemas are not supported -- flatten the type or use a UDT.",
        )
    }
    inProgress.add(normalizedType)
    try {
        return resolveArrowFieldMappingInternal(name, kType)
    } finally {
        inProgress.remove(normalizedType)
    }
}

private fun resolveArrowFieldMappingInternal(
    name: String,
    kType: KType,
): ArrowFieldMapping {
    val kClass = kType.jvmErasure

    // Primitive arrays (DoubleArray/FloatArray/IntArray/LongArray): Kotlin
    // primitive arrays have NO generic element type argument, so they miss the
    // generic branch below entirely. They map to a ListVector with a
    // non-nullable PRIMITIVE-typed child — Spark sees a plain ArrayType, i.e.
    // exactly what List<Double> would produce, but without per-element boxing.
    PrimitiveArrayKind.of(kClass)?.let { kind ->
        val childType =
            when (kind) {
                PrimitiveArrayKind.DOUBLE -> ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE)
                PrimitiveArrayKind.FLOAT -> ArrowType.FloatingPoint(org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE)
                PrimitiveArrayKind.INT -> ArrowType.Int(32, true)
                PrimitiveArrayKind.LONG -> ArrowType.Int(64, true)
            }
        val listFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.List()) else FieldType.notNullable(ArrowType.List())
        val childField = Field("element", FieldType.notNullable(childType), null)
        val field = Field(name, listFieldType, listOf(childField))
        return ArrowFieldMapping(field, PrimitiveArrayFieldWriter(kind))
    }

    // Exclude ByteArray: unlike Array<T>, it has no generic element type.
    if (kClass != ByteArray::class && (kClass.java.isArray || kClass.isSubclassOf(Collection::class))) {
        val elementType =
            kType.arguments.firstOrNull()?.type
                ?: error("could not resolve the element type for List/Set/Array field '$name'")
        // Recursively resolve nested list elements.
        val elementMapping = resolveArrowFieldMapping("element", elementType)
        // Schema nullability follows the Kotlin type.
        val listFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.List()) else FieldType.notNullable(ArrowType.List())
        val listField = Field(name, listFieldType, listOf(elementMapping.arrowField))
        return ArrowFieldMapping(listField, ListFieldWriter(elementMapping.writer))
    }

    // Map fields use Arrow's entries-struct convention.
    // Entries and keys are non-nullable; values follow the resolved Kotlin nullability.
    if (kClass.isSubclassOf(Map::class)) {
        val keyType = kType.arguments[0].type ?: error("could not resolve the key type for Map field '$name'")
        val valueType = kType.arguments[1].type ?: error("could not resolve the value type for Map field '$name'")
        val keyMapping = resolveArrowFieldMapping(org.apache.arrow.vector.complex.MapVector.KEY_NAME, keyType)
        val valueMapping = resolveArrowFieldMapping(org.apache.arrow.vector.complex.MapVector.VALUE_NAME, valueType)
        // Arrow requires the map key to be non-nullable.
        val nonNullKeyField =
            Field(keyMapping.arrowField.name, FieldType.notNullable(keyMapping.arrowField.type), keyMapping.arrowField.children)
        val entryField =
            Field(
                "entries",
                FieldType.notNullable(ArrowType.Struct()),
                listOf(nonNullKeyField, valueMapping.arrowField),
            )
        val entryWriter =
            StructFieldWriter(
                childNames =
                    listOf(
                        org.apache.arrow.vector.complex.MapVector.KEY_NAME,
                        org.apache.arrow.vector.complex.MapVector.VALUE_NAME,
                    ),
                childWriters = listOf(keyMapping.writer, valueMapping.writer),
                valueExtractors =
                    listOf(
                        { entry: Any -> (entry as Map.Entry<*, *>).key },
                        { entry: Any -> (entry as Map.Entry<*, *>).value },
                    ),
            )
        val mapFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.Map(false)) else FieldType.notNullable(ArrowType.Map(false))
        val mapField = Field(name, mapFieldType, listOf(entryField))
        return ArrowFieldMapping(mapField, MapFieldWriter(entryWriter))
    }

    // Sealed classes use a flattened union with a non-nullable discriminator.
    if (kClass.isSealed) {
        val leaves = kClass.allArrowLeafSubclasses()
        // Shared validation and property union handling.
        val leafProperties = sealedLeafProperties(kClass, leaves)
        val fieldMappings = leafProperties.map { property -> resolveArrowFieldMapping(property.name, property.returnType) }
        // Flattened union columns are nullable because absent leaves do not populate them.
        val nullableFieldMappings =
            fieldMappings.map { mapping ->
                val forcedNullable =
                    Field(mapping.arrowField.name, FieldType.nullable(mapping.arrowField.type), mapping.arrowField.children)
                ArrowFieldMapping(forcedNullable, mapping.writer)
            }
        val typeField = Field("_type", FieldType.notNullable(ArrowType.Utf8()), null)
        val structFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.Struct()) else FieldType.notNullable(ArrowType.Struct())
        val structField = Field(name, structFieldType, nullableFieldMappings.map { it.arrowField } + typeField)

        val writer =
            SealedClassFieldWriter(
                leaves = leaves,
                fieldNames = leafProperties.map { it.name },
                fieldWriters = nullableFieldMappings.map { it.writer },
            )
        return ArrowFieldMapping(structField, writer)
    }

    if (kClass == Pair::class || kClass == Triple::class || kClass.isData) {
        val children = structChildren(kClass, kType)
        val childMappings = children.map { (childName, childType, _) -> resolveArrowFieldMapping(childName, childType) }
        val structFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.Struct()) else FieldType.notNullable(ArrowType.Struct())
        val structField = Field(name, structFieldType, childMappings.map { it.arrowField })
        val writer =
            StructFieldWriter(
                childNames = children.map { it.first },
                childWriters = childMappings.map { it.writer },
                valueExtractors = children.map { (_, _, property) -> { obj: Any -> (property as KProperty1<Any, *>).call(obj) } },
            )
        return ArrowFieldMapping(structField, writer)
    }

    // Char, enum, and value-class fields need dedicated writers.
    if (kClass.isValue) {
        val backingProperty = kClass.memberProperties.first().also { it.isAccessible = true }
        val backingMapping = resolveArrowFieldMapping(name, backingProperty.returnType)
        val writer = ValueClassFieldWriter(backingMapping.writer) { obj -> (backingProperty as KProperty1<Any, *>).call(obj) }
        return ArrowFieldMapping(backingMapping.arrowField, writer)
    }

    if (kClass.isSubclassOf(Enum::class)) {
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.Utf8()) else FieldType.notNullable(ArrowType.Utf8())
        return ArrowFieldMapping(Field(name, fieldType, null), EnumFieldWriter)
    }

    if (kClass == Char::class) {
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.Utf8()) else FieldType.notNullable(ArrowType.Utf8())
        return ArrowFieldMapping(Field(name, fieldType, null), CharFieldWriter)
    }

    // Decimal requires explicit precision and scale; 38, 18 matches Spark's default.
    if (kClass == BigDecimal::class) {
        val decimalType = ArrowType.Decimal(DECIMAL_PRECISION, DECIMAL_SCALE, 128)
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(decimalType) else FieldType.notNullable(decimalType)
        return ArrowFieldMapping(Field(name, fieldType, null), DecimalFieldWriter)
    }

    // Uses date/timestamp vectors appropriate to java.time's representation.
    if (kClass == LocalDate::class) {
        val dateType = ArrowType.Date(DateUnit.DAY)
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(dateType) else FieldType.notNullable(dateType)
        return ArrowFieldMapping(Field(name, fieldType, null), LocalDateFieldWriter)
    }

    if (kClass == Instant::class) {
        val timestampType = ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(timestampType) else FieldType.notNullable(timestampType)
        return ArrowFieldMapping(Field(name, fieldType, null), InstantFieldWriter)
    }

    if (kClass == ByteArray::class) {
        val binaryType = ArrowType.Binary()
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(binaryType) else FieldType.notNullable(binaryType)
        return ArrowFieldMapping(Field(name, fieldType, null), ByteArrayFieldWriter)
    }

    // kotlinx.datetime types use the same Arrow representations.
    if (kClass == kotlinx.datetime.Instant::class) {
        val timestampType = ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(timestampType) else FieldType.notNullable(timestampType)
        return ArrowFieldMapping(Field(name, fieldType, null), KotlinxInstantFieldWriter)
    }

    if (kClass == kotlinx.datetime.LocalDate::class) {
        val dateType = ArrowType.Date(DateUnit.DAY)
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(dateType) else FieldType.notNullable(dateType)
        return ArrowFieldMapping(Field(name, fieldType, null), KotlinxLocalDateFieldWriter)
    }

    val nullable = kType.isMarkedNullable
    val fieldType = if (nullable) FieldType.nullable(arrowTypeFor(kClass, name)) else FieldType.notNullable(arrowTypeFor(kClass, name))
    val writer =
        when {
            kClass == Double::class -> DoubleFieldWriter
            kClass == Int::class -> IntFieldWriter
            kClass == Long::class -> LongFieldWriter
            kClass == Boolean::class -> BooleanFieldWriter
            kClass == String::class -> StringFieldWriter
            kClass == Short::class -> ShortFieldWriter
            kClass == Byte::class -> ByteFieldWriter
            kClass == Float::class -> FloatFieldWriter
            else ->
                error(
                    "resolveArrowFieldMapping does not yet support ${kClass.simpleName} for field '$name' — " +
                        "scoped to Double/Int/Long/Boolean/String/Short/Byte/Float/BigDecimal/LocalDate/Instant/ByteArray/kotlinx.datetime, List/Set/Array/Map/sealed classes, " +
                        "and Pair/Triple/nested data classes of those, for this iteration.",
                )
        }
    return ArrowFieldMapping(Field(name, fieldType, null), writer)
}

/** Recursively returns non-sealed leaves so intermediate sealed levels do not become union variants. */
internal fun KClass<*>.allArrowLeafSubclasses(): List<KClass<*>> =
    sealedSubclasses.flatMap { sub -> if (sub.isSealed) sub.allArrowLeafSubclasses() else listOf(sub) }

/** Returns the `_type` label, preferring [SerialName] so class renaming need not change encoded data. */
internal fun KClass<*>.sealedLabel(): String =
    findAnnotation<SerialName>()?.value
        ?: simpleName
        ?: error("sealed class leaf has no simple name and no @SerialName: $this")

/**
 * Returns distinct leaf properties for a flattened sealed schema, deduplicated by name.
 * Early validation prevents incompatible property types or discriminator labels from producing
 * ambiguous columns and failing later during row encoding.
 *
 * @throws IllegalStateException for same-name properties with different types or duplicate labels.
 */
internal fun sealedLeafProperties(
    kClass: KClass<*>,
    leaves: List<KClass<*>>,
): List<KProperty1<out Any, *>> {
    val byLeaf = leaves.flatMap { leaf -> leaf.memberProperties.map { leaf to it } }
    val conflicts =
        byLeaf
            .groupBy { it.second.name }
            .filterValues { props -> props.map { it.second.returnType }.distinct().size > 1 }
    if (conflicts.isNotEmpty()) {
        val details =
            conflicts.entries.joinToString { (name, props) ->
                "'$name' (${props.joinToString { "${it.first.simpleName}: ${it.second.returnType}" }})"
            }
        error(
            "sealed hierarchy '${kClass.simpleName}' has same-named leaf properties with different types: " +
                "$details. They cannot share one flattened column -- rename one of them.",
        )
    }
    val duplicates = leaves.map { it.sealedLabel() }.groupingBy { it }.eachCount().filter { it.value > 1 }.keys
    if (duplicates.isNotEmpty()) {
        error(
            "sealed hierarchy '${kClass.simpleName}' has duplicate discriminator labels: $duplicates. " +
                "Rename classes or give them distinct @SerialName values.",
        )
    }
    return byLeaf
        .distinctBy { it.second.name }
        .map { it.second }
        .onEach { it.isAccessible = true }
}

private fun arrowTypeFor(
    kClass: KClass<*>,
    name: String,
): ArrowType =
    when (kClass) {
        Double::class -> ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
        Int::class -> ArrowType.Int(32, true)
        Long::class -> ArrowType.Int(64, true)
        Boolean::class -> ArrowType.Bool()
        String::class -> ArrowType.Utf8()
        Short::class -> ArrowType.Int(16, true)
        Byte::class -> ArrowType.Int(8, true)
        Float::class -> ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
        else -> error("arrowTypeFor does not yet support ${kClass.simpleName} for field '$name'")
    }

/**
 * Allocates a [VectorSchemaRoot] and returns writers in matching field order.
 * Shared ordering lets the encoder write each field by index without another name lookup.
 */
internal fun buildArrowRoot(
    mappings: List<ArrowFieldMapping>,
    allocator: BufferAllocator,
): Pair<VectorSchemaRoot, List<ArrowFieldWriter>> {
    val root =
        VectorSchemaRoot.create(
            org.apache.arrow.vector.types.pojo
                .Schema(mappings.map { it.arrowField }),
            allocator,
        )
    return root to mappings.map { it.writer }
}

/**
 * Applies a caller-supplied Spark [org.apache.spark.sql.types.StructType] to Kotlin-resolved field mappings.
 * Validation prevents incompatible Spark and Arrow representations, while explicit nullability
 * lets callers express storage constraints beyond Kotlin's type declarations.
 *
 * Field names must match. Atomic types and decimal precision/scale must match exactly;
 * timestamp, array, map, and struct fields are validated by type family.
 */
internal fun applyProvidedSchema(
    providedSchema: org.apache.spark.sql.types.StructType,
    mappings: List<ArrowFieldMapping>,
): List<ArrowFieldMapping> {
    val providedByName = providedSchema.fields().associateBy { it.name() }

    val extraNames = providedByName.keys - mappings.map { it.arrowField.name }.toSet()
    require(extraNames.isEmpty()) {
        "provided schema contains fields with no corresponding Kotlin property: $extraNames " +
            "(resolved fields: ${mappings.map { it.arrowField.name }})"
    }

    return mappings.map { mapping ->
        val arrowField = mapping.arrowField
        val supplied =
            providedByName[arrowField.name]
                ?: error(
                    "provided schema is missing field '${arrowField.name}' " +
                        "(supplied: ${providedByName.keys})",
                )
        validateSchemaFieldType(arrowField.name, supplied.dataType(), arrowField.type, arrowField.children.firstOrNull()?.type)
        val adjustedFieldType =
            if (supplied.nullable()) {
                FieldType.nullable(arrowField.type)
            } else {
                FieldType.notNullable(arrowField.type)
            }
        ArrowFieldMapping(
            Field(arrowField.name, adjustedFieldType, arrowField.children),
            mapping.writer,
        )
    }
}

/** Returns the required Arrow type for an atomic Spark type; null delegates compound types to family checks. */
private fun expectedAtomicArrowType(dataType: org.apache.spark.sql.types.DataType): ArrowType? =
    when (dataType) {
        is org.apache.spark.sql.types.IntegerType -> ArrowType.Int(32, true)
        is org.apache.spark.sql.types.LongType -> ArrowType.Int(64, true)
        is org.apache.spark.sql.types.ShortType -> ArrowType.Int(16, true)
        is org.apache.spark.sql.types.ByteType -> ArrowType.Int(8, true)
        is org.apache.spark.sql.types.FloatType -> ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
        is org.apache.spark.sql.types.DoubleType -> ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
        is org.apache.spark.sql.types.BooleanType -> ArrowType.Bool()
        is org.apache.spark.sql.types.StringType -> ArrowType.Utf8()
        is org.apache.spark.sql.types.DateType -> ArrowType.Date(DateUnit.DAY)
        is org.apache.spark.sql.types.BinaryType -> ArrowType.Binary()
        else -> null
    }

private fun validateSchemaFieldType(
    fieldName: String,
    supplied: org.apache.spark.sql.types.DataType,
    actual: ArrowType,
    actualChildType: ArrowType? = null,
) {
    fun fail(expected: String): Nothing =
        error(
            "provided schema field '$fieldName' has type ${supplied.simpleString()}, but the Kotlin type maps to " +
                "$expected. Fix the schema or the data class.",
        )

    val atomic = expectedAtomicArrowType(supplied)
    if (atomic != null) {
        if (actual != atomic) fail(atomic.toString())
        return
    }
    when (supplied) {
        is org.apache.spark.sql.types.TimestampType,
        is org.apache.spark.sql.types.TimestampNTZType,
        -> if (actual !is ArrowType.Timestamp) fail("an Arrow Timestamp")
        is org.apache.spark.sql.types.DecimalType -> {
            val decimal = actual as? ArrowType.Decimal ?: fail("an Arrow Decimal")
            if (decimal.precision != supplied.precision() || decimal.scale != supplied.scale()) {
                fail("Arrow Decimal(${DECIMAL_PRECISION}, ${DECIMAL_SCALE})")
            }
        }
        is org.apache.spark.sql.types.ArrayType -> {
            if (actual !is ArrowType.List) fail("an Arrow List")
            // If the Kotlin side resolved a primitive-child List (DoubleArray &
            // friends), check the ELEMENT type too, not just the List wrapper —
            // otherwise an ArrayType(IntegerType) would be accepted for a
            // DoubleArray column. Only fires for primitive-typed children;
            // List<String>/List<ComplexStruct> children are not element-checked.
            actualChildType?.let { child ->
                val expectedElement: org.apache.spark.sql.types.DataType? =
                    when (child) {
                        is ArrowType.FloatingPoint ->
                            if (child.precision == org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE) {
                                DataTypes.FloatType
                            } else {
                                DataTypes.DoubleType
                            }
                        is ArrowType.Int ->
                            when (child.bitWidth) {
                                32 -> DataTypes.IntegerType
                                64 -> DataTypes.LongType
                                16 -> DataTypes.ShortType
                                8 -> DataTypes.ByteType
                                else -> null
                            }
                        else -> null
                    }
                if (expectedElement != null && expectedElement != supplied.elementType()) {
                    fail("an Arrow List of ${child} (Kotlin primitive array element)")
                }
            }
        }
        is org.apache.spark.sql.types.MapType -> if (actual !is ArrowType.Map) fail("an Arrow Map")
        is org.apache.spark.sql.types.StructType -> if (actual !is ArrowType.Struct) fail("an Arrow Struct")
        else ->
            error(
                "provided schema field '$fieldName' has unsupported Spark type ${supplied.simpleString()} " +
                    "— schema validation supports atomic types, timestamp, decimal, array, map and struct.",
            )
    }
}
