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
 * Maps a Kotlin [KType] directly to its Arrow [Field] and the
 * [ArrowFieldWriter] that knows how to populate it -- recursively, for
 * List/Set/Array and now Pair/Triple/nested data classes too.
 */
internal data class ArrowFieldMapping(
    val arrowField: Field,
    val writer: ArrowFieldWriter,
)

/**
 * The (Arrow field name, resolved child KType, Kotlin property) triples
 * for a struct-like type -- shared between Pair/Triple and plain nested
 * data classes, since structurally they're the same thing (a fixed set of
 * named children, recursively typed), differing only in field-naming
 * convention AND in where the child's TYPE comes from.
 *
 * Real bug caught by an actual test failure, not anticipated up front:
 * Pair<A,B>'s `first`/`second` properties are declared on the generic
 * Pair CLASS itself, so property.returnType reflects as the unresolved
 * type parameter (approximately Any), not the concrete type substituted
 * at a specific field's declaration (e.g. Pair<Double, Double>). The
 * concrete child types have to come from the OUTER kType's own type
 * arguments instead -- exactly what the decode side's structChildTypes
 * already did correctly; this was the one place encode hadn't matched it.
 * Regular data classes don't have this problem (their constructor
 * parameter types are already concrete), so property.returnType stays
 * correct for that branch.
 *
 * Pair/Triple get "_1"/"_2"/"_3" Arrow field names -- matching Scala's own
 * real convention (confirmed directly from AgnosticEncoder.scala's
 * ProductEncoder.tuple: `EncoderField(s"_${id + 1}", ...)`), even though
 * their actual Kotlin properties are named first/second/third.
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

// Tracks types currently being resolved on each thread to detect recursive
// definitions -- mirrors reflect/'s SchemaInference.kt exactly (same
// mechanism, same reasoning): Arrow schemas, like Spark schemas, are
// finite/acyclic descriptors resolved at schema-BUILD time, not a dynamic
// format like JSON that can represent arbitrarily deep self-reference. A
// genuinely recursive type (a Tree where Node contains other Tree values,
// unboundedly) has no finite Arrow schema at all -- attempting to resolve
// one without this guard would recurse forever, a real stack-overflow/
// memory-growth risk, not just a theoretical one. Nullability is stripped
// before lookup (via createType(..., nullable = false)) so Tree and Tree?
// are treated as the same type, matching reflect/'s own comment on this.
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

    // ByteArray is excluded here deliberately: kClass.java.isArray is true
    // for it too (it's a JVM primitive array, byte[]), but unlike Array<T> it
    // has no generic type argument at all, so it needs its own dedicated
    // branch (checked separately, below) rather than falling into this
    // List/Set/Array handling and failing to resolve an element type that
    // doesn't exist. Found by an actual test failure, not anticipated up
    // front: "could not resolve the element type for List/Set/Array field
    // 'blob'" -- the List/Array check was simply reached first.
    if (kClass != ByteArray::class && (kClass.java.isArray || kClass.isSubclassOf(Collection::class))) {
        val elementType =
            kType.arguments.firstOrNull()?.type
                ?: error("could not resolve the element type for List/Set/Array field '$name'")
        // Recursive step -- the actual recursion is in resolving the
        // element's own mapping the same way, which is what lets this
        // support List<List<Int>> just as naturally as List<Int>.
        val elementMapping = resolveArrowFieldMapping("element", elementType)
        // Nullability comes from the Kotlin type itself (same as primitives),
        // matching the reflect backend -- a non-nullable List field must not
        // claim nullable in the schema.
        val listFieldType = if (kType.isMarkedNullable) FieldType.nullable(ArrowType.List()) else FieldType.notNullable(ArrowType.List())
        val listField = Field(name, listFieldType, listOf(elementMapping.arrowField))
        return ArrowFieldMapping(listField, ListFieldWriter(elementMapping.writer))
    }

    // Map<K,V> -- built as MapVector.KEY_NAME/VALUE_NAME struct children
    // wrapped in an intermediate "entries" struct field, matching Arrow's
    // own standard Map schema convention. The entry struct's writer is
    // the already-existing StructFieldWriter, not new code -- only the
    // outer MapFieldWriter (CSR-style, like ListFieldWriter) is new.
    // Confirmed directly from Arrow's own MapVector javadoc: the entry
    // struct and its "key" field must both be non-nullable; only "value"
    // can be null -- baked into the FieldType construction below, not
    // just asserted in a comment.
    if (kClass.isSubclassOf(Map::class)) {
        val keyType = kType.arguments[0].type ?: error("could not resolve the key type for Map field '$name'")
        val valueType = kType.arguments[1].type ?: error("could not resolve the value type for Map field '$name'")
        val keyMapping = resolveArrowFieldMapping(org.apache.arrow.vector.complex.MapVector.KEY_NAME, keyType)
        val valueMapping = resolveArrowFieldMapping(org.apache.arrow.vector.complex.MapVector.VALUE_NAME, valueType)
        // The key field, wherever its own resolution left it, must be
        // forced non-nullable here -- Arrow's own constraint, not
        // something derived from the Kotlin key type's own nullability.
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

    // Sealed class hierarchies -- flattened-union struct: one non-nullable
    // "_type" discriminator column, plus one NULLABLE column for every
    // distinct property name across all leaf subclasses (only the row's
    // actual leaf's own fields get populated; every other leaf's columns
    // are null for that row). Mirrors reflect/'s SchemaInference.kt
    // exactly, same reasoning, same duplicate-name check -- allLeafSubclasses()
    // recurses through intermediate sealed levels the same way.
    if (kClass.isSealed) {
        val leaves = kClass.allArrowLeafSubclasses()
        // Conflict/duplicate-label checks and distinct-by-name union, all in
        // the shared helper (fails loudly at schema-build time).
        val leafProperties = sealedLeafProperties(kClass, leaves)
        val fieldMappings = leafProperties.map { property -> resolveArrowFieldMapping(property.name, property.returnType) }
        // Real bug, caught by a real server-side crash, not anticipated up
        // front: each flattened field was nullable/non-nullable based on
        // the LEAF PROPERTY'S OWN declared Kotlin nullability (Circle.radius
        // is a non-nullable Double -- true for a Circle, but wrong for the
        // flattened union column, which MUST tolerate every OTHER leaf's
        // rows being null there, since only the row's actual leaf populates
        // it). The mismatch between "schema says non-nullable" and "writer
        // actually writes null for other leaves' rows" surfaced server-side:
        // Spark's generated code calls IntVector.get()/Float8Vector.get()
        // directly, with no null check, because it trusted the schema's
        // non-nullable claim. Forced nullable here unconditionally, matching
        // reflect/'s own SchemaInference.kt design intent exactly
        // ("nullable columns for every field across all leaf subclasses").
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

    // Real gap this closes, caught by an actual test failure rather than
    // anticipated up front: Char/Enum/value-class fields used to work only
    // because convertKotlinValueToSpark converted them (Char->String,
    // Enum->name(), value class unwrapped to its backing value) before the
    // writer ever saw the value. That conversion call was correctly removed
    // from the row loop for the List/Struct work (it's actively wrong for
    // collections), but nothing replaced it for these three cases
    // specifically -- this mirrors resolveFieldReader's own handling of the
    // same three cases on the decode side, in the same order.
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

    // BigDecimal is its own branch, not part of the generic arrowTypeFor
    // lookup below, because ArrowType.Decimal needs precision/scale
    // parameters the other leaf types don't -- DECIMAL_PRECISION/
    // DECIMAL_SCALE (38, 18) match Spark's own DecimalType.SYSTEM_DEFAULT,
    // the standard choice for an otherwise-undeclared decimal (a Kotlin
    // BigDecimal field carries no explicit (p,s) the way a Spark SQL
    // schema column would). bitWidth=128 (Decimal128) comfortably covers
    // precision 38 -- confirmed directly against Arrow's own FlatBuffer
    // schema (`table Decimal { precision; scale; bitWidth: int = 128; }`).
    if (kClass == BigDecimal::class) {
        val decimalType = ArrowType.Decimal(DECIMAL_PRECISION, DECIMAL_SCALE, 128)
        val fieldType = if (kType.isMarkedNullable) FieldType.nullable(decimalType) else FieldType.notNullable(decimalType)
        return ArrowFieldMapping(Field(name, fieldType, null), DecimalFieldWriter)
    }

    // LocalDate/Instant are their own branches for the same reason
    // BigDecimal is: their ArrowType needs constructor parameters
    // (DateUnit, or TimeUnit+timezone) the generic arrowTypeFor lookup
    // below doesn't carry. Both confirmed directly against Spark's own
    // ArrowSerializer.scala (LocalDateEncoder -> DateDayVector,
    // InstantEncoder -> TimeStampMicroTZVector specifically, not the
    // plain TimeStampMicroVector) rather than assumed.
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

    // kotlinx.datetime.Instant/LocalDate -- same Arrow types as their
    // java.time counterparts, paired with the delegating writer instead
    // of a fresh ArrowType construction (already built above for Instant/
    // LocalDate; reused here rather than duplicated).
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

/**
 * Returns all concrete (non-sealed) leaf subclasses in the sealed
 * hierarchy rooted at this class -- a direct copy of reflect/'s own
 * TypeHelpers.kt allLeafSubclasses(), which is internal to that package
 * and not exported. Kept deliberately identical in name/behavior so the
 * two stay recognizably in sync, not reimplemented independently.
 */
internal fun KClass<*>.allArrowLeafSubclasses(): List<KClass<*>> =
    sealedSubclasses.flatMap { sub -> if (sub.isSealed) sub.allArrowLeafSubclasses() else listOf(sub) }

/**
 * The discriminator label a sealed leaf is known by in "_type" columns:
 * `@SerialName("...")` if present (stable across class renames), else the
 * class's simple name.
 */
internal fun KClass<*>.sealedLabel(): String =
    findAnnotation<SerialName>()?.value
        ?: simpleName
        ?: error("sealed class leaf has no simple name and no @SerialName: $this")

/**
 * The union of distinct property names across all leaf subclasses of a
 * sealed hierarchy, with same-name-different-type conflicts detected
 * here at schema-build time (a `distinctBy { name }` would silently keep
 * just one of the conflicting properties and then fail mid-write with a
 * ClassCastException).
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

/** Builds an empty, correctly-typed [VectorSchemaRoot] for the given field mappings, in order. */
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
 * Applies a caller-supplied Spark [StructType] to the Kotlin-resolved field
 * mappings for `createDataFrame(data, schema)`:
 *
 *  - **Names**: every supplied field must correspond to a resolved field by
 *    name (they already drive property selection/order via `fieldNames` in
 *    ArrowEncoder.resolveFields); extra or unknown names fail loudly, listing
 *    what was supplied vs. resolved.
 *  - **Types**: validated by family. Atomic types must match the Arrow type
 *    the Kotlin type implies exactly (Int→Int32, Long→Int64, …). Timestamp
 *    accepts any Arrow timestamp; Decimal must match precision/scale exactly
 *    (the writer rescales to DECIMAL_PRECISION/DECIMAL_SCALE, so any other
 *    (p,s) would silently misrepresent the data); Array/Map/Struct check
 *    only the family — element/key/child details stay Kotlin-driven.
 *  - **Nullability**: the supplied `StructField.nullable` WINS — the Arrow
 *    field is rebuilt with it. This is the Unity Catalog use case (declaring
 *    columns nullable beyond what the Kotlin type expresses).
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
        validateSchemaFieldType(arrowField.name, supplied.dataType(), arrowField.type)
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

/** The Arrow type a Spark atomic [DataType] must correspond to; null means "checked by family elsewhere". */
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
        is org.apache.spark.sql.types.ArrayType -> if (actual !is ArrowType.List) fail("an Arrow List")
        is org.apache.spark.sql.types.MapType -> if (actual !is ArrowType.Map) fail("an Arrow Map")
        is org.apache.spark.sql.types.StructType -> if (actual !is ArrowType.Struct) fail("an Arrow Struct")
        else ->
            error(
                "provided schema field '$fieldName' has unsupported Spark type ${supplied.simpleString()} " +
                    "— schema validation supports atomic types, timestamp, decimal, array, map and struct.",
            )
    }
}
