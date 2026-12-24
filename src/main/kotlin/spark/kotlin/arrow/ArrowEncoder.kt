package spark.kotlin.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType
import java.util.concurrent.ConcurrentHashMap
import kotlin.reflect.KClass
import kotlin.reflect.KProperty1
import kotlin.reflect.KType
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.memberProperties
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.jvmErasure

/**
 * Caches field extractors and Arrow mappings by [KType] to avoid repeated reflection.
 * The default schema is determined by the type, so type-only caching is valid; supplied schemas require
 * fresh resolution because their field selection and order are not represented by that key.
 * Function extractors also support top-level collections, whose value needs no property lookup.
 */
private val encoderFieldCache = ConcurrentHashMap<KType, List<Pair<(Any) -> Any?, ArrowFieldMapping>>>()

private fun resolveFields(
    kType: KType,
    fieldNames: List<String>?,
    useCache: Boolean,
): List<Pair<(Any) -> Any?, ArrowFieldMapping>> {
    fun resolve(): List<Pair<(Any) -> Any?, ArrowFieldMapping>> {
        val kClass = kType.jvmErasure

        // A top-level collection has no property; expose its single value field.
        if (kClass.java.isArray || kClass.isSubclassOf(Collection::class) || kClass.isSubclassOf(Map::class)) {
            val mapping = resolveArrowFieldMapping("value", kType)
            val identity: (Any) -> Any? = { obj -> obj }
            return listOf(identity to mapping)
        }

        // Pair/Triple expose their positional components through their Kotlin properties.
        if (kClass == Pair::class || kClass == Triple::class) {
            val properties = kClass.memberProperties.onEach { it.isAccessible = true }
            val positionalNames = if (kClass == Pair::class) listOf("first", "second") else listOf("first", "second", "third")
            val arrowNames = if (kClass == Pair::class) listOf("_1", "_2") else listOf("_1", "_2", "_3")
            return positionalNames.mapIndexed { i, propName ->
                val property = properties.first { it.name == propName }
                val childType = kType.arguments[i].type!!
                val extractor: (Any) -> Any? = { obj ->
                    @Suppress("UNCHECKED_CAST")
                    (property as KProperty1<Any, *>).call(obj)
                }
                extractor to resolveArrowFieldMapping(arrowNames[i], childType)
            }
        }

        // Sealed values use a flattened union with one discriminator column.
        if (kClass.isSealed) {
            val leaves = kClass.allArrowLeafSubclasses()
            // Duplicate labels and same-name-different-type conflicts fail
            // here at schema-build time via the shared helper.
            val leafProperties = sealedLeafProperties(kClass, leaves)
            val distinctFieldNames = leafProperties.map { it.name }
            if (distinctFieldNames.isEmpty() && leaves.all { it.objectInstance == null }) {
                error("createDataFrame resolved zero encodable properties for sealed class ${kClass.simpleName}.")
            }
            require("_type" !in distinctFieldNames) {
                "sealed class ${kClass.simpleName} has a leaf property literally named '_type', which collides " +
                    "with the discriminator column. Rename the property."
            }

            // Shared leaf properties are resolved once; rows dispatch on the runtime leaf.
            val perLeafProperties: Map<KClass<*>, List<KProperty1<out Any, *>?>> =
                leaves.associateWith { leaf ->
                    val props = leaf.memberProperties.onEach { it.isAccessible = true }
                    distinctFieldNames.map { n -> props.find { it.name == n } }
                }
            val leafLabels: Map<KClass<*>, String> = leaves.associateWith { it.sealedLabel() }

            val fieldPairs: List<Pair<(Any) -> Any?, ArrowFieldMapping>> =
                distinctFieldNames.mapIndexed { i, name ->
                    val property = leafProperties[i]
                    val mapping = resolveArrowFieldMapping(name, property.returnType)
                    // Union columns are nullable because absent leaves write null.
                    val nullableField =
                        Field(mapping.arrowField.name, FieldType.nullable(mapping.arrowField.type), mapping.arrowField.children)
                    val extractor: (Any) -> Any? = { obj ->
                        val leafProps =
                            perLeafProperties[obj::class]
                                ?: error(
                                    "createDataFrame: ${obj::class.simpleName} is not one of the known leaf subclasses " +
                                        "of ${kClass.simpleName} (${perLeafProperties.keys.map { it.simpleName }})",
                                )
                        @Suppress("UNCHECKED_CAST")
                        (leafProps[i] as? KProperty1<Any, *>)?.call(obj)
                    }
                    extractor to ArrowFieldMapping(nullableField, mapping.writer)
                }

            val typeField = Field("_type", FieldType.notNullable(ArrowType.Utf8()), null)
            val typeExtractor: (Any) -> Any? = { obj ->
                leafLabels[obj::class]
                    ?: error(
                        "createDataFrame: no discriminator label for ${obj::class.simpleName} " +
                            "(leaves of ${kClass.simpleName}: ${leafLabels.keys.map { it.simpleName }})",
                    )
            }
            return fieldPairs + (typeExtractor to ArrowFieldMapping(typeField, StringFieldWriter))
        }

        // Constructor order defines column order for ordinary non-sealed values.
        val names =
            fieldNames ?: run {
                val constructor =
                    kClass.primaryConstructor
                        ?: error(
                            "createDataFrame (v1) requires a primary constructor on ${kClass.simpleName} — " +
                                "abstract classes without one aren't supported as T.",
                        )
                constructor.parameters.map { param ->
                    param.name ?: error("createDataFrame requires named constructor parameters on ${kClass.simpleName}")
                }
            }
        // A type with no encodable fields cannot produce a useful schema.
        if (names.isEmpty()) {
            error(
                "createDataFrame (v1) resolved zero properties on ${kClass.simpleName} — likely an abstract or " +
                    "sealed class used directly as T, which isn't scoped into this first iteration (only its " +
                    "concrete subclasses have real properties to encode).",
            )
        }
        return names.map { name ->
            val property =
                kClass.memberProperties
                    .find { it.name == name }
                    ?.also { it.isAccessible = true }
                    ?: error(
                        "createDataFrame (v1) requires a plain data class matching each schema field " +
                            "by name — '$name' not found on ${kClass.simpleName}.",
                    )
            val extractor: (Any) -> Any? = { obj ->
                @Suppress("UNCHECKED_CAST")
                (property as KProperty1<Any, *>).call(obj)
            }
            extractor to resolveArrowFieldMapping(name, property.returnType)
        }
    }
    return if (useCache && fieldNames == null) encoderFieldCache.getOrPut(kType) { resolve() } else resolve()
}

/**
 * Creates a Spark Connect DataFrame by encoding Kotlin values directly as one Arrow IPC payload.
 * Direct field writes avoid intermediate Spark [Row] objects and preserve nested Kotlin values.
 *
 * The schema is inferred unless supplied; a supplied schema controls field selection, order, and
 * nullability. Encoding is eager and releases its Arrow buffers before returning the dataset.
 */
inline fun <reified T : Any> SparkSession.createDataFrame(
    data: List<T>,
    schema: StructType? = null,
): Dataset<Row> = createDataFrameInternal(this, data, kotlin.reflect.typeOf<T>(), schema)

@PublishedApi
internal fun <T : Any> createDataFrameInternal(
    spark: SparkSession,
    data: List<T>,
    kType: KType,
    providedSchema: StructType?,
): Dataset<Row> {
    // Fail fast before doing any encoding work on a non-Connect session.
    require(spark.javaClass.name == "org.apache.spark.sql.connect.SparkSession") {
        "not a Spark Connect session: ${spark.javaClass.name}"
    }
    val connectSession = spark as org.apache.spark.sql.connect.SparkSession

    val fieldNames = providedSchema?.fields()?.map { it.name() }
    val fields = resolveFields(kType, fieldNames, useCache = providedSchema == null)
    val extractors = fields.map { it.first }
    val mappings =
        if (providedSchema != null) {
            applyProvidedSchema(providedSchema, fields.map { it.second })
        } else {
            fields.map { it.second }
        }

    val allocator = RootAllocator(Long.MAX_VALUE)
    val (root, writers) = buildArrowRoot(mappings, allocator)
    preSizeVectors(root, data.size)
    try {
        data.forEachIndexed { rowIndex, obj ->
            extractors.forEachIndexed { fieldIndex, extractor ->
                val rawValue = extractor(obj)
                writers[fieldIndex].write(root.getVector(fieldIndex), rowIndex, rawValue)
            }
        }
        root.rowCount = data.size

        val arrowByteString = serializeToArrowIpcByteString(root)
        return connectSession.newDataFrame { builder ->
            builder.localRelationBuilder.setData(arrowByteString)
            scala.runtime.BoxedUnit.UNIT
        }
    } finally {
        root.close()
        allocator.close()
    }
}

/**
 * Allocates top-level vectors for the known row count to avoid repeated value-capacity growth.
 * Nested vectors retain dynamic sizing because their element counts vary independently per row.
 */
private fun preSizeVectors(
    root: org.apache.arrow.vector.VectorSchemaRoot,
    rowCount: Int,
) {
    root.fieldVectors.forEach { vector ->
        vector.setInitialCapacity(rowCount)
        vector.allocateNew()
    }
}