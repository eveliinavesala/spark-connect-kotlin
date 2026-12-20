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
 * Caches the resolved (extractor, ArrowFieldMapping) pairs per KType --
 * same pattern as ArrowDecoder's decoderCache, matching ReflectionCache's
 * own established convention. Only used for the default (cached) schema
 * path, mirroring ReflectionCache.getSerializer's own exact nuance: a
 * caller-supplied schema (a different field order/subset) is resolved
 * fresh each time, not cached by KType alone.
 *
 * The extractor is a plain (Any) -> Any? function, not a KProperty1
 * directly -- generalized from the original KProperty1-only design to
 * support a genuinely different case: a top-level List/Set/Map as T
 * itself has no property to extract at all (the whole object IS the
 * value), so `{ obj -> obj }` (identity) needed to be expressible
 * alongside `{ obj -> property.call(obj) }`, not bolted on as a special
 * case elsewhere.
 */
private val encoderFieldCache = ConcurrentHashMap<KType, List<Pair<(Any) -> Any?, ArrowFieldMapping>>>()

private fun resolveFields(
    kType: KType,
    fieldNames: List<String>?,
    useCache: Boolean,
): List<Pair<(Any) -> Any?, ArrowFieldMapping>> {
    fun resolve(): List<Pair<(Any) -> Any?, ArrowFieldMapping>> {
        val kClass = kType.jvmErasure

        // Top-level List<T>/Set<T>/Map<K,V>/Array<T> as T itself -- the
        // last remaining type-coverage gap. Matches Spark's own real,
        // established convention (confirmed directly from Encoder.scala's
        // scaladoc: Encoders.LONG/STRING/etc. all produce a single column
        // literally named "value", e.g. `class[value[0]: bigint]`) rather
        // than inventing a name. The whole object is the value -- no
        // property to extract, hence the identity extractor.
        if (kClass.java.isArray || kClass.isSubclassOf(Collection::class) || kClass.isSubclassOf(Map::class)) {
            val mapping = resolveArrowFieldMapping("value", kType)
            val identity: (Any) -> Any? = { obj -> obj }
            return listOf(identity to mapping)
        }

        // Top-level Pair/Triple as T itself. Reuses the exact same
        // _1/_2/_3-to-first/second/third mapping ArrowSchemaBuilder's
        // structChildren() already uses for FIELD-level Pair/Triple, just
        // applied directly to the outer relation's columns instead of
        // wrapping them in a nested struct. Pair/Triple's own properties
        // really are named first/second/third (not _1/_2/_3), so the
        // generic memberProperties-by-name lookup below would never have
        // found them -- this needed its own branch, not a tweak to the
        // generic path.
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

        // Top-level sealed class as T itself -- flattened top-level columns,
        // matching reflect/'s SchemaInference exactly: one nullable column
        // per distinct property name across all leaf subclasses (union
        // semantics -- only the row's actual leaf populates its own fields),
        // plus a non-nullable "_type" discriminator column (the leaf's simple
        // name). Extraction dispatches per row on the runtime class, resolved
        // once per type, not once per row.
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

            // For each column slot i, which property (if any) each leaf has.
            // A null entry means "this leaf has no such field -- write null".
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
                    // Union column must tolerate null for every other leaf's
                    // rows -- force nullable regardless of declared nullability
                    // (same rule as the nested sealed branch; schema claiming
                    // non-nullable would crash Spark's null-trusting readers).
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

        // Declaration order from the primary constructor, matching nested
        // data class handling (ArrowSchemaBuilder.structChildren) -- NOT
        // memberProperties, whose order is unspecified and which can
        // include body/computed properties that have no constructor slot.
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
        // A sealed class (or anything else with no usable member properties)
        // used directly as T would otherwise silently resolve to zero
        // fields and encode a degenerate, empty-column DataFrame
        // successfully, instead of failing -- fail clearly instead.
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
 * `spark.createDataFrame(data)` -- matching the exact call shape Scala,
 * Python, and Java all share (`spark.createDataFrame(data, schema)`), on
 * `SparkSession` as the receiver, `data` as the parameter, not the other
 * way around. Confirmed safe as an extension function rather than a member:
 * SparkSession's constructor is `private[sql]`, so there is no way to add
 * a real member method to it from outside Spark's own codebase at all --
 * this isn't a style choice, it's the only mechanism available. Confirmed
 * non-colliding against every real overload Spark itself declares: the one
 * same-named single-argument overload takes a Scala Seq with an implicit
 * TypeTag (invisible to Kotlin callers in practice), and the one
 * structurally similar single-List-argument overload is named
 * createDataset, not createDataFrame.
 *
 * Kotlin objects straight to a Relation's Arrow-IPC bytes, no Row/
 * GenericRowWithSchema materialized in between. Field VALUE EXTRACTION
 * deliberately still uses reflection (property.call(obj)), same as
 * RowSerializer.FieldSerializer.extract() today -- per the project's own
 * benchmark data, extraction was never the bottleneck. No separate
 * conversion step (convertKotlinValueToSpark) anywhere in the row loop --
 * writers consume raw Kotlin values directly, including raw collections
 * for List/Set/Array fields and raw Pair/Triple/nested-data-class
 * instances for struct fields, both of which convertKotlinValueToSpark
 * would have converted into the wrong (Row-oriented) shape for Arrow.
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
 * Pre-sizes every top-level vector for the known row count before the write
 * loop: `setInitialCapacity(rowCount)` + `allocateNew()`. Without this, every
 * writer's `setSafe` grows buffers by doubling — repeated realloc + copy
 * storms across a batch. `data.size` is known up front here, so the growth
 * path is pure waste. Variable-width vectors (VarCharVector etc.) accept the
 * same value-count-based initial capacity.
 *
 * Scope is deliberately top-level only: nested child vectors (list/struct/
 * map children) have per-row element counts that differ from the row count,
 * so they keep their existing growth path.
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