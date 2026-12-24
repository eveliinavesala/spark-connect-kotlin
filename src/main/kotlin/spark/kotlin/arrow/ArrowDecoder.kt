package spark.kotlin.arrow

import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.arrow.vector.VarCharVector
import org.apache.spark.sql.SparkSession
import java.util.concurrent.ConcurrentHashMap
import kotlin.reflect.KClass
import kotlin.reflect.KFunction
import kotlin.reflect.KParameter
import kotlin.reflect.KType
import kotlin.reflect.full.createType
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.javaConstructor
import kotlin.reflect.jvm.jvmErasure

/**
 * Caches constructor metadata by [KType] so decoding reuses reflection results across rows.
 * Parameter lists are materialized once, and [javaConstructor] enables direct JVM invocation
 * when its signature matches the Kotlin constructor.
 *
 * `@PublishedApi internal` exposes this metadata to decode iterators used by the inline API.
 */
@PublishedApi
internal class ResolvedConstructor<T>(
    val constructor: KFunction<T>,
    val parameters: List<KParameter>,
    val paramNames: List<String>,
    /** JVM constructor used to avoid kotlin-reflect argument mapping when its signature is compatible. */
    val javaConstructor: java.lang.reflect.Constructor<T>?,
)

private val decoderCache = ConcurrentHashMap<KType, ResolvedConstructor<*>>()

/**
 * Rejects vararg constructors during resolution because the decoder does not construct the JVM vararg array.
 * A [List] or [Array] parameter provides the supported collection representation instead.
 */
internal fun rejectVarargConstructor(
    constructor: KFunction<*>,
    context: String,
) {
    val varargParam = constructor.parameters.firstOrNull { it.isVararg } ?: return
    error(
        "asSequence: vararg constructor parameter '${varargParam.name}' on $context is not supported. " +
            "Declare it as a List or Array parameter instead (both are supported).",
    )
}


/**
 * Returns a JVM constructor when its parameters correspond directly to the Kotlin parameters.
 * Value-class signatures and varargs return null so callers can preserve Kotlin invocation semantics
 * through kotlin-reflect instead of passing an incompatible positional argument array.
 */
internal fun <T> KFunction<T>.fastJavaConstructor(): java.lang.reflect.Constructor<T>? =
    javaConstructor
        ?.takeIf { it.parameterCount == parameters.size && parameters.none { p -> p.isVararg } }
        ?.also { it.isAccessible = true }

/**
 * Returns a positional invocation function for a resolved constructor.
 *
 * Direct JVM invocation avoids kotlin-reflect argument mapping when the signatures match;
 * otherwise [KFunction.call] handles Kotlin-specific signatures. Unwrapping
 * [java.lang.reflect.InvocationTargetException] gives both paths the same constructor failure.
 * Default arguments are handled separately by callers through [KFunction.callBy].
 */
internal fun constructorInvokerOf(
    kFunction: KFunction<*>,
    javaConstructor: java.lang.reflect.Constructor<*>?,
): (Array<Any?>) -> Any? =
    if (javaConstructor != null) {
        { args ->
            try {
                javaConstructor.newInstance(*args)
            } catch (e: java.lang.reflect.InvocationTargetException) {
                // Preserve the constructor's original exception type.
                throw e.cause ?: e
            }
        }
    } else {
        { args -> kFunction.call(*args) }
    }


@PublishedApi
@Suppress("UNCHECKED_CAST")
internal fun <T : Any> resolveConstructor(kType: KType): ResolvedConstructor<T> =
    decoderCache.getOrPut(kType) {
        val kClass = kType.jvmErasure
        val constructor =
            (kClass.primaryConstructor as? KFunction<T>)
                ?.also { it.isAccessible = true }
                ?: error("asSequence (v1) requires a primary constructor on ${kClass.simpleName}")
        rejectVarargConstructor(constructor, kClass.simpleName ?: "$kClass")
        val parameters = constructor.parameters
        // Tuple column names are positional; other constructors use parameter names.
        val paramNames =
            when (kClass) {
                Pair::class -> listOf("_1", "_2")
                Triple::class -> listOf("_1", "_2", "_3")
                else -> parameters.map { it.name!! }
            }
        ResolvedConstructor(
            constructor,
            parameters,
            paramNames,
            // Use direct JVM invocation when the constructor signature supports it.
            constructor.fastJavaConstructor(),
        )
    } as ResolvedConstructor<T>

/**
 * Decodes this dataset as a lazy [CloseableSequence] without intermediate Spark rows.
 * Deferring execution until the first `hasNext` avoids network and allocator work for an unconsumed sequence.
 *
 * Each new iterator represents an independent query. Exhaustion releases its resources; partial iteration
 * must be closed with [CloseableSequence.close], normally through `use`.
 */
inline fun <reified T : Any> Dataset<Row>.asSequence(): CloseableSequence<T> {
    val kType = kotlin.reflect.typeOf<T>()
    val kClass = kType.jvmErasure
    // A collection has no constructor; decode the single "value" column directly.
    if (kClass.java.isArray || kClass.isSubclassOf(Collection::class) || kClass.isSubclassOf(Map::class)) {
        return CloseableSequence { SingleValueDecodeIterator(this, this.sparkSession(), kType) }
    }
    // Sealed values are dispatched per row using the `_type` discriminator.
    if (kClass.isSealed) {
        return CloseableSequence { SealedDecodeIterator(this, this.sparkSession(), kClass) }
    }
    val resolved = resolveConstructor<T>(kType)
    return CloseableSequence { ConstructorDecodeIterator(this, this.sparkSession(), resolved) }
}

/**
 * Decodes a top-level collection from Spark's single `value` column.
 * No constructor is invoked because the field value itself is the requested result.
 */
@PublishedApi
internal class SingleValueDecodeIterator<T : Any>(
    dataset: Dataset<Row>,
    spark: SparkSession,
    private val kType: KType,
) : ArrowDecodeIterator<T>(dataset, spark) {
    override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> T {
        val valueReader = resolveFieldReader(root.getVector("value"), kType)
        return { rowIndex ->
            @Suppress("UNCHECKED_CAST")
            valueReader.read(rowIndex) as T
        }
    }
}

@PublishedApi
internal class ConstructorDecodeIterator<T : Any>(
    dataset: Dataset<Row>,
    spark: SparkSession,
    private val resolved: ResolvedConstructor<T>,
) : ArrowDecodeIterator<T>(dataset, spark) {
    override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> T {
        val constructor = resolved.constructor
        val parameters = resolved.parameters // resolved once per cached constructor
        val paramNames = resolved.paramNames
        val numParams = parameters.size
        val availableColumns = root.schema.fields.map { it.name }.toSet()

        // A null reader marks an absent optional column so callBy can apply its default.
        val fieldReaders: List<ArrowFieldValueReader?> =
            parameters.mapIndexed { i, param ->
                val columnName = paramNames[i]
                if (columnName !in availableColumns) {
                    if (param.isOptional) {
                        null
                    } else {
                        error(
                            "asSequence: required column '$columnName' (parameter " +
                                "'${param.name}') is missing from the actual schema and has no " +
                                "default value to fall back to. Columns present: $availableColumns",
                        )
                    }
                } else {
                    resolveFieldReader(root.getVector(columnName), param.type)
                }
            }

        // A positional path preserves column-name resolution when every field is present.
        val hasMissingOptionals = fieldReaders.any { it == null }

        return if (!hasMissingOptionals) {
            val positionalArgs = arrayOfNulls<Any?>(numParams)
            // Resolve the invocation strategy once per batch.
            val invoke = constructorInvokerOf(constructor, resolved.javaConstructor)
            ({ rowIndex: Int ->
                for (i in 0 until numParams) {
                    positionalArgs[i] = readChecked(fieldReaders[i]!!, rowIndex, i)
                }
                @Suppress("UNCHECKED_CAST")
                invoke(positionalArgs) as T
            })
        } else {
            ({ rowIndex: Int ->
                val fallbackArgs = LinkedHashMap<KParameter, Any?>(numParams)
                for (i in 0 until numParams) {
                    val fieldReader = fieldReaders[i]
                    if (fieldReader != null) {
                        fallbackArgs[parameters[i]] = readChecked(fieldReader, rowIndex, i)
                    }
                    // Omit absent optional parameters so callBy can supply defaults.
                }
                constructor.callBy(fallbackArgs)
            })
        }
    }

    /** Rejects null for non-nullable parameters with row and column context before construction. */
    private fun readChecked(
        reader: ArrowFieldValueReader,
        rowIndex: Int,
        paramIndex: Int,
    ): Any? {
        val value = reader.read(rowIndex)
        if (value == null) {
            val param = resolved.parameters[paramIndex]
            if (!param.type.isMarkedNullable) {
                error(
                    "asSequence: column '${resolved.paramNames[paramIndex]}' is null at row $rowIndex, but parameter " +
                        "'${param.name}' is non-nullable (${param.type}). Make the parameter nullable or give it a default.",
                )
            }
        }
        return value
    }
}

/**
 * Decodes top-level sealed values by using `_type` to select each row's concrete leaf.
 * Leaf readers are resolved by column name so constructor defaults can replace absent columns.
 */
@PublishedApi
internal class SealedDecodeIterator<T : Any>(
    dataset: Dataset<Row>,
    spark: SparkSession,
    private val kClass: KClass<*>,
) : ArrowDecodeIterator<T>(dataset, spark) {
    override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> T {
        val availableColumns = root.schema.fields.map { it.name }.toSet()
        require("_type" in availableColumns) {
            "asSequence: sealed class ${kClass.simpleName} requires a '_type' discriminator column; " +
                "columns present: $availableColumns"
        }
        val typeVector = root.getVector("_type")
        require(typeVector is VarCharVector) {
            "asSequence: '_type' discriminator must be a string column, got ${typeVector::class.simpleName}"
        }
        val typeReader = resolveFieldReader(typeVector, String::class.createType())

        val leafFactories: Map<String, (Int) -> T> =
            kClass.allArrowLeafSubclasses().associate { leaf ->
                val label = leaf.sealedLabel()
                val objectInstance = leaf.objectInstance
                if (objectInstance != null) {
                    @Suppress("UNCHECKED_CAST")
                    label to ({ _: Int -> objectInstance as T })
                } else {
                    val constructor =
                        (leaf.primaryConstructor as? KFunction<T>)
                            ?.also { it.isAccessible = true }
                            ?: error("asSequence requires a primary constructor on sealed leaf $label")
                    rejectVarargConstructor(constructor, "sealed leaf $label")
                    val parameters = constructor.parameters
                    val javaConstructor = constructor.fastJavaConstructor()
                    val invoke = constructorInvokerOf(constructor, javaConstructor)
                    val readers: List<ArrowFieldValueReader?> =
                        parameters.map { param ->
                            val columnName = param.name!!
                            if (columnName !in availableColumns) {
                                if (param.isOptional) {
                                    null
                                } else {
                                    error(
                                        "asSequence: required column '$columnName' (parameter '${param.name}' of leaf " +
                                            "$label) is missing from the actual schema and has no default value to " +
                                            "fall back to. Columns present: $availableColumns",
                                    )
                                }
                            } else {
                                resolveFieldReader(root.getVector(columnName), param.type)
                            }
                        }
                    if (readers.any { it == null }) {
                        label to ({ rowIndex: Int ->
                            val args = LinkedHashMap<KParameter, Any?>(parameters.size)
                            for (i in parameters.indices) {
                                val reader = readers[i]
                                if (reader != null) args[parameters[i]] = readChecked(reader, rowIndex, parameters[i], label)
                            }
                            constructor.callBy(args)
                        })
                    } else {
                        val positionalArgs = arrayOfNulls<Any?>(parameters.size)
                        label to ({ rowIndex: Int ->
                            for (i in parameters.indices) {
                                positionalArgs[i] = readChecked(readers[i]!!, rowIndex, parameters[i], label)
                            }
                            @Suppress("UNCHECKED_CAST")
                            invoke(positionalArgs) as T
                        })
                    }
                }
            }

        return { rowIndex: Int ->
            val typeName =
                typeReader.read(rowIndex) as? String
                    ?: error("asSequence: '_type' discriminator is null at row $rowIndex")
            val factory =
                leafFactories[typeName]
                    ?: error(
                        "asSequence: unknown sealed leaf type '$typeName' for ${kClass.simpleName}; " +
                            "known leaves: ${leafFactories.keys}",
                    )
            factory(rowIndex)
        }
    }

    private fun readChecked(
        reader: ArrowFieldValueReader,
        rowIndex: Int,
        param: KParameter,
        leafLabel: String,
    ): Any? {
        val value = reader.read(rowIndex)
        if (value == null && !param.type.isMarkedNullable) {
            error(
                "asSequence: column '${param.name}' (leaf $leafLabel) is null at row $rowIndex, but the parameter " +
                    "is non-nullable (${param.type}). Make it nullable or give it a default.",
            )
        }
        return value
    }
}
