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
 * Everything resolved once per KType, cached in a ConcurrentHashMap --
 * matching ReflectionCache's own established pattern. Real bug caught here,
 * found only after the row-loop O(n) issue was pointed out directly: caching
 * the constructor alone was NOT enough -- constructor.parameters was still
 * being called INSIDE the row loop, once per row (8582 times for the
 * benchmark dataset), rather than materialized once outside it.
 * KFunction.parameters is not guaranteed to be a free field read; if it
 * recomputes anything on each access, that cost multiplies with every row --
 * the same class of mistake the outer-caching fix was supposed to
 * eliminate, just one level deeper. Fixed by materializing the parameter
 * list as a plain List<KParameter> here, once, and never calling
 * .parameters again anywhere in the row loop.
 *
 * @PublishedApi internal, not private -- referenced from the decode
 * iterators, which are themselves called from an inline function (the same
 * rule that required @PublishedApi on resolveConstructor applies to types
 * too, not just functions).
 */
@PublishedApi
internal class ResolvedConstructor<T>(
    val constructor: KFunction<T>,
    val parameters: List<KParameter>,
    val paramNames: List<String>,
    /**
     * The same constructor downgraded to a plain java.lang.reflect.Constructor,
     * resolved ONCE (alongside the kotlin-reflect KFunction) so the positional
     * fast path can invoke it as javaConstructor.newInstance(*args) instead of
     * constructor.call(*args): JMH (2026-12-20) measured
     * Constructor.newInstance ~1.2-1.5x faster than kotlin-reflect's
     * KFunction.call for plain positional construction -- kotlin-reflect adds
     * argument-mapping/convenience overhead the positional path never needs.
     * callBy (defaults substitution) deliberately stays on kotlin-reflect;
     * only it can fill in Kotlin default parameter values.
     */
    val javaConstructor: java.lang.reflect.Constructor<T>?,
)

private val decoderCache = ConcurrentHashMap<KType, ResolvedConstructor<*>>()

/**
 * Vararg constructors are REJECTED at resolution, not supported. Measured
 * 2026-12-20 (VarargTest development): the JVM vararg ABI (one array argument)
 * breaks BOTH invocation strategies here — newInstance spreads per-slot args,
 * and even the KFunction.call fallback hit `ClassCastException: Object[] ->
 * String[]` for reference varargs, while primitive varargs failed earlier at
 * schema resolution (Array<out Int> element type). Rather than half-support
 * the shape, resolution fails fast with a clear message. Use a List/Array
 * constructor parameter instead — those round-trip fully.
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
 * Plain JVM constructor for the positional fast path, or null when the JVM
 * signature does NOT match the Kotlin parameter list 1:1. Real case measured
 * 2026-12-20 (`ArrowCoverageTest` value-class round-trip): a constructor whose
 * parameters include a value class gets a synthetic `DefaultConstructorMarker`
 * appended by the Kotlin compiler — javaConstructor then expects MORE arguments
 * than KFunction.parameters ("wrong number of arguments: 2 expected: 3").
 * Null ⇒ caller uses KFunction.call, which understands that ABI. This is the
 * value-class fallback; no newInstance on such constructors.
 *
 * VARARG guard (second null case): a Kotlin vararg constructor parameter has
 * a JVM array parameter whose position/count can diverge from what
 * [constructorInvokerOf]'s positional array holds. Any `KParameter.isVararg`
 * therefore forces the kotlin-reflect path as a defensive fallback — but in
 * practice vararg constructors never reach this point: they are REJECTED at
 * resolution by [rejectVarargConstructor] (2026-12-20, VarargTest): the
 * fallback was measured to fail too (`ClassCastException: Object[] ->
 * String[]` for reference varargs; primitive varargs failed even earlier at
 * schema resolution), so the supported answer is a clear resolution-time
 * error, not a half-working round-trip.
 */
internal fun <T> KFunction<T>.fastJavaConstructor(): java.lang.reflect.Constructor<T>? =
    javaConstructor
        ?.takeIf { it.parameterCount == parameters.size && parameters.none { p -> p.isVararg } }
        ?.also { it.isAccessible = true }

/**
 * Picks the per-row invocation once, at resolution time, not per row. Two
 * invocation strategies exist here deliberately, not accidentally:
 *
 * 1. **Fast path — plain JVM `Constructor.newInstance`** (when
 *    [fastJavaConstructor] returned non-null): ~1.2–1.5x faster per row than
 *    kotlin-reflect (JMH 2026-12-20), because it skips kotlin-reflect's
 *    argument-mapping/convenience layers the positional path never needs.
 *
 * 2. **Fallback — kotlin-reflect `KFunction.call`** (javaConstructor == null).
 *    Triggers when the JVM signature does not match the Kotlin parameter
 *    list 1:1: (a) JVM arity != Kotlin parameter count — e.g. a value-class
 *    parameter appends a synthetic `DefaultConstructorMarker` parameter to
 *    the JVM constructor; (b) any vararg parameter — defensive only, since
 *    vararg constructors are rejected at resolution by
 *    [rejectVarargConstructor] (VarargTest documents why even the fallback
 *    could not support them). KFunction.call reports constructor-body and
 *    null-check failures directly; see below for the fast path's
 *    equivalent.
 *
 * Design rules both paths honor (the fast path and the fallback must be
 * behaviorally indistinguishable to callers):
 *
 * - Default-argument handling NEVER flows through either strategy here —
 *   both take fully-materialized positional arguments. Missing-column
 *   tolerance with defaults always goes to `callBy` (the caller's slow
 *   path), because only kotlin-reflect's callBy can substitute Kotlin
 *   default parameter values.
 * - `java.lang.reflect.InvocationTargetException` is unwrapped: KFunction.call
 *   surfaces constructor-body failures (e.g. an `init { require(...) }` that
 *   throws, or a Kotlin `Intrinsics` null check on a non-nullable parameter)
 *   as the ORIGINAL exception, while newInstance wraps the same failures in
 *   InvocationTargetException. Without the unwrap, the same bad row would
 *   produce a different exception type depending on which strategy the
 *   constructor resolved to, breaking the indistinguishability rule — and
 *   burying the real message under a wrapper stack.
 * - The null-into-non-nullable-argument check lives in the readers'
 *   `readChecked` (top-level ConstructorDecodeIterator) before the
 *   constructor is ever invoked; nested struct/sealed paths rely on the
 *   constructor's own Kotlin-generated intrinsics, whose failures this
 *   unwrap keeps visible with their original type and message.
 *
 * All of this is chosen ONCE per resolved constructor, never per row.
 *
 * THESIS COMPATIBILITY (2026-12-20): the thesis rejects Java reflection for
 * type/schema INFERENCE (generic erasure, no nullability metadata, no Kotlin
 * construct semantics). That boundary is honored here: every Kotlin-semantics
 * decision — KType resolution, parameter names, nullability, optional/default
 * detection, sealed/value-class handling — is made by kotlin-reflect at
 * resolution time. newInstance is used only for the final mechanical JVM
 * constructor call with a fully-materialized, already-type-checked argument
 * array, where no Kotlin metadata remains to be lost. The two genuine runtime
 * differences (InvocationTargetException wrapping, vararg ABI) are guarded:
 * unwrapped here, and varargs rejected at resolution.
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
                // The constructor itself threw (init block, Kotlin null-check
                // intrinsics, user require(...)). Unwrap so the caller sees
                // the ORIGINAL exception type and message, exactly as
                // KFunction.call would have reported it -- not a wrapper.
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
        // Pair/Triple's real constructor parameter names are first/second/
        // third, but the actual Arrow column names are _1/_2/_3 (matching
        // Scala's own tuple convention, confirmed from AgnosticEncoder.scala
        // -- the same mapping ArrowEncoder's top-level Pair/Triple branch
        // and ArrowSchemaBuilder's structChildren() already use). Without
        // this, top-level Pair/Triple decode would look for a column named
        // "first" that never exists.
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
            // Resolved once via the same kotlin-reflect KFunction (same
            // accessibility widening as above) -- JMH (2026-12-20) showed plain
            // java.lang.reflect.Constructor.newInstance ~1.2-1.5x faster than
            // KFunction.call for the positional path; callBy keeps
            // kotlin-reflect because only it substitutes Kotlin defaults.
            constructor.fastJavaConstructor(),
        )
    } as ResolvedConstructor<T>

/**
 * Dataset<Row> straight to a lazy [CloseableSequence]<T>, reading ArrowBatch
 * bytes directly off the wire and building each object via
 * `java.lang.reflect.Constructor.newInstance(*args)` on the fast path (plain
 * JVM reflection; JMH 2026-12-20 showed it ~1.2–1.5x cheaper than
 * kotlin-reflect's `KFunction.call`) and `callBy(argsMap)` on the
 * missing-with-default slow path (Kotlin defaults need kotlin-reflect's mask
 * machinery) — or, for a top-level
 * List/Set/Map/Array as T itself, reading the single "value" column
 * directly with no constructor call at all (there's no constructor to
 * call: the decoded row IS the reader's result, not something to wrap).
 *
 * Named to match Kotlin's own stdlib convention, not invented vocabulary:
 * "asX" is a lazy, cheap view (Iterable.asSequence(), Array.asList()),
 * "toX" is an eager, allocating conversion (Sequence.toList()). This is
 * genuinely an asX -- nothing is decoded until the caller iterates, and no
 * network traffic or allocator allocation happens before the first
 * hasNext(). Callers who want the whole result materialized use Kotlin's
 * own, already-known Sequence<T>.toList() directly: df.asSequence<T>().toList().
 *
 * **Resources.** The sequence holds an off-heap Arrow allocator and the
 * server stream; both are released when iteration runs to exhaustion. If you
 * stop early (`.take(n)`, `.first()`, an exception mid-iteration), wrap the
 * call in `use { }` so the resources are still released -- see
 * [CloseableSequence]. Each fresh iteration re-executes the query.
 */
inline fun <reified T : Any> Dataset<Row>.asSequence(): CloseableSequence<T> {
    val kType = kotlin.reflect.typeOf<T>()
    val kClass = kType.jvmErasure
    // Top-level List<T>/Set<T>/Map<K,V>/Array<T> as T itself -- a collection
    // type has no primary constructor to call (List/Map are interfaces);
    // the decoded row IS the single "value" column's content. Matches Spark's
    // own real "value" column convention, confirmed directly from
    // Encoder.scala's scaladoc.
    if (kClass.java.isArray || kClass.isSubclassOf(Collection::class) || kClass.isSubclassOf(Map::class)) {
        return CloseableSequence { SingleValueDecodeIterator(this, this.sparkSession(), kType) }
    }
    // Top-level sealed class: the flattened-union columns that
    // createDataFrame(listOf<Sealed>(...)) produces (union of leaf
    // properties + a non-nullable "_type" discriminator), dispatched
    // per row on the discriminator value.
    if (kClass.isSealed) {
        return CloseableSequence { SealedDecodeIterator(this, this.sparkSession(), kClass) }
    }
    val resolved = resolveConstructor<T>(kType)
    return CloseableSequence { ConstructorDecodeIterator(this, this.sparkSession(), resolved) }
}

/**
 * Decode path for a top-level List/Set/Map/Array as T itself: one column,
 * always named "value", no constructor call at all -- the reader's own
 * result IS the decoded row. No missing-column tolerance needed: a single
 * required column has no "optional" concept, same reasoning as Pair/Triple's
 * components.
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
        val parameters = resolved.parameters // materialized ONCE, never re-accessed via .parameters
        val paramNames = resolved.paramNames
        val numParams = parameters.size
        val availableColumns = root.schema.fields.map { it.name }.toSet()

        // Resolved ONCE per batch: for each parameter, first check whether
        // its column genuinely exists in THIS schema at all -- not just look
        // it up and hope. A null entry means "genuinely missing column,
        // parameter has a default value" -- schema drift between versions,
        // decoded fine as long as the Kotlin field declares a fallback. A
        // missing column with NO default fails right here, once per batch,
        // naming the column and what's actually present -- not a confusing
        // failure deep inside per-row decode.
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

        // Fast/slow path split (same as the pre-iterator design): every
        // fieldReaders[i] was resolved BY NAME (root.getVector(paramNames[i])),
        // so it always corresponds to constructor parameter i regardless of
        // the physical column order in the schema. When no column is missing
        // this batch (the common case), positional newInstance() is exactly as
        // name-resilient as callBy would have been, just without callBy's
        // per-row keyword-matching cost. Only a batch that genuinely has a
        // missing-with-default column needs callBy's map-based omission.
        // Fast path uses plain JVM reflection (Constructor.newInstance), not
        // kotlin-reflect's KFunction.call: JMH 2026-12-20 measured newInstance
        // ~1.2–1.5x faster for identical arguments; callBy stays on
        // kotlin-reflect because default-argument masks are a Kotlin-only
        // mechanism.
        val hasMissingOptionals = fieldReaders.any { it == null }

        return if (!hasMissingOptionals) {
            val positionalArgs = arrayOfNulls<Any?>(numParams)
            // Invocation strategy chosen ONCE per batch via constructorInvokerOf:
            // plain JVM Constructor.newInstance when the ABI matches, kotlin-reflect
            // KFunction.call otherwise (value-class synthetic-marker constructors,
            // vararg parameters — see fastJavaConstructor / constructorInvokerOf
            // for the full two-strategy design and behavioral guarantees).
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
                    // fieldReader == null: genuinely missing column, parameter
                    // confirmed optional above -- omitted on purpose so callBy
                    // substitutes the Kotlin default.
                }
                constructor.callBy(fallbackArgs)
            })
        }
    }

    /**
     * A null in a column backing a NON-nullable Kotlin parameter used to
     * reach constructor.call(null) and surface as an unclear reflection
     * error; checked here instead, naming the column, the row, and the
     * parameter. Value classes wrap this too (their backing type parameter
     * drives nullability).
     */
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
 * Top-level sealed class decode: reads the non-nullable "_type"
 * discriminator first, then constructs THAT row's leaf using only its own
 * constructor parameters, each resolved by column name (a column missing
 * from the data tolerates a Kotlin default via callBy, like the plain
 * constructor path; otherwise it fails naming the column and the leaf).
 * Mirrors SealedClassFieldValueReader's logic minus the struct wrapper.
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
                    // Plain JVM constructor for the positional fast path
                    // (JMH 2026-12-20: newInstance ~1.2–1.5x faster than
                    // KFunction.call); callBy slow path keeps kotlin-reflect
                    // for default-argument masks. fastJavaConstructor returns
                    // null for value-class or vararg leaf constructors, forcing
                    // the KFunction.call fallback -- see constructorInvokerOf
                    // for the full two-strategy design.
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
