package jmh

import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.Warmup
import java.lang.invoke.LambdaMetafactory
import java.util.concurrent.TimeUnit
import java.lang.invoke.MethodHandle
import java.lang.invoke.MethodHandles
import java.lang.invoke.MethodType
import java.lang.reflect.Constructor
import kotlin.reflect.KFunction
import kotlin.reflect.KProperty1
import kotlin.reflect.full.primaryConstructor
import kotlin.reflect.jvm.isAccessible
import kotlin.reflect.jvm.javaConstructor
import kotlin.reflect.jvm.javaGetter

/**
 * Shapes under test — defined once here, never reused from production/test code.
 *
 * RQ-REFLECT: quantify per-row reflective construction/extraction cost vs direct
 * JVM call strategies, to decide whether reflection can leave spark.kotlin.arrow hot paths.
 *
 * NOTE: first-pass params are @Warmup(iterations=2, time=1) @Measurement(iterations=3, time=1)
 * @Fork(1); final numbers need Forks >= 3. Run with -prof gc for per-op allocation cost, e.g.:
 *   ./gradlew jmhRun -PjmhArgs="jmh\.ConstructionBench\.kotlinCall -prof gc"
 */

// Row ring buffer: prebuilt rows + a per-state rolling index, so every op uses different
// data and JIT cannot constant-fold; Blackhole also consumes the index.
internal const val ROW_COUNT = 4096
internal const val ROW_MASK = ROW_COUNT - 1

data class Simple2(val id: Int, val name: String)

data class Wide15(
    val f1: Int, val f2: String, val f3: Double, val f4: Boolean,
    val f5: Int, val f6: String, val f7: Double, val f8: Boolean,
    val f9: Int, val f10: String, val f11: Double, val f12: Boolean,
    val f13: Int, val f14: String, val f15: Double,
)

data class NullableHeavy(
    val n1: Int?, val s1: String?, val d1: Double?, val b1: Boolean?,
    val n2: Int?, val s2: String?, val d2: Double?, val b2: Boolean?,
)

fun interface TwoArgFactory {
    fun make(a: Int, b: String): Any
}

fun interface Wide15Factory {
    fun make(
        a1: Int, a2: String, a3: Double, a4: Boolean,
        a5: Int, a6: String, a7: Double, a8: Boolean,
        a9: Int, a10: String, a11: Double, a12: Boolean,
        a13: Int, a14: String, a15: Double,
    ): Any
}

fun interface Nullable8Factory {
    fun make(
        a1: Int?, a2: String?, a3: Double?, a4: Boolean?,
        a5: Int?, a6: String?, a7: Double?, a8: Boolean?,
    ): Any
}


/** LMF getter SAM: instantiates as (Any) -> Any? over the real property getter handle. */
fun interface ValueGetter {
    fun get(target: Any): Any?
}

private fun makeArgs(i: Int, arity: Int): Array<Any?> = arrayOfNulls<Any?>(arity).also { a ->
    for (j in 0 until arity) {
        when (j % 4) {
            0 -> a[j] = i + j
            1 -> a[j] = "row-$i-$j"
            2 -> a[j] = (i + j) * 0.5
            else -> a[j] = (i + j) % 2 == 0
        }
    }
}

private fun makeRow(i: Int, arity: Int): Any = when (arity) {
    2 -> Simple2(i, "row-$i-1")
    15 -> Wide15(i, "row-$i-2", i * 0.5, i % 2 == 0, i + 5, "row-$i-6", i * 0.75, i % 2 == 1,
        i + 9, "row-$i-10", i * 1.25, i % 2 == 0, i + 13, "row-$i-14", i * 1.5)
    else -> // 8: half nullable, nulls alternate across rows (per-field offsets)
        NullableHeavy(
            if (i % 2 == 0) i else null,
            if (i % 2 == 1) "row-$i-2" else null,
            if (i % 2 == 0) i * 0.5 else null,
            if (i % 2 == 1) true else null,
            if ((i + 1) % 2 == 0) i + 5 else null,
            if ((i + 1) % 2 == 1) "row-$i-6" else null,
            if ((i + 1) % 2 == 0) i * 0.75 else null,
            if ((i + 1) % 2 == 1) false else null,
        )
}

/**
 * All strategies for one shape, resolved once at construction time (called from @Setup
 * equivalents — the @State class field initializer runs before warmup).
 *
 * `args` rows are boxed Object arrays — mirroring the representation production row
 * decoding would hand to spark.kotlin.arrow, so every strategy (incl. `direct`) pays
 * the same unbox/cast cost and the comparison is fair.
 */
open class Strategies(
    arity: Int,
    klass: Class<*>,
) {
    var idx: Int = 0

    val args: List<Array<Any?>> = List(ROW_COUNT) { i -> makeArgs(i, arity) }
    val rows: List<Any> = List(ROW_COUNT) { i -> makeRow(i, arity) }

    // Construction strategies -------------------------------------------------
    @Suppress("UNCHECKED_CAST")
    val kotlinCtor: KFunction<Any> =
        (klass.kotlin.primaryConstructor as KFunction<Any>).apply { isAccessible = true }
    val javaCtor: Constructor<*> = requireNotNull(kotlinCtor.javaConstructor) { "no java constructor" }
    val ctorMh: MethodHandle = MethodHandles.lookup().unreflectConstructor(javaCtor)
    val ctorSpreader: MethodHandle = ctorMh.asSpreader(Array<Any>::class.java, ctorMh.type().parameterCount())

    /**
     * Typed LambdaMetafactory factory: the generated lambda casts/unboxes args
     * and invokes the constructor DIRECTLY. The implMethod must be a direct
     * handle — an `asSpreader` handle fails with "not direct or cannot be
     * cracked" (measured, 2026-12-20), which is why there is no generic
     * Object[]-based LMF arm: typed SAMs per shape are the only LMF option.
     */
    @Suppress("UNCHECKED_CAST")
    private fun <T : Any> lmfFactory(samClass: Class<T>): T {
        val lookup = MethodHandles.lookup()
        val samMethod = samClass.methods.single { it.name == "make" }
        val samType = MethodType.methodType(samMethod.returnType, samMethod.parameterTypes)
        val instantiated = MethodType.methodType(Any::class.java, ctorMh.type().parameterArray())
        return LambdaMetafactory.metafactory(
            lookup,
            "make",
            MethodType.methodType(samClass),
            samType,
            ctorMh, // direct constructor handle
            instantiated, // ctor's exact param types: casts/unboxing happen in generated code
        ).target.invoke() as T
    }

    val typedFactory: TwoArgFactory by lazy { lmfFactory(TwoArgFactory::class.java) }
    val wideFactory: Wide15Factory by lazy { lmfFactory(Wide15Factory::class.java) }
    val nullableFactory: Nullable8Factory by lazy { lmfFactory(Nullable8Factory::class.java) }

    // Getter strategies --------------------------------------------------------
    @Suppress("UNCHECKED_CAST")
    val getterProp: KProperty1<Any, Any?> = pickGetter(arity) as KProperty1<Any, Any?>
    val getterMh: MethodHandle by lazy { MethodHandles.lookup().unreflect(requireNotNull(getterProp.javaGetter)) }

    val valueGetter: ValueGetter by lazy {
        val lookup = MethodHandles.lookup()
        val samType = MethodType.methodType(Any::class.java, Any::class.java)
        LambdaMetafactory.metafactory(
            lookup,
            "get",
            MethodType.methodType(ValueGetter::class.java),
            samType,
            getterMh, // (Shape) -> FieldType
            // Receiver covariance is NOT adapted by LMF ("Invalid receiver type
            // class java.lang.Object" — measured 2026-12-20): the instantiated
            // receiver must be the concrete shape class; the generated lambda
            // does the cast itself.
            MethodType.methodType(Any::class.java, rows[0].javaClass),
        ).target.invoke() as ValueGetter
    }

    private fun pickGetter(arity: Int): KProperty1<*, *> = when (arity) {
        2 -> Simple2::name
        15 -> Wide15::f8
        else -> NullableHeavy::s1
    }

    fun nextArgs(): Array<Any?> {
        idx = (idx + 1) and ROW_MASK
        return args[idx]
    }

    fun nextRow(): Any {
        idx = (idx + 1) and ROW_MASK
        return rows[idx]
    }
}

// One @State class per shape; annotations live on each class directly (annotation
// inheritance is not relied on).
@State(Scope.Benchmark)
open class Simple2Bench {
    val s = Strategies(2, Simple2::class.java)
}

@State(Scope.Benchmark)
open class Wide15Bench {
    val s = Strategies(15, Wide15::class.java)
}

@State(Scope.Benchmark)
open class NullableHeavyBench {
    val s = Strategies(8, NullableHeavy::class.java)
}
