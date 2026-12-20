package jmh

import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Warmup
import java.util.concurrent.TimeUnit
import org.openjdk.jmh.infra.Blackhole

/**
 * Construction strategies × shapes. Every strategy consumes the same boxed
 * argument arrays (production's decode representation), including `direct`,
 * so unboxing/casting cost is identical across arms.
 */
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1, jvmArgs = ["-Xms128m", "-Xmx512m"])
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
open class ConstructionBench {
    // Simple2 ---------------------------------------------------------------
    @Benchmark
    fun simple2_direct(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(Simple2(a[0] as Int, a[1] as String))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_kotlinCall(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.kotlinCtor.call(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_javaNewInstance(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.javaCtor.newInstance(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_methodHandle(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.ctorSpreader.invokeWithArguments(s.nextArgs() as Any))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_lambdaMetafactoryTyped(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(s.typedFactory.make(a[0] as Int, a[1] as String))
        bh.consume(s.idx)
    }

    // Wide15 ----------------------------------------------------------------
    @Benchmark
    fun wide15_direct(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(
            Wide15(
                a[0] as Int, a[1] as String, a[2] as Double, a[3] as Boolean,
                a[4] as Int, a[5] as String, a[6] as Double, a[7] as Boolean,
                a[8] as Int, a[9] as String, a[10] as Double, a[11] as Boolean,
                a[12] as Int, a[13] as String, a[14] as Double,
            ),
        )
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_kotlinCall(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.kotlinCtor.call(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_javaNewInstance(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.javaCtor.newInstance(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_methodHandle(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.ctorSpreader.invokeWithArguments(s.nextArgs() as Any))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_lambdaMetafactoryTyped(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(
            s.wideFactory.make(
                a[0] as Int, a[1] as String, a[2] as Double, a[3] as Boolean,
                a[4] as Int, a[5] as String, a[6] as Double, a[7] as Boolean,
                a[8] as Int, a[9] as String, a[10] as Double, a[11] as Boolean,
                a[12] as Int, a[13] as String, a[14] as Double,
            ),
        )
        bh.consume(s.idx)
    }

    // NullableHeavy -----------------------------------------------------------
    @Benchmark
    fun nullable_direct(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(
            NullableHeavy(
                a[0] as Int?, a[1] as String?, a[2] as Double?, a[3] as Boolean?,
                a[4] as Int?, a[5] as String?, a[6] as Double?, a[7] as Boolean?,
            ),
        )
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_kotlinCall(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.kotlinCtor.call(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_javaNewInstance(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.javaCtor.newInstance(*s.nextArgs()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_methodHandle(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.ctorSpreader.invokeWithArguments(s.nextArgs() as Any))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_lambdaMetafactoryTyped(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        val a = s.nextArgs()
        bh.consume(
            s.nullableFactory.make(
                a[0] as Int?, a[1] as String?, a[2] as Double?, a[3] as Boolean?,
                a[4] as Int?, a[5] as String?, a[6] as Double?, a[7] as Boolean?,
            ),
        )
        bh.consume(s.idx)
    }
}

// Erased-SAM arms were REMOVED after two measured failures (2026-12-20):
//   1. plain erased SAM: "Type mismatch for dynamic parameter 0: int is not a
//      subtype of class java.lang.Object" — LMF does not unbox primitives.
//   2. asType-adapted handle: "MethodHandle(Object,Object)Object is not direct
//      or cannot be cracked" — adapted handles are not direct either.
// Conclusion: erased (Any?...) SAMs cannot be built with LambdaMetafactory at
// all. Production generalization requires typed factories (codegen) or a
// different strategy. See arrow-research.md RQ-REFLECT findings.