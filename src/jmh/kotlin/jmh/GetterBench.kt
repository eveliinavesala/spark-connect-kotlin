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
 * Getter-extraction strategies × shapes. Rows are prebuilt real instances;
 * `direct` reads the same property the reflective strategies resolve.
 */
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@Fork(1, jvmArgs = ["-Xms128m", "-Xmx512m"])
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
open class GetterBench {
    @Benchmark
    fun simple2_direct(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume((s.nextRow() as Simple2).name)
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_kotlinPropertyCall(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.getterProp.call(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_methodHandle(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.getterMh.invoke(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun simple2_lambdaMetafactory(bh: Blackhole, bench: Simple2Bench) {
        val s = bench.s
        bh.consume(s.valueGetter.get(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_direct(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume((s.nextRow() as Wide15).f8)
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_kotlinPropertyCall(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.getterProp.call(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_methodHandle(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.getterMh.invoke(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun wide15_lambdaMetafactory(bh: Blackhole, bench: Wide15Bench) {
        val s = bench.s
        bh.consume(s.valueGetter.get(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_direct(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume((s.nextRow() as NullableHeavy).s1)
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_kotlinPropertyCall(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.getterProp.call(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_methodHandle(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.getterMh.invoke(s.nextRow()))
        bh.consume(s.idx)
    }

    @Benchmark
    fun nullable_lambdaMetafactory(bh: Blackhole, bench: NullableHeavyBench) {
        val s = bench.s
        bh.consume(s.valueGetter.get(s.nextRow()))
        bh.consume(s.idx)
    }
}
