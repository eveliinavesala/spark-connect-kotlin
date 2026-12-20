package jmh

import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.Warmup
import org.openjdk.jmh.infra.Blackhole
import java.util.concurrent.TimeUnit

/**
 * Cold-start cost: resolve + first call, measured as single-shot time with
 * fresh reflection objects per invocation. JMH forks per iteration in
 * single-shot mode, so early iterations approximate a genuinely cold JVM.
 * Kept small on purpose (Simple2 only) — this is a resolution-cost probe,
 * not a throughput benchmark.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 1)
@Measurement(iterations = 5)
@Fork(3, jvmArgs = ["-Xms128m", "-Xmx512m"])
open class ColdBench {
    @Benchmark
    fun cold_kotlinCall(bh: Blackhole) {
        val s = Strategies(2, Simple2::class.java)
        bh.consume(s.kotlinCtor.call(1, "x"))
    }

    @Benchmark
    fun cold_javaNewInstance(bh: Blackhole) {
        val s = Strategies(2, Simple2::class.java)
        bh.consume(s.javaCtor.newInstance(1, "x"))
    }

    @Benchmark
    fun cold_lambdaMetafactoryTyped(bh: Blackhole) {
        val s = Strategies(2, Simple2::class.java)
        bh.consume(s.typedFactory.make(1, "x"))
    }

}
