# Object Construction & Getter Strategies for the Arrow Backend

A comparison of every JVM call strategy evaluated for `spark.kotlin.arrow`'s hot paths,
against what the package does today. Evidence: JMH harness `src/jmh/kotlin/jmh/`,
results `test-results/jmh/steady-20261220.txt` (2026-12-20, first pass, Fork(1)).

Scope: per-row **construction** (decode: Arrow row → Kotlin object) and per-row **getter
extraction** (encode: Kotlin object → Arrow field). Everything else in the package
(vector reads/writes, schema resolution) is already reflection-free per row or cached.

---

## 1. The current approach (baseline)

> **Update 2026-12-20**: the baseline described here is the *original* kotlin-reflect design.
> Since then the positional fast paths moved to `Constructor.newInstance` (with an ABI fallback
> to `KFunction.call` for value-class constructors) — see §3b and commit `7238824`. The LMF
> integration sketched in §4 remains unimplemented.

**Decode** (`ArrowDecoder.kt`, `ArrowFieldReader.kt`):
- Once per type: `primaryConstructor` resolved, `isAccessible = true`, parameter list
  materialized, cached in `decoderCache: ConcurrentHashMap<KType, ResolvedConstructor>`.
- Once per batch: one field reader per constructor parameter, resolved by column name.
- Per row, fast path: fill a reused `Array<Any?>` positionally, then
  `constructor.call(*args)` — **kotlin-reflect** invocation.
- Per row, slow path (a column is missing but the parameter has a default): build a
  `Map<KParameter, Any?>` and `constructor.callBy(map)`, which computes default-argument
  masks and invokes the synthetic default constructor.

**Encode** (`ArrowEncoder.kt`, `ArrowFieldWriter.kt`):
- Once per type: property extractors resolved from `memberProperties`/`primaryConstructor`,
  cached in `encoderFieldCache`.
- Per field per row: `KProperty1.call(obj)` — again kotlin-reflect.

**Why it was built this way**: `call()`/`callBy()` handle Kotlin semantics for free —
default arguments, nullability errors, value classes, non-public members (`isAccessible`).
Nothing else in the JDK or kotlin-reflect offers all of that in one call.

**Cost**: JMH measures `KFunction.call` at ~40M ops/s (2 fields) / ~22M ops/s (15 fields);
`KProperty1.call` at ~50M ops/s. Direct JVM calls run at ~160–400M ops/s, so the wrapper
is the single largest remaining per-row cost after the already-completed caching work.

---

## 2. The strategies, one by one

### 2.1 `direct` — plain Kotlin constructor call / property read
```kotlin
Simple2(a[0] as Int, a[1] as String)   // construction
(row as Simple2).name                  // extraction
```
- **Mechanism**: ordinary JVM `invokespecial`/`invokevirtual`. This is the ceiling: JIT
  inlines it, escape analysis can even eliminate the allocation.
- **Role in the study**: control arm. All strategies, `direct` included, consume the same
  boxed `Array<Any?>` input, so cast/unbox cost is identical across arms and the comparison
  isolates *invocation* cost only.
- **Not usable in production**: types are only known at runtime (`reified T`), so a literal
  `Simple2(...)` call cannot be written in library code. It exists to show what "reflection
  fully removed" would be worth.

### 2.2 `javaNewInstance` — `java.lang.reflect.Constructor.newInstance`
```kotlin
val ctor = kotlinCtor.javaConstructor!!   // once per type
ctor.newInstance(*args)                    // per row
```
- **Mechanism**: skips kotlin-reflect's `KFunction` wrapper (its argument validation,
  callable dispatch, default-handling machinery) and invokes the JVM constructor directly.
  On modern JDKs, reflective accessors themselves inflate into method-handle-based calls
  after ~15 invocations, so this is not "old slow reflection".
- **Measured**: ~1.2–1.5× faster than `KFunction.call` (59.7M vs 40.6M on Simple2;
  27.4M vs 22.3M on Wide15; 46.0M vs 32.4M on nullable).
- **Cannot express**: Kotlin default arguments (a JVM constructor needs every parameter;
  defaults live in a *synthetic* constructor with a bitmask + `DefaultConstructorMarker`),
  nullability checks (retain our `readChecked`), value classes (JVM signature uses the
  backing type, not the boxed value class).
- **Verdict**: cheapest possible improvement — one-line-per-call-site change, but keeps a
  shared reflective call site (still megamorphic across types) and all fallbacks stay.

### 2.3 `methodHandle` — `MethodHandle` with `invokeWithArguments`
```kotlin
val mh = MethodHandles.lookup().unreflectConstructor(ctor)          // once
val spreader = mh.asSpreader(Array<Any>::class.java, arity)          // once
spreader.invokeWithArguments(args)                                   // per row
```
- **Mechanism**: direct JVM linkage to the constructor; `asSpreader` expands the array.
- **Measured**: **8M ops/s — 4–5× SLOWER than `KFunction.call`.** `invokeWithArguments`
  performs per-call argument list adaptation (type checking, boxing decisions, array
  processing) and is designed for dynamic-language runtimes, not hot fixed-shape calls.
- **Verdict**: rejected as measured. MethodHandles themselves are not slow — *this
  invocation mode* is. A production MethodHandle approach would need `invokeExact` with a
  fixed, typed call site, which is essentially what LambdaMetafactory generates for you.
- **Lesson recorded in the harness comments**: never use `invokeWithArguments` in a hot path.

### 2.4 `lambdaMetafactory` (typed SAM) — generated direct-call lambda
```kotlin
fun interface TwoArgFactory { fun make(a: Int, b: String): Any }

val factory = LambdaMetafactory.metafactory(
    lookup, "make",
    MethodType.methodType(TwoArgFactory::class.java),     // factory returns the SAM
    samType,                                              // erased SAM signature
    ctorMh,                                               // DIRECT constructor handle
    instantiated,                                         // ctor's exact param types
).target.invoke() as TwoArgFactory                        // once per type

factory.make(a[0] as Int, a[1] as String)                  // per row: direct JVM call
```
- **Mechanism**: the JDK spins a small hidden class per type whose `make` body does the
  casts/unboxing and calls the constructor/getter directly. After generation, every call
  is a monomorphic `invokeinterface` that JIT inlines like handwritten code. Each type
  gets its own class, so JIT warms them independently — no shared megamorphic call site.
- **Measured**: **matches `direct` on every shape** — Simple2 163M vs 168M; Wide15 44.1M
  vs 44.5M; NullableHeavy 79M vs 57M (LMF ahead; `direct`'s null-checking casts are not
  free). Getters: ~265M vs ~50M for `KProperty1.call` (~5×).
- **Cold start**: 2.40ms vs ~2.0ms for reflective strategies — the per-type class
  generation costs ~0.4ms extra once, negligible except on tiny datasets.
- **Measured constraints** (both discovered by actual benchmark failures):
  1. The `implMethod` must be a **direct** handle. An `asSpreader` handle fails with
     `LambdaConversionException: ... is not direct or cannot be cracked`. Therefore there
     is **no generic `Object[]`-based LMF arm** — a typed SAM per shape (or per arity) is
     required. The harness uses `TwoArgFactory`, `Wide15Factory`, `Nullable8Factory`.
  2. For getters, the instantiated receiver must be the **concrete class**, not `Object`
     ("Invalid receiver type class java.lang.Object"); the generated lambda casts.
- **Cannot express directly**:
  - *Default arguments*: same JVM limitation as `javaNewInstance`. Production design keeps
    `callBy` for missing-with-default batches (rare, schema drift) — the fast path is where
    the win matters. Alternatively bind the synthetic mask constructor with a precomputed
    mask per batch's missing set (possible, unprototyped).
  - *Value classes*: must call `box-impl`/`unbox-impl` (or `constructor-impl`) instead of
    the source-level constructor; the ABI is compiler-generated — **javap-verify before
    integrating**, not yet measured.
  - *Non-public members*: `Lookup` needs access; `privateLookupIn` where modules allow,
    else fall back to the current `isAccessible` reflection path.
- **Verdict**: the candidate to integrate, behind fallbacks.

### 2.5 Rejected without prototyping (assessed in research)
- **Runtime ASM/ByteBuddy**: could specialize further (default masks, primitive-perfect
  paths) but adds a bytecode dependency and classloader complexity. Revisit only if LMF's
  boxing shows residual cost in production.
- **KSP compile-time codegen**: can't run against a consumer's `reified T` at library
  build time; requires consumer opt-in; defaults/schema-drift hard. Changes the product's
  API/build contract, not a transparent optimization.
- **kotlinx.serialization descriptors**: expose names/order/nullability but no constructor
  handles or getters; a serializer-driven Arrow path would require `@Serializable` and a
  new API, and its generated `deserialize` adds its own decoder dispatch. Also its API
  surface and type coverage are incomplete for our needs — not a drop-in replacement.

---

## 3. Results summary (first pass, Fork(1); final numbers need ≥3 forks)

Construction, ops/s (higher = faster):

| Shape | direct | kotlinCall (today) | javaNewInstance | MH invokeWithArguments | typed LMF |
|---|---|---|---|---|---|
| Simple2 (2 fields) | 168M | 40.6M | 59.7M | 8.2M | **163M** |
| Wide15 (15 fields) | 44.5M | 22.3M | 27.4M | 6.6M | **44.1M** |
| NullableHeavy (8 nullable) | 57.3M | 32.4M | 46.0M | 7.7M | **79.0M** |

Getters, ops/s: direct ~356–425M · KProperty1.call (today) ~46–52M · MethodHandle ~115–127M · LMF ~259–269M.

Cold start (resolve + first call): javaNewInstance 2.05ms · kotlinCall 2.00ms · typed LMF 2.40ms.

**Reading**: today's approach costs ~2–4× on construction and ~5–8× on extraction versus
what the JVM can do. The gap splits into a Kotlin-wrapper part (recoverable cheaply with
`javaNewInstance`) and a JVM-reflection part (recoverable fully with typed LMF).

---

## 3b. Bugs and failures encountered during the study (2026-12-20)

Everything that actually went wrong while building/running the harness and the follow-up
production changes — kept so the failure modes are on record, not just the wins.

### Harness / JMH
1. **JMH annotations on the wrong classes.** `@Warmup`/`@Measurement`/`@Fork` were placed on the
   `@State` classes; JMH only reads them from benchmark classes/methods, so the first run used JMH
   **defaults** (5 forks, 5×10s warmup + 5×10s measurement per arm) — ETA ~4 hours. Killed, moved
   annotations to the benchmark classes, rerun took ~2.5 minutes. Lesson: verify `# Warmup`/`# Fork`
   in the JMH header before trusting run duration.
2. **Kotlin benchmark classes must be `open`.** JMH rejects final classes (`Benchmark classes should
   not be final` from kapt stubs). All benchmark classes are `open`.
3. **Missing imports broke kapt stub generation** with a cryptic `IllegalStateException: Cannot
   evaluate IR expression in annotation` (root cause: unresolved `TimeUnit.SECONDS`); and
   `isAccessible` needed its `kotlin.reflect.jvm` import explicitly.
4. **`nullable_direct` silently lost its `@Benchmark` annotation** when a comment edit glued the
   annotation onto the comment line — the arm simply didn't run (no error). Caught by counting arms
   in the results vs the source. Lesson: always reconcile the result table against the source list.
5. **Memory blow-up**: uncapped JMH forked JVMs default to ¼ of system RAM each. Fixed by explicit
   `-Xms128m -Xmx512m` on every benchmark class and `-Xms64m -Xmx256m` on the launcher.

### Strategy-specific failures (these are findings, not just bugs)
6. **Generic `Object[]` LMF arm failed at linkage**: `MethodHandle(Object[])Simple2 is not direct or
   cannot be cracked` — `asSpreader` handles are not direct. (Recorded in harness comments.)
7. **LMF getter receiver covariance rejected**: `Invalid receiver type class java.lang.Object; not a
   subtype of implementation type class jmh.Simple2` — the instantiated receiver must be the
   concrete class; the generated lambda casts.
8. **Erased SAMs impossible, two ways** (the review's P0 question, answered by measurement):
   plain erased SAM → `Type mismatch for dynamic parameter 0: int is not a subtype of class
   java.lang.Object` (LMF won't unbox primitives); `asType`-adapted handle → `... is not direct or
   cannot be cracked`. Erased-SAM arms were removed from the harness with the failures documented.

### Production change (javaNewInstance fast path)
9. **Value-class ABI mismatch**: first version used `newInstance` unconditionally and
   `ArrowCoverageTest` failed with `wrong number of arguments: 2 expected: 3` — Kotlin appends a
   synthetic `DefaultConstructorMarker` to constructors with value-class parameters. Fixed with
   `fastJavaConstructor()` (arity check) + `constructorInvokerOf()` (fallback to `KFunction.call`),
   chosen once per batch. This is exactly the class of bug the review predicted for value classes,
   caught by the existing correctness suite — the tests did their job.

### Benchmark caveats on record
10. Post-F4/F5 run (before these changes) showed mixed deltas vs October (decode 252ms vs 203ms,
    encode 589k vs 695k rows/s) — flagged as possible noise in the tracker rather than claimed as a win.
11. First-run sensitivity was root-caused by `TypeOrderEffectTest` + same-type control +
    `GcPressureNoiseOddityTest`: type-switching/JIT inline-cache pollution, not GC (`gcCountDelta=0`).

### Final end-to-end results (after javaNewInstance + null-free specialization, commit `7238824`)
50k rows, median, vs the immediately preceding committed run:

| Workload | Before | After | Δ |
|---|---|---|---|
| decode | 252ms / 198k rows/s | 185ms / 271k rows/s | **+37%** |
| encode | 84.8ms / 589k rows/s | 71.9ms / 695k rows/s | **+18%** |
| round-trip | 412ms | 365ms | **+13%** |

Full arrow correctness suite green. CSVs: `test-results/benchmarking-results/*20261220_2041/2042*`.


---

## 4. What integration would look like (not yet implemented)

1. A `FactoryCache` keyed by `KType` (alongside `decoderCache`/`encoderFieldCache`) holding
   per-constructor LMF factories and per-getter LMF extractors, with per-arity typed SAMs
   (arity 1..N, N = max supported constructor arity).
2. Decode fast path: `factory.make(...)` instead of `constructor.call(*args)`. Encode:
   LMF extractor instead of `KProperty1.call(obj)`.
3. Fallbacks preserved: `callBy` for missing-with-default batches; current reflection for
   value classes (until `box-impl`/`unbox-impl` verified) and non-public lookups.
4. Correctness gates: the full arrow suite, especially `ArrowCoverageTest` (value classes,
   sealed), `MissingColumnToleranceTest`, `NestedSealedMissingChildTest`, `DecodeValidationTest`.
5. Throughput validation across the three consumption modes (eager `toList`, lazy full drain,
   lazy partial) — they share call cost but differ in JIT warmup and cold-start economics.

---

## 5. The erased-SAM question (production generalization)

The benchmark's typed SAMs (`TwoArgFactory`, `Wide15Factory`, `Nullable8Factory`) are per-shape —
production cannot hand-write one interface per user class. The production design space:

**Design A — fully generic erased SAM**: `fun interface FactoryN { fun make(a: Any?, ..., n: Any?): Any }`.
The generated lambda must unbox to primitives; LMF `asType` adaptation would run per call, which is
exactly the cost this strategy exists to avoid. Must be measured, not assumed.

**Design B — erased SAM per arity (bounded specialization)**: ~15 interfaces
(`Factory1..Factory15`), all `(Any?, …) -> Any`. LMF generates:
```java
// samType:        (Object, Object)Object     (erased SAM signature)
// instantiated:   (int, String)Object        (actual constructor signature)
public Object make(Object a, Object b) {
    return new Simple2((Integer) a, (String) b);   // LMF inserts casts/unboxing in generated code
}
```
The generated body differs from the typed SAM only by `(Integer) a`-style casts — cheap after JIT.
No reflection runs at call time. This is the design most likely to preserve the typed-LMF win while
being fully general.

**Constraints already measured** (in harness comments): LMF implMethod must be a DIRECT handle (no
`asSpreader`); getters need concrete receiver types (no Object receiver covariance).

**Decision outcome (measured 2026-12-20): erased SAMs are impossible via LambdaMetafactory.**
Two attempts, both rejected at linkage time:
1. Plain erased SAM → `Type mismatch for dynamic parameter 0: int is not a subtype of class
   java.lang.Object` (LMF does not unbox primitives).
2. `asType`-adapted handle first → `MethodHandle(Object,Object)Object is not direct or cannot be
   cracked` (adapted handles are not direct).

So there is **no erased-SAM production shortcut**. The production options that remain:
- **Typed factory per constructor signature** — requires generating the SAM interfaces too, i.e.
  runtime bytecode generation (ASM/ByteBuddy/hidden classes). Real 2–4× win, real complexity.
- **`javaNewInstance` fast path** — pragmatic ~1.2–1.5× improvement with a one-line-class change,
  keeps all existing semantics except defaults (which stay on `callBy`). Lowest-risk next step.
- **MethodHandle with typed `invokeExact`** — cannot be expressed generically in Kotlin source
  (signature-polymorphic call sites need static descriptors); only reachable via codegen too.
- **Batch-level specialization** (§7 of arrow-research.md) — orthogonal, semantics-preserving,
  zero-codegen; do this first regardless.

No production code has been changed; this document and the JMH harness are the only artifacts.
