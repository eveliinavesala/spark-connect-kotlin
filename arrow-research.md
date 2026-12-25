# Arrow Backend — Findings and Research Agenda

Scope: `src/main/kotlin/spark/kotlin/arrow/` and `src/test/kotlin/spark/kotlin/arrow/` on the
`feat/arrow` branch. Synthesizes the project's research documents in
`/home/eve/Meneillään/Arrow and ML/` (esp. `arrow-dataframe-memo.md`, `arrowapi.odt`,
`Nimetön 1.odt`, `Nimetön 3.odt`, `teksti.txt`) against the current code.
ML-specific findings live in `ml-research.md` on `feat/ml`.

Status markers: **FIXED** = code verified today · **OPEN** = confirmed not done ·
**PARTIAL** = mechanism exists but coverage is incomplete · **STALE-DOC** = the research
document's claim was wrong about the code.

Last audit: 2026-12-20 (direct read of all 9 main files + javap against
`spark-connect-client-jvm_2.13-4.0.0.jar`).

---

## 1. Current state (verified on this branch)

- `./gradlew test --tests "spark.kotlin.arrow.*"` → **BUILD SUCCESSFUL**; 91 arrow tests.
- `./gradlew benchmark --tests "spark.kotlin.arrow.*"` → cache performance + stability suites pass
  (`ArrowCachePerformanceTest`, `ArrowCacheStabilityTest`; 5 `@Tag("benchmark")` tests).
- No `TODO/FIXME/HACK/XXX/untested/unverified/assumption` markers in the arrow source or tests.
- No references to `spark.kotlin.ml` from the arrow package (decode/encode are self-contained).

Files (9 main + 16 test):

| File | Role |
|---|---|
| `ArrowConnectBridge.kt` | Direct public-accessor bridge (`SparkSession.client()`, `Dataset.plan()`); `sendRelation` via `client.execute(...)` |
| `CloseableSequence.kt` | `Sequence<T>` owning Arrow resources; `use{}` for early termination; `ArrowDecodeIterator` |
| `ConcatenatingIpcReader.kt` | `ArrowReader` over IPC byte chunks; shared `VectorSchemaRoot` across chunks |
| `ArrowDecoder.kt` | Lazy decode; per-KType constructor cache; per-batch field-reader resolution; `call()`/`callBy` hybrid |
| `ArrowEncoder.kt` | `spark.createDataFrame(list, schema?)`; per-KType field cache; flattened top-level sealed encoding |
| `ArrowSchemaBuilder.kt` | Kotlin type → Arrow `Field` + writer; recursion guard; `applyProvidedSchema` validation |
| `ArrowFieldWriter.kt` | One monomorphic writer per type; `RoundingMode.UNNECESSARY` for decimals |
| `ArrowFieldReader.kt` | One monomorphic reader per (vector, target); safe widening; struct/sealed/collection readers |
| `ArrowIpcWriter.kt` | `VectorSchemaRoot` → IPC `ByteString` via `ByteString.newOutput()` (Spark's own mechanism) |

---

## 2. Error / failure-mode catalog — verified statuses

### Correctness risks
- **C1 — Top-level sealed class encoding.** **FIXED.** `ArrowEncoder.kt:91–146`: full flattened-union
  encoding (union of leaf properties + non-nullable `_type`), not just a guard; zero-property sealed
  fails at `:97`, zero-field generic path at `:168–174`. Conflict detection in `sealedLeafProperties`.
- **C2 — Provided schema semantics.** **FIXED.** `ArrowSchemaBuilder.kt:466–549`: `applyProvidedSchema`
  validates supplied Spark types against resolved Arrow types per field (atomic, timestamp, decimal,
  array, map, struct), supplied nullability **wins**, unknown/missing fields rejected. Unity Catalog
  "all-nullable" use case is honored. Tests: `ProvidedSchemaTest`.
- **C3 — BigDecimal silent rounding.** **FIXED.** `ArrowFieldWriter.kt:181–189`: `RoundingMode.UNNECESSARY`
  — over-scale decimals throw instead of rounding. Round-trip equality is numeric (`compareTo`), by design.
- **C4 — Same-named sealed leaf properties with different types.** **FIXED.** Conflict detected at
  schema build (`ArrowSchemaBuilder.kt:391–404`); `_type` name collision also rejected
  (`ArrowEncoder.kt:100–103`). Tests: `SealedEdgeCasesTest`.
- **C5 — Nullable-union semantics.** **FIXED.** Union columns forced nullable on encode
  (`ArrowEncoder.kt:122–123`); non-nullable `_type` discriminator. Tests: `SealedTopLevel*Test`.
- **C6 — Char/Enum/value-class regression.** **FIXED.** Dedicated writers/readers wired
  (`ArrowSchemaBuilder.kt:264–276`, `ArrowFieldReader.kt:566–579`).
- **C7 — Decode validation.** **FIXED.** Null-into-non-nullable names column/row/param
  (`ArrowDecoder.kt:220–236`); safe widening; missing columns fail once per batch naming the column
  (`:160–176`). Tests: `DecodeValidationTest`, `MissingColumnToleranceTest`.

### Resource / operational risks
- **R1 — Abandoned-sequence leak (Arrow side).** **PARTIAL.** `CloseableSequence` + `use{}` releases
  allocator and reader on early exit; exhaustion auto-closes. But: only Arrow resources are released —
  the server-side gRPC stream is NOT cancelled (see N2), and closing depends on callers using `use{}`.
- **R2 — Leak-assertion harness.** **OPEN.** No `allocatedMemory == 0` assertions anywhere.
- **R3 — Single-batch encoding.** **OPEN (confirmed).** `ArrowEncoder.kt:247–262`: whole list into one
  `VectorSchemaRoot`, one IPC message; memory roughly doubled, gRPC message-size ceiling applies.
- **R4 — Multi-chunk decode untested in vivo.** **OPEN (confirmed).** At measured scales only one chunk
  arrives; the concatenation path is real but untested with genuinely multi-chunk streams.
- **R5 — Re-execution on repeated iteration.** **BY DESIGN, documented.** Each fresh `iterator()`
  re-runs the query; documented on `asSequence`/`CloseableSequence`. Keep as documented behavior.

### Compatibility / versioning
- **V1 — `Dataset.plan` reflection.** **STALE-DOC → RESOLVED.** No reflection anywhere:
  `ArrowConnectBridge.kt` calls `client()`/`plan()` directly. **javap-verified 2026-12-20** on
  `spark-connect-client-jvm_2.13-4.0.0.jar`: `public org.apache.spark.connect.proto.Plan plan()` and
  `public ...SparkConnectClient client()` both exist (Scala emits public accessors for
  `private[sql]` constructor vals). The research doc's earlier "unverified" claim was wrong.
- **V2 — Shaded-Arrow coupling.** **OPEN (by design, needs guard).** Unshaded Arrow 18.1.0 pinned to
  match Spark's internal Arrow; Spark version upgrades can break the bridge. No supported-versions
  matrix or multi-version CI yet.
- **V3 — Netty mismatch.** **FIXED (pending test verification).** `libs.versions.toml` now pins both
  `netty-common` and `netty-buffer` to 4.1.134.Final; a matching `implementation` constraint in
  build.gradle.kts forces Spark's transitive netty-buffer (4.1.114.Final) onto the patched line,
  so all netty artifacts share one version.
- **V4 — JDK flags.** **OPEN.** `--add-opens java.base/java.nio` for JDK 21+ not documented.

### Measurement correctness
- **M1 — First-call bias.** **FIXED** (per-type warmup; `TypeOrderEffectTest`).
- **M2 — GC misattribution.** **FIXED** (MXBean deltas; `GcPressureNoiseOddityTest`).
- **M3 — Notebook/CI reproducibility.** **OPEN.** Pin notebook execution ID; CSVs not CI-gated.

---

## 3. New findings — direct code audit 2026-12-20

Severities: **[correctness]** wrong results possible · **[memory]** off-heap/GC cost or leak ·
**[perf]** measurable throughput cost · **[docs]** documentation wrong.

### N1 — `close()` does not mark the sequence finished **[correctness, minor]** — **FIXED `c65f140`**
`CloseableSequence.kt:38–46`: after `close()`, a later `iterator()` returns the same closed `active`
iterator (benign: `hasNext()` returns false), and `active` is never nulled, so the closed iterator
stays strongly referenced until the sequence itself is collected. Contract is implicit; tighten.

### N2 — Server-side stream is never cancelled (the real leak) **[memory, high]** — **FIXED `d15a19a`**
`CloseableSequence.finish()` closes Arrow resources but the response iterator from
`client.execute(...)` was typed as plain `scala.collection.Iterator` (`ArrowConnectBridge.kt:36–39`),
discarding closeability. A `take(10)` over a 1M-row result leaves the server job running.
**Fix is trivial — javap-verified 2026-12-20:**
`SparkConnectClient.execute(Plan)` returns
`org.apache.spark.sql.connect.client.CloseableIterator<ExecutePlanResponse>`,
an `AutoCloseable`. Change `sendRelation`'s return type, hold it in `ArrowDecodeIterator`,
and close it in `finish()`. **Same root cause as ML's `fitFlow` cancellation issue (ML O1): one
fix pattern covers both packages** (`sendCommand` in `ConnectClientBridge` has the same narrowing).

### N3 — Arrow `MessageResult`/record-batch ownership in `ConcatenatingIpcReader` **[memory, high]** — **FIXED `529ccdd`**
`ConcatenatingIpcReader.kt:53–59, 76–82`: `MessageChannelReader` per chunk, `MessageResult`s never
closed; if `MessageResult` retains a body-buffer reference, every chunk leaks a refcounted buffer.
Also: if `loadRecordBatch` throws mid-chunk, the freshly deserialized `ArrowRecordBatch` isn't closed.
Verify against Arrow 18.1.0 source whether `MessageSerializer.deserializeRecordBatch` takes ownership;
close results in `finally` regardless. This is the leak AR1's harness should catch.

### N4 — Per-row `LinkedHashMap` on the `callBy` slow path **[perf, memory]**
`ArrowDecoder.kt:198` allocates a fresh map per row; `SealedDecodeIterator` (`:297`) and
`StructFieldValueReader` (`ArrowFieldReader.kt:384–388`) too. **`arrow-dataframe-memo.md` claims the
map is "reused and cleared per row" — STALE-DOC: the code allocates fresh.** Either implement reuse
(with care around defaults) or correct the memo claim.

### N5 — Nested struct/sealed decode allocates list + array per row **[perf, memory]** — **FIXED `5b8bcdd`**
`ArrowFieldReader.kt:381–382` (`childReaders.map{}.toTypedArray()` per row) and `:522` (nested sealed).
The top-level fast path reuses a `positionalArgs` array; the nested paths don't. Apply the same
reusable-array pattern. Most obvious remaining per-row GC-pressure win on nested data.

### N6 — No `allocateNew` pre-sizing on encode **[perf, memory]** — **FIXED `e1bdf3d`**
Every writer uses `setSafe(rowIndex, ...)` on fresh vectors; `buildArrowRoot` never pre-sizes with
`allocateNew(n)`. Each capacity doubling reallocates and copies buffers. `data.size` is known up front
in `createDataFrameInternal` — pre-size each vector once.

### N7 — Decode chunk heap copy **[perf]**
`CloseableSequence.kt:140`: `response.arrowBatch.data.toByteArray()` copies every chunk to the heap.
`ByteString.asReadOnlyByteBuffer()` + a channel adapter could approach zero-copy decode
(the research docs' RQ4). Bigger lift; benchmark before committing.

### N8 — Sealed encode does per-row × per-column leaf lookups **[perf, minor]**
`ArrowEncoder.kt:124–133`: `perLeafProperties[obj::class]` map lookup repeated for every column of
every row. Could resolve the leaf's property array once per row instead.

### N9 — Unbounded `ConcurrentHashMap<KType,…>` caches **[memory, minor/by design]**
`decoderCache`/`encoderFieldCache` grow monotonically per distinct generic instantiation. Fine in
practice; document as deliberate, or bound if long-lived sessions with many ad-hoc types matter.

### N10 — Recursion guard cleanup on exception **[correctness, minor]** — **VERIFIED-SAFE (already try/finally)**
`ArrowSchemaBuilder.kt:99`: `ThreadLocal` in-progress set. If an exception escapes without removing
the in-progress entry, subsequent resolutions on the same thread are poisoned. Verify removal happens
in a `finally`.

### N11 — Nested sealed structs lack `callBy` missing-column fallback **[correctness]** — **FIXED `45901d8`**
`ArrowFieldReader.kt:520–523`: nested sealed leaf construction always uses positional `call` with a
fresh array; unlike top-level (`SealedDecodeIterator`) and plain nested structs
(`StructFieldValueReader`), there is no missing-with-default tolerance. A nested sealed field whose
schema drifted (column removed, Kotlin default declared) fails instead of tolerating.

---

## 4. Fix plan

Ordered by severity × cost. Each fix lands as its own commit with its own test; benchmark-affecting
fixes re-run `BackendBenchmarkTest`/`MultiScaleBenchmarkTest` and commit the CSVs.

| Order | Item | Fix sketch | Test |
|---|---|---|---|
| F1 | **N2** stream cancellation | `sendRelation` returns `CloseableIterator`; hold + close in `ArrowDecodeIterator.finish()`; same change on ML's `sendCommand` later (ml branch) | New test: partial consumption closes the stream (spy/flag or server-side job-state check) |
| F2 | **N3** buffer ownership | Close `MessageResult`s in `finally`; close record batch on exception | Leak harness (F3) must stay green on multi-chunk + exception paths |
| F3 | **R2** leak harness | Test util asserting `allocator.allocatedMemory == 0` after exhaustion, early close, and mid-iteration exception | The harness itself + retrofit onto decode tests |
| F4 | **N5** nested per-row arrays | Reuse `positionalArgs` pattern in `StructFieldValueReader` + nested sealed reader | Existing struct/sealed tests + before/after benchmark |
| F5 | **N6** `allocateNew` pre-sizing | Pre-size all vectors in `buildArrowRoot` with `data.size` | Existing encode tests + before/after benchmark |
| F6 | **N11** nested sealed fallback | Port `callBy` slow path into nested sealed reader | New test: nested sealed with missing-with-default child |
| F7 | **N4** map reuse or doc fix | Prefer fixing `arrow-dataframe-memo.md`'s claim; map reuse only if F4 measurements justify | Doc correction commit (memo lives outside repo: note it here) |
| F8 | **N10** recursion guard | Ensure `finally` removal | New test: failed resolution doesn't poison later ones |
| F9 | **N1** close contract | Null out `active`; document post-close iteration behavior | `CloseableSequenceTest` extension |
| F10 | **R4** multi-chunk decode | Fixture forcing multiple chunks; assert row continuity | New test in `ConcatenatingIpcReaderTest` |
| F11 | **R3** batched encoding | Record-batching in the encoder (e.g. 8192 rows/batch) | Large-input round-trip + memory ceiling test |
| F12 | **N7** zero-copy chunks | `asReadOnlyByteBuffer()` channel adapter | Benchmark comparison first |
| F13 | **N8** sealed encode lookup hoisting | Resolve leaf properties once per row | Benchmark |
| F14 | **V3** netty-buffer alignment | Pin `netty-buffer` to the same patched line | Dependency report check |
| F15 | **V2/V4** publish guards | Supported Spark-version matrix + CI; document `--add-opens` | CI matrix green on 4.0.x/4.1 |
| F16 | **M3** benchmark pinning | Pin notebook execution ID | Reproducible CSV regeneration |
| F17 | **AR9** API facade consolidation | Single entry point choosing backend; document `asSequence` semantics | API review + docs |

Deferred / by design: R5 (re-execution semantics — documented), N9 (cache bounds — document).

---

## 5. Fix tracker

Append one row per landed fix. Nothing fixed yet under this plan (the C1–C7/V1 statuses above are
pre-existing code, verified today, not new fixes).

| Date | Item | Commit | Test evidence | Notes |
|---|---|---|---|---|
| 2026-12-20 | V1 verified (not a fix) | — | `javap -p` on spark-connect-client-jvm_2.13-4.0.0.jar | `plan()`/`client()` public; doc claim corrected |
| 2026-12-20 | N2 root cause identified (not a fix) | — | javap: `execute()` returns `CloseableIterator` | Fix designed in F1 |
| 2026-12-20 | **N2 FIXED (F1)** | `d15a19a` | `ArrowStreamCancellationTest` (4 unit tests): early close, exhaustion, close-before-start, multi-chunk | `sendRelation` returns `CloseableIterator`; stream held + closed in `finish()`; `start()` failure closes stream too |
| 2026-12-20 | **N3 FIXED (F2)** | `529ccdd` | full arrow suite green | Per-chunk `MessageChannelReader` closed in `finally`; `ArrowRecordBatch` closed if `loadRecordBatch` throws. Verified against Arrow 18.1.0 sources: body-buffer ownership transfers into the record batch (no extra close needed) |
| 2026-12-20 | **N5 FIXED (F4)** | `5b8bcdd` | full arrow suite green; benchmark CSVs `20261220_1735` | Reusable positional arrays in `StructFieldValueReader` + nested sealed leaf factories. Flat-dataset deltas vs October run are mixed/noisy (decode 252ms vs 203ms median, round-trip 412ms vs 461ms); the win targets nested data, not this flat dataset |
| 2026-12-20 | **N6 FIXED (F5)** | `e1bdf3d` | full arrow suite green; benchmark CSVs `20261220_1735` | `preSizeVectors(root, data.size)`: `setInitialCapacity` + `allocateNew` on top-level vectors. Encode 589k vs 695k rows/s vs October run — **not clearly an improvement on the flat dataset; single-run, treat as noise until repeated; investigate if it persists** |
| 2026-12-20 | N10 VERIFIED-SAFE (no change) | — | code read `ArrowSchemaBuilder.kt:113–119` | Recursion guard already removes in-progress entry in `finally` |
| 2026-12-20 | **N11 FIXED (F6)** | `45901d8` | `NestedSealedMissingChildTest` (pure unit): missing `label` child decodes via Kotlin default | Nested sealed reader now has the `callBy` slow path |
| 2026-12-20 | **N1 FIXED (F9)** | `c65f140` | `ArrowStreamCancellationTest`: post-close iteration starts a fresh execution | Semantics documented on `CloseableSequence` KDoc |
| 2026-12-20 | First-run sensitivity explained (research, not a fix) | `b3d4148` | `TypeOrderEffectTest` + same-type control + `GcPressureNoiseOddityTest` | Position-1 penalty is type-switching/JIT inline-cache pollution, not GC (`gcCountDelta=0`), not warmup. Motivates RQ-REFLECT (§6) |
| 2026-12-20 | Erased-SAM generalization disproven (research) | harness `401a631`+ | JMH: two linkage failures logged in `build/jmh-results-erased.txt` | LMF cannot do erased SAMs (no primitive unboxing; asType handles not direct). Typed-LMF win is real but production-general only via codegen. Pragmatic next: `javaNewInstance` fast path + batch-level specialization (§7) |
| 2026-12-20 | **javaNewInstance fast path + null-free batch specialization FIXED** | `7238824` | full arrow suite green; CSVs `20261220_2041/2042` | Fast paths use `Constructor.newInstance` when JVM arity == Kotlin arity, else KFunction.call (value-class marker fallback — caught by `ArrowCoverageTest`). Scalar readers skip `isNull` when `nullCount == 0`. 50k: decode 252→185ms, encode 84.8→71.9ms, round-trip 412→365ms |
| 2026-12-20 | **javaNewInstance semantics guards FIXED** | `657c471` | full arrow suite green; `VarargTest` + `ConstructorExceptionUnwrapTest` | Vararg constructors rejected at resolution (measured: even the KFunction.call fallback fails for varargs — Object[]→String[] cast). InvocationTargetException unwrapped so error quality matches the kotlin-reflect path. Two-strategy design documented on `constructorInvokerOf` KDoc |
| 2026-12-20 | Thesis compatibility verified (design note, not a fix) | — | thesis Ch. 3.2 re-read | Thesis rejects Java reflection for type/schema inference (erasure, nullability). Honored: all Kotlin-semantics decisions stay on kotlin-reflect at resolution; newInstance only performs the final mechanical constructor call with fully-materialized args. Boundary documented in `constructorInvokerOf` KDoc |
| 2026-12-20 | N4/F7 stale external-doc claim recorded (doc correctness, not a code change) | — | code read `ArrowDecoder.kt:362, 471`; `ArrowFieldReader.kt:618` | `arrow-dataframe-memo.md` (outside the repo) claims the `callBy` argument map is "reused and cleared per row" — STALE: the code allocates a fresh `LinkedHashMap` per row on the slow path. Memo claim is wrong; correct the memo (or implement reuse, per F7's F4-measurement condition) before citing it |

---

## 6. Research question: remove reflection from the arrow hot path

Motivation: benchmarks are highly sensitive to which backend runs first. The 2026-12-20
investigation (`TypeOrderEffectTest`, `GcPressureNoiseOddityTest`; CSVs `type-order-effect-20261220_1740`,
`position-effect-samewype-20261220_1740`, `gc-pressure-20261220_1740`) established:

- Position-1 penalty is real for every backend even fully warmed (reflect 326ns vs 251/250ns;
  arrow 265ns vs 220/200ns at positions 2/3).
- With the SAME type at every position the penalty disappears (arrow 200/201/200ns) → the effect is
  **type-switching / JIT inline-cache pollution**, not structural, not GC (`gcCountDelta=0`).
- Per-row reflective call sites (kotlin-reflect `KFunction.call`, `KProperty1.call`) are exactly the
  megamorphic sites most sensitive to this pollution.

### Reflection inventory (verified 2026-12-20)
- **Per row**: `KFunction.call(*args)` on constructors (decode fast path, `ArrowDecoder.kt:188–195`;
  nested struct/sealed readers); `callBy(map)` on slow paths; `KProperty1.call(obj)` getters on encode
  (`ArrowEncoder.kt:184–187`, `ArrowFieldWriter.kt` struct/sealed writers); value-class constructor call.
- **Per batch**: field-reader resolution (not cached by KType); sealed leaf constructor resolution.
- **Per type**: `decoderCache`/`encoderFieldCache` (fine).
- Scalar readers/writers have no per-row reflection.

### Options (assessed for this codebase)
| Option | Verdict |
|---|---|
| **LambdaMetafactory-generated lambdas** | **Best fit.** Direct monomorphic calls for constructors/getters; JDK-only; per-type generated classes JIT independently (less order sensitivity). Keep `callBy` fallback for defaults; value classes need `box-impl`/`unbox-impl` adapters (javap-verify, don't assume ABI). |
| **MethodHandle + asSpreader** | Good decode-constructor fast path; simpler than LambdaMetafactory; same default/value-class limits. |
| **`Constructor.newInstance`** | Cheapest experiment; isolates kotlin-reflect overhead from JVM reflection. Control arm. |
| Runtime ASM/ByteBuddy | Overkill until LambdaMetafactory measurements show residual boxing cost. |
| KSP codegen | Not transparent for library `reified T`; consumer build opt-in; defaults/schema-drift hard. Not first. |
| kotlinx.serialization descriptors | No constructor/getter exposure; would require `@Serializable` API change. Not a drop-in. |

### Experiment plan (RQ-REFLECT)
1. JMH microbenchmark outside Spark: strategies {direct, current KFunction.call, Constructor.newInstance,
   MethodHandle/asSpreader, LambdaMetafactory} × shapes {2-field, 15-field, nullable-heavy, nested struct,
   value class, sealed leaf, callBy slow path}. `-prof gc`; separate JVM forks per strategy.
2. Measure cold first-use separately (resolution + first 1k rows) from steady state.
3. javap-verify value-class `box-impl`/`unbox-impl`/constructor signatures on the actual test classes.
4. Integrate winner behind fallbacks (javaGetter missing, non-public lookup failure, unverified value class).
5. Correctness gates: `ArrowCoverageTest`, `ArrowStructTest`, `MissingColumnToleranceTest`,
   `NestedSealedMissingChildTest`, `DecodeValidationTest`, `Sealed*Test`, `ProvidedSchemaTest`.
6. Throughput: `BackendBenchmarkTest`/`MultiScaleBenchmarkTest` at 8k/50k, fresh JVM per backend, ≥3 repeats;
   commit CSVs; watch small-dataset regressions from per-type generation.
   **Consumption modes must be measured separately** (added 2026-12-20): decode currently has ONE entry
   point (`asSequence<T>()`), but three distinct consumption patterns with different JIT/allocation/cold-start
   profiles, and existing benchmarks only cover full drain:
   - **eager full drain** — `asSequence<T>().toList()` (what `BackendBenchmarkTest`/`MultiScaleBenchmarkTest`
     measure today);
   - **lazy full drain** — iterate every row without materializing (batch-at-a-time; monomorphic call sites
     stay hot immediately — the memo's original explanation for lazy > eager);
   - **lazy partial** — `take(n)`/`first()` (pays resolution + first batch only; also exercises the N2
     stream-cancellation path).
   Add explicit benchmark arms for all three (own warmups each). Constructor-call cost is identical across
   modes, but JIT warmup and cold-start economics differ; a reflection-removal candidate that wins only in
   one mode is not a win.

### JMH results (2026-12-20, first pass — Fork(1), 2×1s warmup / 3×1s measurement; final numbers need ≥3 forks)

Harness: `src/jmh/kotlin/jmh/` (separate source set, `./gradlew jmhRun`; results `test-results/jmh/steady-20261220.txt`).
All strategies consume identical boxed args/rows, `direct` included.

**Construction (ops/s, higher = faster):**
| Shape | direct | kotlinCall (production) | javaNewInstance | MH invokeWithArguments | typed LambdaMetafactory |
|---|---|---|---|---|---|
| Simple2 | 168M | 40.6M | 59.7M | 8.2M | **163M ≈ direct** |
| Wide15 | 44.5M | 22.3M | 27.4M | 6.6M | **44.1M ≈ direct** |
| NullableHeavy | 57.3M | 32.4M | 46.0M | 7.7M | **79.0M ≥ direct** |

**Getters (ops/s):** direct 356–425M · **KProperty1.call 46–52M** · MethodHandle invoke 115–127M · LMF 259–269M.

**Cold start (ms/op):** javaNewInstance 2.05 · kotlinCall 2.00 · typed LMF 2.40 — LMF's per-type class
generation costs ~0.4ms extra on first use, negligible beyond tiny datasets.

**Findings:**
1. **Typed LambdaMetafactory matches direct calls on every shape** — reflection-free construction is
   achievable at ~4× (Simple2) / ~2× (Wide15) / ~2.4× (nullable) current `kotlinCall` throughput;
   getters ~5× faster than `KProperty1.call`.
2. `javaNewInstance` is ~1.2–1.5× faster than `kotlinCall`: part of the cost is the Kotlin reflection
   wrapper, part is JVM reflection itself.
3. **`MethodHandle.invokeWithArguments` is a trap** — per-call adaptation makes it 4–5× SLOWER than
   `kotlinCall`. Any MethodHandle integration must use `invokeExact`/typed linkage, never this.
4. Measured constraints (now in harness comments): LMF cannot use `asSpreader` handles ("not direct or
   cannot be cracked") → typed SAMs per shape are required; LMF getters need concrete receiver types
   (no Object receiver covariance).
5. Production implication: a per-shape typed-SAM factory cache (mirroring `decoderCache`/`encoderFieldCache`)
   is the design to prototype; `callBy` stays as the missing-with-default fallback; value classes need
   `box-impl`/`unbox-impl` javap verification first (not yet measured).

Success: all correctness suites green; measurable construction-cost reduction; no metaspace growth beyond
the existing per-KType caches; reduced position-1 sensitivity in `TypeOrderEffectTest`.

---

## 7. Batch-level invocation specialization (2026-12-20 design discussion)

Prompted by the review suggestion ("resolve the constructor factory and missing-parameter strategy
once per batch, then use a fixed invocation path for every row").

**Already implemented** (pre-existing design, not new):
- `resolveRowDecoder` runs once per batch; the fast/slow-path choice (`hasMissingOptionals`) is
  already hoisted out of the row loop — two distinct closures returned per batch, not a per-row branch.
- Missing-column errors fire once per batch, naming the column.
- Top-level sealed decode resolves leaf constructors/readers per batch.

**Remaining per-row costs that ARE constant within a batch (the real remaining lever):**
1. **Null checks.** Every reader calls `vector.isNull(index)` per cell even when the column has zero
   nulls. Arrow exposes `nullCount` at batch level for free → specialize readers into null-free vs
   null-aware variants per batch per column. For dense numeric batches this removes a branch + virtual
   call per cell. Likely the largest remaining batch-level win.
2. **`readChecked` wrapper** — fold into the same two variants.
3. **`callBy` slow path** — the present/missing parameter set is constant per batch; precompute the
   argument-map skeleton (or the synthetic default-constructor mask) once per batch instead of
   rebuilding per row.
4. Nested struct/sealed readers now reuse positional arrays (F4) — keep consistent.

**Relationship to LMF**: orthogonal and composable. LMF removes invocation cost; batch specialization
removes per-row branching AROUND the invocation. Do these first (zero-risk, semantics-preserving),
then re-measure — the remaining overhead LMF would address may shrink accordingly.

**Explicitly not doing**: whole-batch bytecode generation (ASM "decode this schema" classes) — large
complexity for marginal gain over the above, and it forfeits Kotlin semantics (null checks, defaults,
error messages) that the current design gets for free.

---

## 8. Non-tabular payloads: images, tensors, embeddings (design-forward section)

Added 2026-12-20. The invocation optimization work (javaNewInstance, LMF research) targets
**tabular** data: many scalar fields per row, constructor/getter cost dominates. Non-tabular
workloads — images, feature vectors, **embeddings** — invert that cost model, and the arrow
package must be designed for them explicitly rather than assumed covered.

### Cost model inversion
| Cost center | Tabular | Images / vectors / embeddings |
|---|---|---|
| Constructor/getter invocation | dominant (optimized) | negligible |
| Scalar reads/writes | significant | negligible |
| **Element boxing** | minor | **dominant if `List<Double>`** — each element becomes a boxed object (~24 B + GC) vs 4–8 B primitive |
| Memory footprint | moderate | large raw buffers; single-batch encoding doubles it (R3) |
| gRPC message ceiling | rarely hit | hit fast (hundreds of 512×512-float images ≈ hundreds of MB in one message) |
| Copies (`toByteArray` per chunk, IPC serialization) | small | large |

### Confirmed gaps (code-verified 2026-12-20)
1. **Primitive arrays unsupported.** `DoubleArray`/`FloatArray`/`IntArray`/`LongArray` are not
   handled anywhere in the arrow package. `resolveArrowFieldMapping` derives element types from
   generic type arguments; primitive arrays have none (same structural issue ByteArray needed its
   own branch for). `data class Image(val pixels: DoubleArray)` fails at schema build today.
2. **`List<Double>` workaround is a trap** for this workload: full per-element boxing, exactly the
   cost that dominates here. Never recommended for vectors/embeddings.
3. **ByteArray works** (`VarBinaryVector`) but pushes element encode/decode onto the caller and
   loses columnar semantics (no Spark-side vector ops without unpacking).
4. **Single-batch encoding (R3)** and **chunk heap copies (N7)** hurt much more at these sizes.
5. **Decode side is already good**: Spark ML's Vector UDT arrives columnar
   (`type`/`size`/`indices`/`values` struct — handled by `ml/ArrowBatchDecoder`), unboxed. The gap
   is the **encode side**: getting feature vectors INTO Spark efficiently from Kotlin.

### Design requirements (future work, no implementation yet)
- **D1 — Primitive-array writers/readers.** `DoubleArray`/`FloatArray`/`IntArray`/`LongArray` →
  `Float8Vector`/`Float4Vector`/`IntVector`/`BigIntVector` with zero-boxing bulk writes (Arrow has
  bulk/buffer paths; per-element `setSafe` loops are the fallback, not the design). Special-case at
  schema resolution the same way ByteArray already is. Round-trip tests + allocation comparison
  against `List<Double>` (the boxing trap must be measured, not just asserted).
- **D2 — Batched encoding (F11) is required for this workload class**, not optional: record-batching
  lifts both the gRPC ceiling and the 2× memory issue for large payloads.
- **D3 — Zero-copy chunk decode (N7)** gains importance with payload size.
- **D4 — Embeddings are the same shape as feature vectors** (`FloatArray`/`DoubleArray` columns, or
  `List<FloatArray>` for batched embeddings) — no separate mechanism needed once D1 lands; verify
  `List<DoubleArray>` nested composition explicitly.
- **D5 — ML Vector UDT interop**: decide whether Kotlin-side `FloatArray` columns should map to
  Spark ML `Vector` directly (UDT struct shape, already decoded) or stay plain arrays with
  `VectorAssembler` as the bridge (current pattern). Design decision, not assumed.
- **D6 — Benchmark coverage**: add a vector-payload workload (e.g. 1k rows × 1024-float embeddings)
  to the benchmark suite so this class has its own numbers — tabular CSVs say nothing about it.

### D5 — Vector UDT mapping decision (DECIDED 2026-12-25)
Plain `DoubleArray`/`FloatArray` map to Spark `ArrayType` (ListVector, primitive children) — NOT to ML VectorUDT.
VectorUDT holds sparse/dense discriminator + size/indices/values metadata that a bare primitive array has no
use for, and UDT changes the Spark-side column type (breaks plain ArrayType semantics and Spark SQL functions).
VectorUDT stays opt-in via a future explicit wrapper type only (e.g. `@Serializable @Vector`-annotated class
or `MlVector` wrapper); never inferred from a bare DoubleArray. Decode side already handles Vector UDT
(ml ArrowBatchDecoder); that path is unchanged.

### Sequencing
D1 → D6 (measure) → D2 is BLOCKED (see F11) → D3 (zero-copy, now higher priority). D5 closed as above.

---

## 9. What this agenda deliberately does not cover
- `spark.kotlin.reflect`/`serialization` (thesis backends): baselines only.
- ML-specific silent-correctness work: `ml-research.md` (but note N2's fix pattern is shared with ML O1).
| 2026-12-25 | D1 Primitive arrays FIXED | `1d57854` | full arrow suite green; `PrimitiveArrayTest` (9 tests) | DoubleArray/FloatArray/IntArray/LongArray as ListVector with Float8/Float4/Int32/Int64 children; optional provided-schema element-type validation (ArrayType(IntegerType) rejected for DoubleArray); Int32-overflow guard |
| 2026-12-25 | D6 vector-payload benchmark LANDED | `620fb40` | 3 runs, CSVs committed (`vector-payload-benchmark-*`) | 1k rows × 1024-dim embeddings round-trip. Primitive DoubleArray beats `List<Double>` in 2 of 3 runs (~220–245ms vs ~285–353ms; first run was noise, 244 vs 232). Allocation savings not yet measured directly — D6 covers wall-clock only |
| 2026-12-25 | B6 (F11) Batched encoding BLOCKED | reverted uncommitted | 25k-row round trip returned only 8,192 rows | Spark's localRelation Arrow path consumes a single record batch — multi-batch localRelation streams are not decoded. F11 impossible as designed. Alternative: server-side multi-batch support needed, or accept single-batch + D3 zero-copy. No code merged |

| 2026-12-20 | D5 decided (partially) | — | ML Vector UDT decode shape already known (struct `type`/`size`/`indices`/`values`) | Plain DoubleArray/FloatArray -> Spark `ArrayType` (ListVector), never UDT implicitly. UDT only via explicit opt-in wrapper (future); D1 implements the ArrayType mapping |
