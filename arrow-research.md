# Arrow Backend — Findings and Research Agenda

Scope: `src/main/kotlin/spark/kotlin/arrow/` and `src/test/kotlin/spark/kotlin/arrow/` on the
`feat/arrow` branch. Synthesizes the project's research documents in
`/home/eve/Meneillään/Arrow and ML/` (esp. `arrow-dataframe-memo.md`, `arrowapi.odt`,
`Nimetön 1.odt`, `Nimetön 3.odt`, `teksti.txt`) against the current code.
ML-specific findings live in `ml-research.md` on `feat/ml`.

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
| `ArrowConnectBridge.kt` | Reflection-based bridge to Spark Connect client; `Dataset.plan` + `SparkSession.newDataFrame` plumbing |
| `CloseableSequence.kt` | `Sequence<T>` that owns Arrow resources (allocator + IPC reader) and closes them on exhaustion/`close()` |
| `ConcatenatingIpcReader.kt` | `ArrowReader` over an iterator of IPC byte chunks; schema read once, one shared `VectorSchemaRoot` |
| `ArrowDecoder.kt` | Lazy/eager decode into Kotlin data classes; batch-level constructor caching, `call()`/`callBy` hybrid |
| `ArrowEncoder.kt` | Kotlin → `VectorSchemaRoot` via recursive writers; `createDataFrame` entry point |
| `ArrowSchemaBuilder.kt` | Kotlin type → Arrow `Field` + writer mapping; recursion guard |
| `ArrowFieldWriter.kt` | One writer per (Kotlin type, Arrow vector) pair; hard casts for loud failure |
| `ArrowFieldReader.kt` | One monomorphic reader per (vector, target) pair; safe widening on the read side |
| `ArrowIpcWriter.kt` | `VectorSchemaRoot` → Arrow IPC `ByteString` with `ByteString.newOutput()` |

---

## 2. Error / failure-mode catalog

Classifies what the project's research documents identified as coding errors or risk classes,
with their current code status where verifiable.

### Correctness risks (can produce wrong data silently)
- **C1 — Top-level sealed classes encode to empty frames.** Sealed class as `T` has no member
  properties; schema resolves to zero columns and encoding *succeeds*. Fix (explicit zero-properties
  guard) documented in `arrow-dataframe-memo.md`; `SealedTopLevelEncodeTest`/`DecodeTest` cover it.
  Arrow review (`arrowapi.odt`) flagged a residual case: a sealed class whose *subclasses* share
  property names but not types; see AR6 below.
- **C2 — Schema parameter semantics.** `createDataFrame(data, schema)` takes only names/order from
  the supplied `StructType`; Arrow types/nullability come from the Kotlin types, not the schema.
  Documented as open in `arrowapi.odt`; needs a decision (honor the supplied types, or rename).
- **C3 — Decimal precision.** `BigDecimal` is rescaled to `(38,18)` to match Spark's
  `DecimalType.SYSTEM_DEFAULT`. `RoundingMode.HALF_UP` is silent; `UNNECESSARY` was proposed.
  `BigDecimalRoundingTest` covers the normalization behavior but not the loudness requirement.
- **C4 — Sealed-property name collisions.** `distinctBy { it.name }` across sealed leaf properties
  can merge same-named fields of different types, surfacing as a mid-row `ClassCastException`.
  `SealedEdgeCasesTest` covers the detection-at-schema-build behavior.
- **C5 — Nullable-union semantics on sealed fields.** Recorded as a real failure; nullable union
  handling exists and is covered by tests.
- **C6 — Char/Enum/value-class regression.** Removing per-row value conversion broke these types
  (they relied on pre-conversion). Fixed with dedicated writers/readers; regression tests exist.
- **C7 — Decoder validation gaps.** Null-into-non-nullable, INT→Long widening, FLOAT→Double
  widening, missing-column error messages naming the column — covered by `DecodeValidationTest`.

### Resource / operational risks
- **R1 — Abandoned-sequence leak.** `asSequence<T>().take(10)` / `.first()` never ran `finally` →
  `RootAllocator` (off-heap) and the server stream leaked. `CloseableSequence` exists; whether every
  early-termination path closes it is not fully tested.
- **R2 — Off-heap invisibility.** Allocator bytes are invisible to heap profiling and `-Xmx` doesn't
  bound them; OOM manifests differently. No `allocatedMemory`-assertion leak harness exists yet.
- **R3 — gRPC / single-batch encoding.** The whole list goes into one IPC message / `ByteString`:
  roughly doubled memory and a hard gRPC message-size ceiling. No record-batching in the encoder.
- **R4 — Multi-chunk IPC correctness.** `ConcatenatingIpcReader`'s ordering constraint
  (`getVectorSchemaRoot()` before `loadRecordBatch()`) is documented and fixed, but at measured data
  volumes only *one* chunk ever arrived — the multi-chunk path is untested in vivo.
- **R5 — Re-execution on repeated iteration.** Calling `.count()` then `.toList()` re-runs the query
  twice; documented, not prevented (inherent to lazy sequences, must be documented in the API).

### Compatibility / versioning
- **V1 — `Dataset.plan` reflection.** `private[sql]` field accessed reflectively; never verified
  whether a public `plan()` accessor exists (javap probe was suggested, not run). Same pattern that
  worked for `SparkSession.client`. If public, the reflective lookup and its eager
  `ExceptionInInitializerError` risk can be removed.
- **V2 — Shaded-Arrow coupling.** Spark's client shades Arrow under `org.sparkproject.*`; this
  project uses unshaded `org.apache.arrow` 18.1.0. Pinned versions prevent ABI drift at compile time
  but Spark 4.x upgrades can re-break the bridge — no supported-versions matrix yet.
- **V3 — Netty mismatch.** `netty-common` pinned 4.1.134 (CVE fix); `netty-buffer` left at 4.1.114.
  Flagged, never revisited.
- **V4 — JDK flags.** Arrow requires `--add-opens java.base/java.nio` on JDK 21+; not documented.

### Measurement correctness (benchmark harness)
- **M1 — First-call bias** — fixed by per-type warmup; verified by `TypeOrderEffectTest`.
- **M2 — GC misattribution** — `GcPressureNoiseOddityTest` measures GC MXBean deltas directly
  instead of inferring GC from latency variance.
- **M3 — Notebook reproducibility** — benchmark notebook should be pinned to one execution ID;
  CSV artifacts under `test-results/` are committed but not CI-gated.

### Cross-track items (shared with ML)
- **X1 — `ArrowBatchDecoder` allocator-on-success-only close** (ML predict path; belongs in
  `ml-research.md`, noted here because it touches Arrow semantics).
- **X2 — `netty-buffer` version mismatch** (V3) affects both.

---

## 3. Research agenda (Arrow track)

Ordered by severity × cost. Each item: goal, method, exit criterion.

| # | Topic | Why now | Method / artifact | Exit criterion |
|---|---|---|---|---|
| AR0 | **Doc-vs-code reconciliation** | Docs are stale; several "open" items are fixed | Table mapping each doc claim to FIXED / STILL-OPEN / STALE | Single reconciliation table committed; no ambiguity left |
| AR1 | **Allocator lifecycle audit** | R1/R2 highest-stakes | Trace buffer ownership across `ConcatenatingIpcReader.loadRecordBatch`; add a leak harness: `RootAllocator.allocatedMemory == 0` after every decode (incl. exception paths) | All decode paths (normal, early-terminate, throw) leave zero allocated bytes; test committed |
| AR2 | **Off-heap telemetry** | R2 | Enable `-Darrow.memory.debug=true` in tests; assert allocator memory before/after; probe the 100k-row OOM cliff noted in `MultiScaleBenchmarkTest` | CI gate on leak; documented OOM boundary |
| AR3 | **Schema-contract semantics** (C2) | Silent wrongness class | Decide: honor supplied `StructType` types/nullability, or rename param; golden-schema parity test across reflect/serialize/arrow | Decision documented; parity test passes across backends |
| AR4 | **Batched encoding** (R3) | gRPC ceiling, memory doubling | Encode into multiple record batches (~8k rows); re-run `BackendBenchmarkTest`/`MultiScaleBenchmarkTest`; confirm no throughput regression | Large inputs (>50 MB) round-trip; memory ceiling no longer hit; numbers equal or better |
| AR5 | **Multi-chunk IPC test** (R4) | Only 1-chunk ever measured | Craft a multi-chunk fixture (small gRPC frame cap / large payload); assert `ConcatenatingIpcReader` on real multi-chunk streams | Multi-chunk round-trip test passing |
| AR6 | **Sealed edge completion** (C1/C4/C5) | Silent data loss | Sealed *interfaces* (not just classes); same-named different-type leaf properties fail at schema build; recursive types reject cleanly | Tests for each edge, green; `SealedEdgeCasesTest`/`SealedTopLevel*` extended |
| AR7 | **Benchmark reproducibility** (M3) | Published numbers must be reproducible | Pin notebook to one execution ID; add JMH fork for `MethodHandle` vs `KFunction.call` comparison; document the JIT/GC controls | Re-running benchmark reproduces committed CSVs |
| AR8 | **Publish readiness** (V1–V4) | Arrow is the first artifact to publish | `javap -p` probe on `Dataset.plan`; netty-buffer alignment decision; supported Spark-version matrix (4.0.x, 4.1) + CI; document `--add-opens` | Release checklist passes; compatibility matrix documented |
| AR9 | **API surface consolidation** | Three entry styles exist (`list.toDataFrame`, `list.toSerializableDataFrame`, `spark.createDataFrame`); `asSequence` implies cheap view but runs a query | Single facade choosing the backend; KDoc/contract documentation | One documented entry point; semantics documented |

### Suggested execution order
AR0 → AR1 → AR2 (highest severity: silent leaks) → AR3 (silent wrongness) → AR5 → AR4 (scalability)
→ AR6 → AR7 → AR8 (publish gate) → AR9.

### Constraints / sequencing
- Arrow publishes **first**; ML is downstream. Items shared with ML (X1 allocator-close, X2 netty-buffer)
  must land on this branch first so ML inherits them.
- Benchmark numbers are single-machine artifacts (`test-results/`). Reproduce before publishing claims.
- Intermediate commit history on this branch is not bisectable (accepted); tag only the branch tip.

---

## 4. Known gaps this agenda does NOT cover
- `spark.kotlin.reflect` / `spark.kotlin.serialization` (thesis backends) are treated as baselines
  only; their own research is out of scope here.
- ML-specific silent-correctness work (evaluator semantics, training summaries, cancellation leak,
  parameter defaults) lives in `ml-research.md`.
