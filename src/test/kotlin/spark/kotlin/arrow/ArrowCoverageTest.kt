package spark.kotlin.arrow

import classes.SparkTestBase
import kotlinx.datetime.toKotlinInstant
import kotlinx.datetime.toKotlinLocalDate
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import java.math.BigDecimal
import java.time.Instant
import java.time.LocalDate
import kotlinx.datetime.Instant as KotlinInstant
import kotlinx.datetime.LocalDate as KotlinLocalDate

// ============================================================================
// Type declarations at file scope -- see the original comment history for
// why (Kotlin disallows nested classes inside a JUnit @Nested inner class).
// ============================================================================

internal data class Scalars(
    val s: String,
    val i: Int,
    val l: Long,
    val b: Boolean,
    val d: Double,
)

internal data class NullableScalars(
    val s: String?,
    val i: Int?,
    val l: Long?,
    val b: Boolean?,
    val d: Double?,
)

internal enum class Tier { FREE, PRO, ENTERPRISE }

internal data class WithEnum(
    val name: String,
    val tier: Tier,
)

internal data class WithChar(
    val initial: Char,
)

@JvmInline
internal value class UserId(
    val value: Int,
)

internal data class WithValueClass(
    val id: UserId,
    val name: String,
)

internal data class WithBigDecimal(
    val amount: BigDecimal,
)

internal data class WithInstant(
    val at: Instant,
)

internal data class WithLocalDate(
    val on: LocalDate,
)

internal data class WithKotlinInstant(
    val at: KotlinInstant,
)

internal data class WithKotlinLocalDate(
    val on: KotlinLocalDate,
)

internal data class WithByteArray(
    val blob: ByteArray,
)

internal data class WithShort(
    val x: Short,
)

internal data class WithByte(
    val x: Byte,
)

internal data class WithFloat(
    val x: Float,
)

internal data class WithMap(
    val attrs: Map<String, String>,
)

internal data class WithIntMap(
    val counts: Map<String, Int>,
)

internal sealed class Shape

internal data class Circle(
    val radius: Double,
) : Shape()

// Sealed class WITH an abstract declared property -- the case that used to
// silently encode a single "color" column, dropping _type and every
// subclass field (review item 1 / sub-change B1).
internal sealed class ShapeWithColor {
    abstract val color: String
}

internal data class ColoredCircle(
    override val color: String,
    val radius: Double,
) : ShapeWithColor()

internal data class Square(
    val side: Double,
) : Shape()

internal data class WithShape(
    val label: String,
    val shape: Shape,
)

// Multi-level hierarchy: MotorVehicle is an intermediate sealed level, not
// a leaf itself -- confirms allArrowLeafSubclasses() correctly recurses
// through it rather than stopping one level too early.
internal sealed class Vehicle

internal sealed class MotorVehicle : Vehicle()

internal data class Car(
    val wheels: Int,
) : MotorVehicle()

internal data class Motorcycle(
    val wheels: Int,
) : MotorVehicle()

internal data class Bicycle(
    val pedals: Int,
) : Vehicle()

internal data class WithVehicle(
    val owner: String,
    val vehicle: Vehicle,
)

// Genuinely recursive: Node contains other Tree values, unboundedly deep.
// This is exactly the case with no finite Arrow schema at all -- the real
// concern this whole feature was built to guard against, not just a
// theoretical one.
internal sealed class Tree

internal data class Leaf(
    val value: Int,
) : Tree()

internal data class Node(
    val left: Tree,
    val right: Tree,
) : Tree()

internal data class WithTree(
    val tree: Tree,
)

// data object leaf -- a singleton case within a sealed hierarchy, common
// for "no value"/"unknown" markers. Kotlin objects don't have a usable
// primaryConstructor the way a regular class does, a real gap found (and
// fixed) via a broader data-modeling discussion, not anticipated when
// sealed class support was first built.
internal sealed class Status

internal data object Unknown : Status()

internal data class Active(
    val since: String,
) : Status()

internal data class WithStatus(
    val label: String,
    val status: Status,
)

@JvmInline
internal value class UniqueId(
    val value: java.util.UUID,
)

internal data class WithValueClassOverUnsupportedBacking(
    val amount: UniqueId,
)

/**
 * What actually works vs. what fails cleanly, for the v1 Arrow-direct
 * encode/decode path -- checked empirically here, not just asserted in a
 * doc comment.
 *
 * Real update to this file's own history: sections A and B below are
 * unchanged, but section C originally also asserted List/Set/Array/nested-
 * data-class fields must fail -- true when this file was first written,
 * false now (real, recursive support for all of those was built since).
 * Those assertions are removed here, not left in a broken state: ArrowListTest
 * and ArrowStructTest are the real, positive round-trip tests for exactly
 * those cases now, which supersedes a "must throw" check entirely rather
 * than needing both.
 *
 * Also caught here, by an actual test run, not anticipated up front: Char/
 * Enum/value-class fields regressed to failing when ArrowEncoder/
 * ArrowSchemaBuilder were rewritten to support List/Struct directly off
 * Kotlin KType (previously they worked because convertKotlinValueToSpark
 * converted them before the writer ever saw the value; removing that call
 * for the List/Struct work removed their implicit conversion too, with
 * nothing built to replace it until this was fixed). Section B's tests are
 * what caught this regression.
 *
 * Section B2 (Short/Byte/Float/BigDecimal) is a further update to this
 * same file's own history: those four were in section C's "must fail"
 * list when this file was first written, true then, false now that real,
 * dedicated Arrow vector types exist for all four -- same situation as
 * List/Set/Array/nested-data-class before them, and handled the same way
 * (positive round-trip tests replace the stale "must throw" assertions,
 * rather than keeping both).
 *
 * Section B3 (LocalDate/Instant) is the same pattern again, plus something
 * new: an explicit test that each date/timestamp writer's cast throws a
 * real ClassCastException on a genuine type mismatch, rather than silently
 * doing something else. Worth being explicit about why: this project's
 * serialization/ package previously had a real bug in exactly this type
 * family -- a `(raw as? Number)?.toInt() ?: row.getInt(...)` pattern where
 * an unexpected type silently fell through to re-reading the column
 * instead of throwing, masking the real problem. These writers use a hard
 * `as` cast specifically to avoid that shape of bug, and this section
 * checks that choice directly rather than assuming it.
 *
 * Section B4 (ByteArray) surfaced a different real gotcha, caught before
 * writing a broken test rather than after: Kotlin's ByteArray.equals() is
 * reference equality, not content equality, so a data class with a
 * ByteArray property has a silently broken equals() -- this file's usual
 * assertEquals(rows, decoded) pattern would fail regardless of whether the
 * round-trip actually worked. Compared by contentEquals() explicitly
 * instead.
 *
 * Section B3b (kotlinx.datetime.Instant/LocalDate) confirms the delegation
 * to the already-proven java.time-backed writers/readers actually
 * round-trips end to end, not just that it compiles -- the conversion
 * functions themselves (toJavaInstant/toKotlinInstant/toJavaLocalDate/
 * toKotlinLocalDate) are the same real, already-used ones reflect/ and
 * serialization/ already depend on, not reimplemented here.
 *
 * Section B5 (Map<K,V>) removed the old "must fail" assertion the same
 * way List/Set/Array did -- Map is genuinely supported now, via MapVector
 * (confirmed to extend ListVector directly) with entries as
 * Struct{key, value}, reusing StructFieldWriter rather than a new
 * implementation. The one piece of this not confirmed to the same level
 * as everything else in this file (the standard "entries" struct-field
 * name Arrow expects) is exactly what these tests actually confirm.
 *
 * Section B6 (sealed classes) mirrors reflect/'s own SchemaInference.kt
 * design exactly: a flattened-union struct (one "_type" discriminator +
 * one nullable column per distinct property name across all leaves), the
 * same duplicate-simple-name check, and critically, the same thread-local
 * recursion guard wrapping the ENTIRE resolveArrowFieldMapping/
 * resolveFieldReader functions (not just the sealed-class branch, since
 * recursion can occur through any path -- List<Tree>, Pair<Tree,Tree>,
 * not only direct sealed-to-sealed references). A genuinely recursive
 * type has no finite Arrow schema at all, the same reason reflect/ already
 * rejects one rather than attempting to represent it -- this file's
 * recursive-Tree test confirms the guard actually fires cleanly and fast,
 * not that it merely compiles.
 *
 * data object leaves (Status/Unknown/Active below) surfaced a real, then-
 * unfixed gap during a broader data-modeling discussion, not anticipated
 * when sealed class support was first built: Kotlin objects have no usable
 * primaryConstructor, so the decode side would NPE at resolution time on a
 * singleton leaf. Fixed by checking leaf.objectInstance first, matching
 * RowDeserializer.create()'s own already-established pattern for this
 * exact case, confirmed by checking that file directly rather than
 * guessing.
 *
 * Section B7 (top-level Pair/Triple as T) closes the last remaining gap
 * from the original type-coverage table, and removes the two now-stale
 * "must fail" assertions this file used to have for it -- same situation
 * as every other type that graduated from unsupported to supported.
 * Also surfaced and fixed a real gap in struct-child decoding generally
 * (not just for Pair/Triple): none of the struct-child lookups checked
 * whether a child was actually present before handing a possibly-null
 * vector.getChild() result straight into resolveFieldReader, which would
 * have surfaced as a confusing NullPointerException/ClassCastException
 * rather than a clear message. Fixed with an explicit presence check,
 * genuine default-value tolerance for regular nested data classes
 * (matching the top-level SCD-2/3 tolerance), and an honest, explicit
 * error for Pair/Triple specifically -- their _1/_2/_3 components have no
 * default-value concept at all, so pretending graceful tolerance is
 * possible there would be dishonest, not just incomplete.
 *
 * Section B8 (top-level List/Set/Map as T) closes the genuinely last
 * remaining gap. Distinct enough from Pair/Triple to need real
 * architectural changes on both sides: ArrowEncoder's extractor
 * abstraction was tied to KProperty1 (a real property to call) and had
 * to generalize to a plain (Any) -> Any? function (identity, for this
 * case -- the whole object IS the value); ArrowDecoder's row loop assumed
 * a constructor to call, and needed a genuinely separate decode path
 * (decodeLazySingleValue) for the case where there isn't one. The single
 * column name ("value") is Spark's own real, established convention,
 * confirmed directly from Encoder.scala's scaladoc rather than invented.
 */
class ArrowCoverageTest : SparkTestBase() {
    // ═══════════════════════════════════════════════════════════════════
    // A. The five explicitly supported primitive types -- happy path,
    //    edge values, and nullability, round-tripped exactly.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class SupportedPrimitives {
        @Test
        fun `round-trips ordinary values exactly`() {
            val rows =
                listOf(
                    Scalars("alice", 30, 1_000_000_000L, true, 3.14),
                    Scalars("bob", -5, -1L, false, -2.5),
                )
            val decoded = spark.createDataFrame(rows).asSequence<Scalars>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `round-trips edge values -- empty string, zero, extremes, unicode`() {
            val rows =
                listOf(
                    Scalars("", 0, 0L, false, 0.0),
                    Scalars("héllo wörld 你好 🎉", Int.MAX_VALUE, Long.MAX_VALUE, true, Double.MAX_VALUE),
                    Scalars("x".repeat(10_000), Int.MIN_VALUE, Long.MIN_VALUE, false, Double.MIN_VALUE),
                    Scalars("neg-zero", 0, 0L, false, -0.0),
                )
            val decoded = spark.createDataFrame(rows).asSequence<Scalars>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `round-trips nulls in every nullable field`() {
            val rows =
                listOf(
                    NullableScalars(null, null, null, null, null),
                    NullableScalars("present", 1, 2L, true, 3.0),
                    NullableScalars(null, 1, null, true, null),
                )
            val decoded = spark.createDataFrame(rows).asSequence<NullableScalars>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `handles an empty list -- zero rows`() {
            val rows = emptyList<Scalars>()
            val decoded = spark.createDataFrame(rows).asSequence<Scalars>().toList()
            println("decoded: $decoded")
            assertEquals(emptyList<Scalars>(), decoded)
        }

        @Test
        fun `handles a single row`() {
            val rows = listOf(Scalars("only", 1, 2L, true, 3.0))
            val decoded = spark.createDataFrame(rows).asSequence<Scalars>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B. Char/Enum/value-class fields -- genuinely special-cased (not
    //    "accidental" anymore; that was true only while
    //    convertKotlinValueToSpark still ran in the row loop, which it no
    //    longer does). These tests caught a real regression once that
    //    changed -- see the class doc comment.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class SpecialCasedLeafTypes {
        @Test
        fun `enum round-trips via its StringType schema and name()-based lookup`() {
            val rows = listOf(WithEnum("alice", Tier.PRO), WithEnum("bob", Tier.FREE))
            val decoded = spark.createDataFrame(rows).asSequence<WithEnum>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `char round-trips via its StringType schema`() {
            val rows = listOf(WithChar('A'), WithChar('z'))
            val decoded = spark.createDataFrame(rows).asSequence<WithChar>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `value class wrapping a supported primitive round-trips via its backing type`() {
            val rows = listOf(WithValueClass(UserId(1), "alice"), WithValueClass(UserId(2), "bob"))
            val decoded = spark.createDataFrame(rows).asSequence<WithValueClass>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B2. Short/Byte/Float/BigDecimal -- newly supported, each with its own
    //     dedicated Arrow vector type (SmallIntVector/TinyIntVector/
    //     Float4Vector/DecimalVector), not special-cased conversions the
    //     way Char/Enum/value-class are. BigDecimal's round-trip is
    //     deliberately checked by numeric value (compareTo), not equals --
    //     the decoded scale is always DECIMAL_SCALE (18), regardless of
    //     the original value's own scale, matching Spark's own
    //     DecimalType.SYSTEM_DEFAULT normalization, not a bug.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class NewNumericTypes {
        @Test
        fun `Short round-trips exactly`() {
            val rows = listOf(WithShort(5), WithShort(Short.MAX_VALUE), WithShort(Short.MIN_VALUE), WithShort(0))
            val decoded = spark.createDataFrame(rows).asSequence<WithShort>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `Byte round-trips exactly`() {
            val rows = listOf(WithByte(5), WithByte(Byte.MAX_VALUE), WithByte(Byte.MIN_VALUE), WithByte(0))
            val decoded = spark.createDataFrame(rows).asSequence<WithByte>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `Float round-trips exactly`() {
            val rows = listOf(WithFloat(1.5f), WithFloat(Float.MAX_VALUE), WithFloat(Float.MIN_VALUE), WithFloat(-0.0f))
            val decoded = spark.createDataFrame(rows).asSequence<WithFloat>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `BigDecimal round-trips by numeric value -- decoded scale is always 18, not equals()`() {
            val rows =
                listOf(
                    WithBigDecimal(BigDecimal("1234.56")),
                    WithBigDecimal(BigDecimal("0.001")),
                    WithBigDecimal(BigDecimal("-999.999999")),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithBigDecimal>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows.size, decoded.size)
            rows.zip(decoded).forEach { (input, output) ->
                assertTrue(
                    input.amount.compareTo(output.amount) == 0,
                    "expected ${input.amount} and ${output.amount} to be numerically equal (scale is expected to differ -- 18 always on decode)",
                )
            }
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B3. LocalDate/Instant -- their own dedicated Arrow vector types
    //     (DateDayVector, TimeStampMicroTZVector -- confirmed directly
    //     against Spark's own ArrowSerializer.scala rather than assumed).
    //     Includes an explicit test that a genuine type mismatch at the
    //     writer's cast site throws loudly (ClassCastException), not a
    //     silent wrong result -- directly checking the discipline these
    //     writers were built with: a hard `as` cast, never a
    //     `as? X ?: fallback` that could quietly substitute different
    //     behavior on an unexpected type, the exact shape of a real bug
    //     this project's serialization/ package hit previously with
    //     Instant/Timestamp handling specifically.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class DateTimeTypes {
        @Test
        fun `LocalDate round-trips exactly, including epoch and pre-1970 dates`() {
            val rows =
                listOf(
                    WithLocalDate(LocalDate.of(2024, 3, 15)),
                    WithLocalDate(LocalDate.EPOCH),
                    WithLocalDate(LocalDate.of(1969, 12, 31)), // pre-epoch, negative days
                    WithLocalDate(LocalDate.of(1, 1, 1)), // far past
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithLocalDate>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `Instant round-trips exactly, including epoch and pre-1970 instants`() {
            val rows =
                listOf(
                    WithInstant(Instant.parse("2024-03-15T10:30:00.123456Z")),
                    WithInstant(Instant.EPOCH),
                    WithInstant(Instant.parse("1969-12-31T23:59:59.500000Z")), // pre-epoch, negative micros
                    WithInstant(Instant.parse("1969-12-31T23:59:59.999999Z")), // just before epoch
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithInstant>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `LocalDateFieldWriter throws ClassCastException loudly on a genuine type mismatch, not a silent wrong result`() {
            // Directly exercises the discipline these writers were built
            // with: a hard `as LocalDate` cast, not a safe-cast-with-fallback
            // that could quietly substitute different behavior. Constructs
            // a real DateDayVector directly (bypassing the normal schema-
            // resolution path on purpose) and feeds it a value of the wrong
            // type to confirm the failure is loud, not silent.
            val allocator =
                org.apache.arrow.memory
                    .RootAllocator(Long.MAX_VALUE)
            try {
                val vector =
                    org.apache.arrow.vector
                        .DateDayVector("x", allocator)
                vector.allocateNew(1)
                assertThrows(ClassCastException::class.java) {
                    LocalDateFieldWriter.write(vector, 0, "definitely not a LocalDate")
                }
                vector.close()
            } finally {
                allocator.close()
            }
        }

        @Test
        fun `InstantFieldWriter throws ClassCastException loudly on a genuine type mismatch, not a silent wrong result`() {
            val allocator =
                org.apache.arrow.memory
                    .RootAllocator(Long.MAX_VALUE)
            try {
                val vector =
                    org.apache.arrow.vector.TimeStampMicroTZVector(
                        "x",
                        org.apache.arrow.vector.types.pojo.FieldType.nullable(
                            org.apache.arrow.vector.types.pojo.ArrowType.Timestamp(
                                org.apache.arrow.vector.types.TimeUnit.MICROSECOND,
                                "UTC",
                            ),
                        ),
                        allocator,
                    )
                vector.allocateNew(1)
                assertThrows(ClassCastException::class.java) {
                    InstantFieldWriter.write(vector, 0, LocalDate.now()) // LocalDate instead of Instant, not just an arbitrary String
                }
                vector.close()
            } finally {
                allocator.close()
            }
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B3b. kotlinx.datetime.Instant/LocalDate -- delegates to the same
    //     java.time-backed writers/readers above (converted via
    //     toJavaInstant()/toJavaLocalDate()/toKotlinInstant()/
    //     toKotlinLocalDate(), the same real conversion functions
    //     reflect/ and serialization/ already depend on), not a fresh
    //     epoch-math implementation. Confirms the delegation actually
    //     round-trips end to end, not just that it compiles.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class KotlinxDateTimeTypes {
        @Test
        fun `kotlinx-datetime Instant round-trips exactly via delegation to the java-time writer-reader`() {
            val rows =
                listOf(
                    WithKotlinInstant(Instant.parse("2024-03-15T10:30:00.123456Z").toKotlinInstant()),
                    WithKotlinInstant(Instant.EPOCH.toKotlinInstant()),
                    WithKotlinInstant(Instant.parse("1969-12-31T23:59:59.500000Z").toKotlinInstant()),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithKotlinInstant>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `kotlinx-datetime LocalDate round-trips exactly via delegation to the java-time writer-reader`() {
            val rows =
                listOf(
                    WithKotlinLocalDate(LocalDate.of(2024, 3, 15).toKotlinLocalDate()),
                    WithKotlinLocalDate(LocalDate.EPOCH.toKotlinLocalDate()),
                    WithKotlinLocalDate(LocalDate.of(1969, 12, 31).toKotlinLocalDate()),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithKotlinLocalDate>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B4. ByteArray -- the simplest of every newly-added type (VarBinaryVector
    //     shares BaseVariableWidthVector with VarCharVector, no encoding step
    //     at all). Genuinely different assertion needed here, not just the
    //     usual assertEquals(rows, decoded) every other test uses: Kotlin's
    //     ByteArray.equals() is reference equality, not content equality
    //     (Kotlin didn't override it, following Java array semantics) --
    //     so a data class with a ByteArray property has a silently broken
    //     equals(). Comparing rows == decoded directly here would fail
    //     regardless of whether the round-trip actually worked, a real,
    //     silent test-design trap caught before writing a broken test, not
    //     a bug in the encode/decode path itself.
    // ═══════════════════════════════════════════════════════════════════

    // ═══════════════════════════════════════════════════════════════════
    // B5. Map<K,V> -- MapVector (extends ListVector directly, confirmed
    //     from Arrow's own class hierarchy), entries as Struct{key, value}
    //     via the already-existing StructFieldWriter/struct-reading
    //     pattern. The intermediate "entries" struct-field naming
    //     convention is the one piece here not independently confirmed
    //     to the same level as everything else in this file -- built as
    //     the standard convention, this test is the actual confirmation.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class MapType {
        @Test
        fun `Map of String to String round-trips exactly`() {
            val rows =
                listOf(
                    WithMap(mapOf("a" to "1", "b" to "2")),
                    WithMap(emptyMap()),
                    WithMap(mapOf("single" to "value")),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithMap>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `Map of String to Int round-trips exactly -- confirms the value type is genuinely resolved, not just String`() {
            val rows = listOf(WithIntMap(mapOf("x" to 1, "y" to -5, "z" to 0)), WithIntMap(emptyMap()))
            val decoded = spark.createDataFrame(rows).asSequence<WithIntMap>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B6. Sealed class hierarchies -- flattened-union struct, mirroring
    //     reflect/'s own SchemaInference.kt design exactly. Includes the
    //     test that actually matters most for this feature: a genuinely
    //     recursive type (Tree containing other Tree values) must fail
    //     fast and cleanly via the recursion guard, not hang or grow
    //     memory unboundedly trying to resolve an infinite schema.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class SealedClassType {
        @Test
        fun `sealed class field round-trips exactly, each leaf's own fields correct`() {
            val rows =
                listOf(
                    WithShape("a", Circle(1.5)),
                    WithShape("b", Square(2.5)),
                    WithShape("c", Circle(0.0)),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithShape>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `multi-level sealed hierarchy round-trips exactly -- confirms leaves are found through an intermediate sealed level`() {
            val rows =
                listOf(
                    WithVehicle("alice", Car(4)),
                    WithVehicle("bob", Motorcycle(2)),
                    WithVehicle("carol", Bicycle(2)),
                )
            val decoded = spark.createDataFrame(rows).asSequence<WithVehicle>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `genuinely recursive sealed type fails fast and cleanly, not by hanging or growing memory unboundedly`() {
            // The actual point of this whole feature's recursion guard:
            // Tree has no finite Arrow schema at all (Node contains other
            // Tree values, unboundedly). Confirms this fails immediately
            // with a clear message, rather than a stack overflow, an OOM,
            // or a hang -- the real risk raised before building this.
            val ex =
                assertThrows(IllegalStateException::class.java) {
                    spark.createDataFrame(listOf(WithTree(Node(Leaf(1), Leaf(2)))))
                }
            println("recursion guard message: ${ex.message}")
            assertTrue(ex.message!!.contains("recursive", ignoreCase = true), "expected the error to mention recursion, got: ${ex.message}")
            assertTrue(ex.message!!.contains("Tree"), "expected the error to name the recursive type, got: ${ex.message}")
        }

        @Test
        fun `data object leaf (singleton case) round-trips correctly, alongside a regular data class leaf`() {
            // Confirms the real fix: leaf.objectInstance is checked before
            // ever touching primaryConstructor, matching RowDeserializer's
            // own established pattern -- without this, Unknown would NPE
            // at reader-resolution time, not per-row, since primaryConstructor
            // is null for a Kotlin object.
            val rows = listOf(WithStatus("a", Unknown), WithStatus("b", Active("2024-01-01")), WithStatus("c", Unknown))
            val decoded = spark.createDataFrame(rows).asSequence<WithStatus>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    @Nested
    inner class ByteArrayType {
        @Test
        fun `ByteArray round-trips exactly -- compared by contentEquals, not equals`() {
            val rows = listOf(WithByteArray(byteArrayOf(1, 2, 3)), WithByteArray(byteArrayOf()), WithByteArray(byteArrayOf(-128, 127, 0)))
            val decoded = spark.createDataFrame(rows).asSequence<WithByteArray>().toList()
            println("input: ${rows.map { it.blob.toList() }}")
            println("decoded: ${decoded.map { it.blob.toList() }}")
            assertEquals(rows.size, decoded.size)
            rows.zip(decoded).forEach { (input, output) ->
                assertTrue(
                    input.blob.contentEquals(output.blob),
                    "expected ${input.blob.toList()} and ${output.blob.toList()} to be content-equal",
                )
            }
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // C. Explicitly out of v1's scope -- must fail cleanly (a clear,
    //    actionable message), not silently or with a cryptic low-level
    //    exception. List/Set/Array/nested-data-class removed from here --
    //    see the class doc comment; ArrowListTest/ArrowStructTest are the
    //    real positive tests for those now.
    // ═══════════════════════════════════════════════════════════════════

    // ═══════════════════════════════════════════════════════════════════
    // B7. Top-level Pair/Triple as T itself -- the last remaining gap from
    //     the original type-coverage table. Reuses the exact same
    //     _1/_2/_3-to-first/second/third mapping already proven for
    //     FIELD-level Pair/Triple, applied directly to the outer relation's
    //     columns instead of a nested struct.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class TopLevelTupleType {
        @Test
        fun `top-level Pair as T round-trips exactly`() {
            val rows = listOf("a" to 1, "b" to 2, "c" to 3)
            val decoded = spark.createDataFrame(rows).asSequence<Pair<String, Int>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `top-level Triple as T round-trips exactly`() {
            val rows = listOf(Triple("a", 1, true), Triple("b", 2, false))
            val decoded = spark.createDataFrame(rows).asSequence<Triple<String, Int, Boolean>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `top-level Pair missing a required _1 _2 column fails clearly, same as any other required column`() {
            // Confirms the existing top-level missing-column logic already
            // handles Pair/Triple correctly with no special-casing needed --
            // their constructor parameters are never optional, so a missing
            // component fails through the same, already-tested path
            // MissingColumnToleranceTest exercises for regular data classes.
            data class Narrow(
                val onlyOne: String,
            )
            val rows = listOf(Narrow("x"))
            val ex =
                assertThrows(IllegalStateException::class.java) {
                    spark.createDataFrame(rows).asSequence<Pair<String, Int>>().toList()
                }
            println("error: ${ex.message}")
            assertTrue(
                ex.message!!.contains("_1") || ex.message!!.contains("_2"),
                "expected the error to name the missing column, got: ${ex.message}",
            )
        }
    }

    // ═══════════════════════════════════════════════════════════════════
    // B8. Top-level List<T>/Set<T>/Map<K,V> as T itself -- the genuinely
    //     last remaining gap. Distinct from Pair/Triple: there's no
    //     constructor to call at all, and the single column is always
    //     named "value", matching Spark's own real, established
    //     convention (confirmed directly from Encoder.scala's scaladoc:
    //     Encoders.LONG/STRING/etc. all produce `class[value[0]: ...]`),
    //     not invented here.
    // ═══════════════════════════════════════════════════════════════════

    @Nested
    inner class TopLevelCollectionType {
        @Test
        fun `top-level List of Int as T round-trips exactly`() {
            val rows = listOf(listOf(1, 2, 3), listOf(), listOf(4))
            val decoded = spark.createDataFrame(rows).asSequence<List<Int>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `top-level Set of String as T round-trips exactly`() {
            val rows = listOf(setOf("a", "b"), setOf<String>(), setOf("c"))
            val decoded = spark.createDataFrame(rows).asSequence<Set<String>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `top-level Map of String to Int as T round-trips exactly`() {
            val rows = listOf(mapOf("x" to 1, "y" to 2), mapOf(), mapOf("z" to 3))
            val decoded = spark.createDataFrame(rows).asSequence<Map<String, Int>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }

        @Test
        fun `top-level nested List of List of Int as T round-trips exactly -- confirms recursion still composes at the top level too`() {
            val rows = listOf(listOf(listOf(1, 2), listOf(3)), listOf(listOf()))
            val decoded = spark.createDataFrame(rows).asSequence<List<List<Int>>>().toList()
            println("input: $rows")
            println("decoded: $decoded")
            assertEquals(rows, decoded)
        }
    }

    @Nested
    inner class OutOfScopeFailsCleanly {
        @Test
        fun `value class wrapping an unsupported backing type still fails cleanly`() {
            // Confirms value-class support in section B is specific to the
            // backing type, not a blanket "value classes always work."
            // Real, slightly funny history: this originally wrapped
            // BigDecimal, then Instant, both "unsupported" when written --
            // both became supported by the very next round of work,
            // making the assertion false each time. Switched to UUID,
            // durably outside anything on the current roadmap (Map, sealed
            // classes, top-level tuples), specifically to stop this
            // whack-a-mole from recurring a third time.
            assertThrows(IllegalStateException::class.java) {
                spark.createDataFrame(listOf(WithValueClassOverUnsupportedBacking(UniqueId(java.util.UUID.randomUUID()))))
            }
        }
    }
}
