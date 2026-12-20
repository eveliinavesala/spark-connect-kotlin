package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * Confirms Pair/Triple/nested-data-class fields round-trip correctly,
 * including combining struct + list recursion together. Every test prints
 * what it actually decoded before asserting -- a real, visible record of
 * the result, not something that only shows up if Gradle happens to
 * report it (it doesn't, by default, for a passing test with no output).
 */
class ArrowStructTest : SparkTestBase() {
    private data class WithPair(
        val name: String,
        val coords: Pair<Double, Double>,
    )

    @Test
    fun `Pair field round-trips exactly, using Scala's real _1 _2 field naming`() {
        val rows = listOf(WithPair("alice", 1.0 to 2.0), WithPair("bob", 3.5 to 4.5))
        val decoded = spark.createDataFrame(rows).asSequence<WithPair>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }

    private data class WithTriple(
        val name: String,
        val rgb: Triple<Int, Int, Int>,
    )

    @Test
    fun `Triple field round-trips exactly`() {
        val rows = listOf(WithTriple("red", Triple(255, 0, 0)), WithTriple("green", Triple(0, 255, 0)))
        val decoded = spark.createDataFrame(rows).asSequence<WithTriple>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }

    private data class Address(
        val city: String,
        val zip: String,
    )

    private data class WithNestedClass(
        val name: String,
        val address: Address,
    )

    @Test
    fun `nested data class field round-trips exactly`() {
        val rows =
            listOf(
                WithNestedClass("alice", Address("Helsinki", "00100")),
                WithNestedClass("bob", Address("Turku", "20100")),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithNestedClass>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }

    private data class WithListOfNested(
        val name: String,
        val addresses: List<Address>,
    )

    @Test
    fun `List of nested data classes round-trips exactly -- struct and list recursion composing together`() {
        val rows =
            listOf(
                WithListOfNested("alice", listOf(Address("Helsinki", "00100"), Address("Espoo", "02100"))),
                WithListOfNested("bob", listOf(Address("Turku", "20100"))),
                WithListOfNested("carol", emptyList()),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithListOfNested>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }
}
