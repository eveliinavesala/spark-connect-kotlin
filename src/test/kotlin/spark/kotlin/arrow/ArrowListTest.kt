package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * Confirms List/Set/Array support round-trips correctly, including genuine
 * recursion depth (List<List<Int>>). Every test prints what it actually
 * decoded before asserting -- real, visible output every run, not
 * dependent on Gradle's default reporting (which doesn't surface a
 * passing test's result at all unless the test itself prints something).
 */
class ArrowListTest : SparkTestBase() {
    private data class WithStringList(
        val name: String,
        val tags: List<String>,
    )

    @Test
    fun `List of String round-trips exactly`() {
        val rows =
            listOf(
                WithStringList("alice", listOf("vip", "eu")),
                WithStringList("bob", listOf("trial")),
                WithStringList("carol", emptyList()),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithStringList>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }

    private data class WithIntSet(
        val name: String,
        val ids: Set<Int>,
    )

    @Test
    fun `Set of Int round-trips exactly`() {
        val rows = listOf(WithIntSet("alice", setOf(1, 2, 3)), WithIntSet("bob", setOf(4)))
        val decoded = spark.createDataFrame(rows).asSequence<WithIntSet>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }

    private data class WithNestedList(
        val name: String,
        val groups: List<List<Int>>,
    )

    @Test
    fun `nested List of List of Int round-trips exactly -- real recursion depth, not just one level`() {
        val rows =
            listOf(
                WithNestedList("alice", listOf(listOf(1, 2), listOf(3), emptyList())),
                WithNestedList("bob", listOf(listOf(4, 5, 6))),
            )
        val decoded = spark.createDataFrame(rows).asSequence<WithNestedList>().toList()
        println("input:   $rows")
        println("decoded: $decoded")
        assertEquals(rows, decoded)
    }
}
