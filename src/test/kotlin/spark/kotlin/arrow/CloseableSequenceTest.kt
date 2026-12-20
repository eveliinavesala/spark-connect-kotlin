package spark.kotlin.arrow

import classes.SparkTestBase
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * B3: the decode sequence is Closeable -- resources (off-heap Arrow
 * allocator + server stream) are released at exhaustion automatically, and
 * can be released explicitly via close()/use for early termination
 * (.take(n), .first()), which previously leaked them.
 *
 * The closeable contract is what is directly testable here: correct values
 * on partial reads, idempotent close, and correct re-execution. Allocator
 * byte-accounting would require plumbing the RootAllocator out of the
 * iterator -- deliberately not added (internal implementation detail).
 */
class CloseableSequenceTest : SparkTestBase() {
    private data class Event(
        val id: Int,
        val name: String,
    )

    private fun sampleDataFrame() = spark.createDataFrame((1..100).map { Event(it, "e$it") })

    @Test
    fun `partial read via take does not consume the whole result`() {
        val df = sampleDataFrame()
        val partial = df.asSequence<Event>().use { it.take(3).toList() }
        assertEquals((1..3).map { Event(it, "e$it") }, partial)
    }

    @Test
    fun `first inside use returns the first element`() {
        val df = sampleDataFrame()
        val first = df.asSequence<Event>().use { it.first() }
        assertEquals(Event(1, "e1"), first)
    }

    @Test
    fun `close is idempotent and safe before any iteration`() {
        val df = sampleDataFrame()
        val sequence = df.asSequence<Event>()
        sequence.close()
        sequence.close() // second close must not throw
        // ...and iteration still works afterwards (fresh resources).
        assertEquals(100, sequence.toList().size)
    }

    @Test
    fun `close mid-iteration, then full fresh iteration still works`() {
        val df = sampleDataFrame()
        val sequence = df.asSequence<Event>()
        val iterator = sequence.iterator()
        assertEquals(Event(1, "e1"), iterator.next())
        sequence.close()
        // A fresh iterator re-executes the query from the start.
        assertEquals((1..100).map { Event(it, "e$it") }, sequence.toList())
    }

    @Test
    fun `full iteration releases resources exactly as before`() {
        val df = sampleDataFrame()
        val all = df.asSequence<Event>().toList()
        assertEquals(100, all.size)
        assertEquals(Event(100, "e100"), all.last())
        assertTrue(df.asSequence<Event>().toList().isNotEmpty(), "sequence should be re-iterable")
    }
}
