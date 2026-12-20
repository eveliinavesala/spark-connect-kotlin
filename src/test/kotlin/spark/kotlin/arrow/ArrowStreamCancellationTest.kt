package spark.kotlin.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.IntVector
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.apache.spark.connect.proto.ExecutePlanResponse
import org.apache.spark.sql.connect.client.CloseableIterator
import org.sparkproject.com.google.protobuf.ByteString
import java.io.ByteArrayOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Pure unit tests (no Spark container) for the resource-lifecycle contract of
 * [ArrowDecodeIterator]: the server-side response stream — a real
 * `CloseableIterator`, AutoCloseable — must be closed on early close, on
 * exhaustion, exactly once, and never opened if close happens before the
 * first `hasNext()`. Regression tests for finding N2 (the bridge used to
 * narrow the stream to plain `Iterator`, so early termination leaked the
 * server-side execution).
 */
class ArrowStreamCancellationTest {
    /** Builds one self-contained IPC chunk (schema + one record batch) with a single Int column. */
    private fun ipcChunk(values: List<Int>): ByteArray {
        val allocator = RootAllocator(Long.MAX_VALUE)
        try {
            val schema = Schema(listOf(Field("id", FieldType.notNullable(ArrowType.Int(32, true)), null)))
            val root = VectorSchemaRoot.create(schema, allocator)
            root.use { r ->
                val vector = r.getVector("id") as IntVector
                vector.allocateNew(values.size)
                values.forEachIndexed { i, v -> vector.set(i, v) }
                vector.valueCount = values.size
                r.rowCount = values.size
                val out = ByteArrayOutputStream()
                ArrowStreamWriter(r, null, out).use { writer ->
                    writer.start()
                    writer.writeBatch()
                    writer.end()
                }
                return out.toByteArray()
            }
        } finally {
            allocator.close()
        }
    }

    private fun responseWith(chunk: ByteArray): ExecutePlanResponse =
        ExecutePlanResponse.newBuilder()
            .setArrowBatch(
                ExecutePlanResponse.ArrowBatch.newBuilder().setData(ByteString.copyFrom(chunk)),
            )
            .build()

    /** Minimal CloseableIterator over pre-built responses, recording close() calls. */
    private class RecordingStream(
        private val responses: List<ExecutePlanResponse>,
    ) : CloseableIterator<ExecutePlanResponse> {
        private var index = 0
        var closeCount = 0
            private set

        override fun hasNext(): Boolean = index < responses.size

        override fun next(): ExecutePlanResponse = responses[index++]

        override fun close() {
            closeCount++
        }
    }

    /** Decodes rows as the Int value of the single "id" column. */
    private class TestIterator(
        private val stream: RecordingStream,
    ) : ArrowDecodeIterator<Int>(null, null) {
        override fun openResponses(): CloseableIterator<ExecutePlanResponse> = stream

        override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> Int {
            val vector = root.getVector("id") as IntVector
            return { rowIndex -> vector.get(rowIndex) }
        }
    }

    @Test
    fun `early close closes the response stream exactly once`() {
        val stream = RecordingStream(listOf(responseWith(ipcChunk(listOf(1, 2, 3)))))
        val iterator = TestIterator(stream)

        assertTrue(iterator.hasNext())
        assertEquals(1, iterator.next())
        iterator.close()
        iterator.close() // idempotent

        assertEquals(1, stream.closeCount)
        assertTrue(iterator.isFinished)
        assertFalse(iterator.hasNext())
    }

    @Test
    fun `exhaustion closes the response stream exactly once`() {
        val stream = RecordingStream(listOf(responseWith(ipcChunk(listOf(10, 20)))))
        val iterator = TestIterator(stream)

        assertEquals(listOf(10, 20), iterator.asSequence().toList())
        assertFalse(iterator.hasNext())

        assertEquals(1, stream.closeCount)
        assertTrue(iterator.isFinished)
    }

    @Test
    fun `close before any iteration never opens the stream`() {
        var openCount = 0
        val stream = RecordingStream(listOf(responseWith(ipcChunk(listOf(1)))))
        val iterator =
            object : ArrowDecodeIterator<Int>(null, null) {
                override fun openResponses(): CloseableIterator<ExecutePlanResponse> {
                    openCount++
                    return stream
                }

                override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> Int = { 0 }
            }

        iterator.close()

        assertEquals(0, openCount)
        assertEquals(0, stream.closeCount)
        assertTrue(iterator.isFinished)
    }

    @Test
    fun `multi-chunk stream decodes every row then closes`() {
        val stream =
            RecordingStream(
                listOf(
                    responseWith(ipcChunk(listOf(1, 2))),
                    responseWith(ipcChunk(listOf(3, 4, 5))),
                ),
            )
        val iterator = TestIterator(stream)

        assertEquals(listOf(1, 2, 3, 4, 5), iterator.asSequence().toList())
        assertEquals(1, stream.closeCount)
    }

    @Test
    fun `sequence close finishes the active iterator and later iteration starts a fresh execution`() {
        var created = 0
        val streams = mutableListOf<RecordingStream>()
        val sequence =
            CloseableSequence {
                created++
                val stream = RecordingStream(listOf(responseWith(ipcChunk(listOf(1)))))
                streams += stream
                TestIterator(stream)
            }

        val first = sequence.iterator()
        assertTrue(first.hasNext())
        sequence.close()
        assertEquals(1, streams[0].closeCount)

        // N1 contract: the sequence stays usable; a later iterator() is a NEW
        // execution (finished iterators are never reused), and the old stream
        // is not double-closed.
        val second = sequence.iterator()
        assertEquals(listOf(1), second.asSequence().toList())
        assertEquals(2, created)
        assertEquals(1, streams[0].closeCount)
        assertEquals(1, streams[1].closeCount)
    }
}
