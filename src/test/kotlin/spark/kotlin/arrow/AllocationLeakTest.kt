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
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * Pure unit tests (no Spark container) asserting the off-heap allocation
 * contract of [ArrowDecodeIterator]: after decoding — whether by full
 * exhaustion, by an early [close] after partial consumption, or by closing
 * after a row decoder threw mid-iteration — no Arrow allocator bytes remain.
 *
 * Residual-byte assertion: [ArrowDecodeIterator.allocatedBytesForTest]
 * returns the live allocator's byte count, or `null` once the allocator is
 * closed; `null` therefore counts as fully released (0 bytes).
 */
class AllocationLeakTest {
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

    /** Minimal CloseableIterator over pre-built responses. */
    private class RecordingStream(
        private val responses: List<ExecutePlanResponse>,
    ) : CloseableIterator<ExecutePlanResponse> {
        private var index = 0

        override fun hasNext(): Boolean = index < responses.size

        override fun next(): ExecutePlanResponse = responses[index++]

        override fun close() = Unit
    }

    /** Decodes rows as the Int value of the single "id" column. */
    private class TestIterator(
        stream: RecordingStream,
    ) : ArrowDecodeIterator<Int>(null, null) {
        private val responseStream = stream

        override fun openResponses(): CloseableIterator<ExecutePlanResponse> = responseStream

        override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> Int {
            val vector = root.getVector("id") as IntVector
            return { rowIndex -> vector.get(rowIndex) }
        }
    }

    /** Decoder whose per-row conversion throws once the batch has been resolved. */
    private class ThrowingIterator(
        stream: RecordingStream,
    ) : ArrowDecodeIterator<Int>(null, null) {
        private val responseStream = stream

        override fun openResponses(): CloseableIterator<ExecutePlanResponse> = responseStream

        override fun resolveRowDecoder(root: VectorSchemaRoot): (Int) -> Int = { _ ->
            throw IllegalStateException("boom")
        }
    }

    /** Residual live bytes: 0 once the allocator is closed (`null`). */
    private fun residualBytes(iterator: ArrowDecodeIterator<*>): Long = iterator.allocatedBytesForTest() ?: 0L

    @Test
    fun `full exhaustion releases all allocator bytes`() {
        val iterator = TestIterator(RecordingStream(listOf(responseWith(ipcChunk(listOf(1, 2, 3))))))

        assertEquals(listOf(1, 2, 3), iterator.asSequence().toList())
        assertTrue(iterator.isFinished)

        assertEquals(0L, residualBytes(iterator))
    }

    @Test
    fun `early close after one row releases all allocator bytes`() {
        val iterator = TestIterator(RecordingStream(listOf(responseWith(ipcChunk(listOf(1, 2, 3))))))

        assertTrue(iterator.hasNext())
        assertEquals(1, iterator.next())
        iterator.close()

        assertEquals(0L, residualBytes(iterator))
    }

    @Test
    fun `row decoder exception mid-iteration leaves resources for close - then close releases all bytes`() {
        val iterator = ThrowingIterator(RecordingStream(listOf(responseWith(ipcChunk(listOf(1, 2, 3))))))

        // The exception propagates out of next() without auto-release (per the
        // CloseableSequence KDoc, partial consumption must be closed explicitly).
        iterator.hasNext()
        assertFailsWith<IllegalStateException> { iterator.next() }

        // Explicit close must still release every allocated off-heap byte.
        iterator.close()

        assertEquals(0L, residualBytes(iterator))
    }
}
