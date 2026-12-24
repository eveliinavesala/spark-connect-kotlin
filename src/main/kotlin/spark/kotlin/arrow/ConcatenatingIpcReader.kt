package spark.kotlin.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.ipc.ReadChannel
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import org.apache.arrow.vector.ipc.message.MessageChannelReader
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.types.pojo.Schema
import java.io.ByteArrayInputStream
import java.io.IOException
import java.nio.channels.Channels

/**
 * Reads self-contained Arrow IPC streams as consecutive batches in one [org.apache.arrow.vector.VectorSchemaRoot].
 * Reusing the root avoids per-chunk vector allocation, while lazy chunk consumption avoids buffering
 * the complete response before decoding. The first chunk supplies the schema; later chunks supply batches.
 *
 * [loadNextBatch] accesses `vectorSchemaRoot` before loading a batch because that access initializes
 * the base reader's vector loader.
 */
internal class ConcatenatingIpcReader(
    allocator: BufferAllocator,
    private val chunks: Iterator<ByteArray>,
) : ArrowReader(allocator) {
    private var totalBytesRead = 0L
    private var pendingFirstBatch: ArrowRecordBatch? = null

    override fun readSchema(): Schema {
        require(chunks.hasNext()) { "no chunks to read a schema from" }
        val firstChunk = chunks.next()
        val channel = ReadChannel(Channels.newChannel(ByteArrayInputStream(firstChunk)))
        val messageReader = MessageChannelReader(channel, allocator)
        try {
            val schemaResult = messageReader.readNext() ?: throw IOException("Unexpected end of input. Missing schema.")
            val schema = MessageSerializer.deserializeSchema(schemaResult.message)
            val batchResult = messageReader.readNext()
            pendingFirstBatch =
                batchResult?.let {
                    MessageSerializer.deserializeRecordBatch(it.message, it.bodyBuffer ?: allocator.empty)
                }
            totalBytesRead += firstChunk.size
            return schema
        } finally {
            // The reader/channel are per-chunk wrappers over an in-memory byte
            // array; close them for hygiene. The body buffer is NOT closed
            // here: ownership transfers into the deserialized ArrowRecordBatch
            // (same ownership rule as Arrow's own ArrowStreamReader).
            messageReader.close()
        }
    }

    override fun loadNextBatch(): Boolean {
        val root = vectorSchemaRoot

        pendingFirstBatch?.let { batch ->
            pendingFirstBatch = null
            try {
                loadRecordBatch(batch)
            } catch (t: Throwable) {
                batch.close()
                throw t
            }
            if (root.rowCount > 0) return true
        }
        while (chunks.hasNext()) {
            val bytes = chunks.next()
            val channel = ReadChannel(Channels.newChannel(ByteArrayInputStream(bytes)))
            val messageReader = MessageChannelReader(channel, allocator)
            try {
                // Each chunk re-declares its own (identical) schema; only the
                // first chunk's schema is used to build the shared root.
                messageReader.readNext() ?: continue
                val batchResult = messageReader.readNext() ?: continue
                totalBytesRead += bytes.size
                val recordBatch = MessageSerializer.deserializeRecordBatch(batchResult.message, batchResult.bodyBuffer ?: allocator.empty)
                try {
                    loadRecordBatch(recordBatch)
                } catch (t: Throwable) {
                    // loadRecordBatch failed before taking ownership of the
                    // batch's buffers — close it so they don't leak.
                    recordBatch.close()
                    throw t
                }
                if (root.rowCount > 0) {
                    return true
                }
            } finally {
                messageReader.close()
            }
        }
        return false
    }

    override fun bytesRead(): Long = totalBytesRead

    override fun closeReadSource() {
        // no external resource beyond the in-memory byte arrays to release
    }
}
