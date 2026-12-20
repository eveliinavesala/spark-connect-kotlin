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
 * A minimal ArrowReader that concatenates multiple self-contained IPC-stream
 * byte chunks into one continuous logical stream: reads the schema once,
 * from the first chunk, then loads every chunk's record batch into the SAME
 * VectorSchemaRoot, rather than allocating a fresh root per chunk.
 *
 * Takes an Iterator<ByteArray>, not a List<ByteArray> -- chunks are pulled
 * one at a time, on demand, not materialized upfront. This is what makes
 * the lazy asSequence() genuinely lazy: the caller can supply an
 * iterator that pulls the next network response only when this reader
 * actually asks for the next chunk, rather than draining the whole result
 * set into memory before decoding starts. The eager .toList()
 * still works the same way underneath (built on the lazy sequence,
 * .toList()'d), just with an iterator over an already-fully-drained list.
 *
 * Same technique Spark's own internal, shaded ConcatenatingArrowStreamReader/
 * MessageIterator use -- reimplemented on plain, public Arrow types since
 * Spark's shaded copy (org.sparkproject.org.apache.arrow.*) is a genuinely
 * different, incompatible type hierarchy from this project's own dependency,
 * confirmed by a real compile failure when the two were mixed directly.
 *
 * loadNextBatch() accesses vectorSchemaRoot before ever calling
 * loadRecordBatch() -- ArrowReader's internal VectorLoader is only
 * initialized as a side effect of the base class's own getVectorSchemaRoot()
 * being called for the first time; calling loadRecordBatch() before that
 * throws a real NullPointerException ("this.loader is null"), confirmed by
 * an earlier version's actual stack trace, not anticipated up front.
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
