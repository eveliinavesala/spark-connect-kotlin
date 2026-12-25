package spark.kotlin.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.spark.connect.proto.ExecutePlanResponse
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connect.client.CloseableIterator
import java.io.Closeable
import scala.collection.Iterator as ScalaIterator

/**
 * Lazily decodes Arrow responses while owning their allocator, IPC reader, and response stream.
 * Explicit ownership is necessary because stopping a [Sequence] early does not automatically close it.
 *
 * Each new iterator represents an independent Spark execution. Exhaustion releases its resources; partial iteration
 * requires [close], normally through `use`. A closed sequence can create another iterator.
 */
class CloseableSequence<T : Any>
    @PublishedApi
    internal constructor(
        private val iteratorFactory: () -> ArrowDecodeIterator<T>,
    ) : Sequence<T>, Closeable {
        private var active: ArrowDecodeIterator<T>? = null

        override fun iterator(): Iterator<T> {
            val current = active
            if (current != null && !current.isFinished) return current
            val fresh = iteratorFactory()
            active = fresh
            return fresh
        }

        /** Releases the active iterator, if present; repeated calls are idempotent. */
        override fun close() {
            active?.close()
        }
    }

/**
 * Iterates one Spark response stream with its Arrow allocator and IPC reader.
 * Deferring startup until [hasNext] avoids resource allocation for an uniterated sequence.
 * Exhaustion, a thrown exception during iteration, or [close] releases all resources and closes
 * the response stream to cancel execution.
 */
@PublishedApi
internal abstract class ArrowDecodeIterator<T : Any>(
    // Nullable so tests can supply controlled iterators; non-test constructors supply both.
    private val dataset: Dataset<Row>?,
    private val spark: SparkSession?,
) : Iterator<T>, Closeable {
    private var allocator: RootAllocator? = null
    private var ipcReader: ConcatenatingIpcReader? = null
    private var responseStream: CloseableIterator<ExecutePlanResponse>? = null
    private var started = false

    /** True once the stream is exhausted or [close] was called. */
    var isFinished = false
        private set

    /** Allocated bytes for leak tests; null after close makes allocator release observable. */
    @PublishedApi
    internal fun allocatedBytesForTest(): Long? = allocator?.allocatedMemory

    private var rowDecoder: ((Int) -> T)? = null
    private var rowCount = 0
    private var rowIndex = 0

    /** Resolves a decoder bound to the current batch's vectors so rows share field resolution. */
    protected abstract fun resolveRowDecoder(root: org.apache.arrow.vector.VectorSchemaRoot): (Int) -> T

    /** Opens the response stream. Override in tests to avoid a live Spark session. */
    protected open fun openResponses(): CloseableIterator<ExecutePlanResponse> =
        ArrowConnectBridge.sendRelation(spark!!, ArrowConnectBridge.relationOf(dataset!!))

    override fun hasNext(): Boolean {
        if (isFinished) return false
        if (!started) start()
        val reader = ipcReader!!
        try {
            // Empty batches carry no rows and are skipped.
            while (rowIndex >= rowCount) {
                if (reader.loadNextBatch()) {
                    val root = reader.vectorSchemaRoot
                    rowCount = root.rowCount
                    rowIndex = 0
                    if (rowCount > 0) rowDecoder = resolveRowDecoder(root)
                } else {
                    finish()
                    return false
                }
            }
            return true
        } catch (t: Throwable) {
            // Decoder resolution or stream loading failed; release all Arrow resources, then rethrow.
            finish()
            throw t
        }
    }

    override fun next(): T {
        if (!hasNext()) throw NoSuchElementException()
        return try {
            rowDecoder!!(rowIndex++)
        } catch (t: Throwable) {
            // Row decoding failed; release all Arrow resources, then rethrow the original exception.
            finish()
            throw t
        }
    }

    private fun start() {
        val alloc = RootAllocator(Long.MAX_VALUE)
        var stream: CloseableIterator<ExecutePlanResponse>? = null
        try {
            stream = openResponses()
            ipcReader = ConcatenatingIpcReader(alloc, chunksOf(stream))
        } catch (t: Throwable) {
            // Close both resources even if the first close fails.
            try {
                stream?.close()
            } finally {
                alloc.close()
            }
            throw t
        }
        responseStream = stream
        allocator = alloc
        started = true
    }

    override fun close() {
        if (!isFinished) finish()
    }

    private fun finish() {
        isFinished = true
        try {
            ipcReader?.close()
        } finally {
            try {
                responseStream?.close()
            } finally {
                allocator?.close()
                ipcReader = null
                responseStream = null
                allocator = null
            }
        }
    }
}

/** Lazily converts Arrow batch responses to byte chunks while ignoring unrelated response types. */
internal fun chunksOf(responses: ScalaIterator<ExecutePlanResponse>): Iterator<ByteArray> =
    object : Iterator<ByteArray> {
        private var nextChunk: ByteArray? = null

        private fun advance() {
            while (nextChunk == null && responses.hasNext()) {
                val response = responses.next()
                if (response.hasArrowBatch()) {
                    nextChunk = response.arrowBatch.data.toByteArray()
                }
            }
        }

        override fun hasNext(): Boolean {
            advance()
            return nextChunk != null
        }

        override fun next(): ByteArray {
            advance()
            val chunk = nextChunk ?: throw NoSuchElementException()
            nextChunk = null
            return chunk
        }
    }
