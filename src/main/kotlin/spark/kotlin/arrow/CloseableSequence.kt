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
 * A lazy `Sequence<T>` backed by live resources: an off-heap Arrow
 * [RootAllocator] and the IPC reader holding the server stream.
 *
 * **Resource semantics.** Resources are released in full when iteration runs
 * to exhaustion. If you stop iterating early — `.take(n)`, `.first()`,
 * exceptions mid-iteration — the allocator and stream are NOT released
 * automatically (sequence iterators cannot be closed from the outside).
 * For partial consumption always use `use { }`:
 *
 * ```
 * df.asSequence<Event>().use { it.take(10).toList() }
 * ```
 *
 * Each fresh `iterator()` call re-executes the query against Spark; calling
 * both `.count()` and `.toList()` on one sequence runs the query twice. This
 * mirrors the pre-existing `sequence{}`-based behavior.
 *
 * **After [close].** `close()` finishes the active iterator; a later
 * `iterator()` call starts a NEW execution (the finished iterator is not
 * reused), consistent with the re-execution semantics above. The sequence
 * object itself remains usable after close; only in-flight resources are
 * released. Callers who want strict single-use semantics should simply not
 * iterate after closing.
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

        /** Releases the active iterator's resources, if any. Safe to call multiple times. */
        override fun close() {
            active?.close()
        }    }

/**
 * A hand-written [Iterator] replacing the previous `sequence {}` builder, so
 * that the off-heap allocator, the IPC reader, AND the server-side response
 * stream can be closed explicitly via [Closeable.close] (SequenceScope
 * iterators offer no such hook). Resources are opened lazily on the first
 * [hasNext] call; [close] is idempotent and safe whether iteration never
 * started, stopped early, or ran to completion.
 *
 * Closing (or exhausting) the iterator also cancels the server-side
 * execution: the response iterator is a
 * `org.apache.spark.sql.connect.client.CloseableIterator` (AutoCloseable),
 * and [finish] closes it alongside the Arrow resources — previously the
 * bridge narrowed it to plain `Iterator` and the server job kept running
 * after early termination.
 */
@PublishedApi
internal abstract class ArrowDecodeIterator<T : Any>(
    // Nullable solely so pure unit tests (which override openResponses and
    // never touch Spark) can pass nulls; production subclasses always pass
    // real instances. Only the default openResponses() dereferences them.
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

    /**
     * Test-only view of the live allocator's byte count, or `null` once the
     * allocator has been closed (released entirely). Lets allocation-leak
     * tests assert zero residual off-heap bytes without exposing the
     * allocator itself.
     */
    @PublishedApi
    internal fun allocatedBytesForTest(): Long? = allocator?.allocatedMemory

    private var rowDecoder: ((Int) -> T)? = null
    private var rowCount = 0
    private var rowIndex = 0

    /** Resolves the per-row decode function for one fresh record batch. */
    protected abstract fun resolveRowDecoder(root: org.apache.arrow.vector.VectorSchemaRoot): (Int) -> T

    /**
     * Opens the server-side response stream. Seam for tests: a subclass can
     * override this to supply a recording `CloseableIterator` without any
     * Spark session, letting stream-cancellation be verified as a pure unit
     * test (no container).
     */
    protected open fun openResponses(): CloseableIterator<ExecutePlanResponse> =
        ArrowConnectBridge.sendRelation(spark!!, ArrowConnectBridge.relationOf(dataset!!))

    override fun hasNext(): Boolean {
        if (isFinished) return false
        if (!started) start()
        val reader = ipcReader!!
        // Empty batches (rowCount == 0) are possible; skip through them.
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
    }

    override fun next(): T {
        if (!hasNext()) throw NoSuchElementException()
        return rowDecoder!!(rowIndex++)
    }

    private fun start() {
        val alloc = RootAllocator(Long.MAX_VALUE)
        var stream: CloseableIterator<ExecutePlanResponse>? = null
        try {
            stream = openResponses()
            ipcReader = ConcatenatingIpcReader(alloc, chunksOf(stream))
        } catch (t: Throwable) {
            // Close whatever was obtained, in reverse order; both closes run
            // even if the first throws.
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

/** Wraps the raw Scala response iterator as a lazy Kotlin Iterator<ByteArray>, pulling and filtering exactly one chunk at a time. */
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
