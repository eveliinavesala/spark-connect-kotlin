package spark.kotlin.arrow

import org.apache.arrow.memory.RootAllocator
import org.apache.spark.connect.proto.ExecutePlanResponse
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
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
        }
    }

/**
 * A hand-written [Iterator] replacing the previous `sequence {}` builder, so
 * that the off-heap allocator and the IPC reader can be closed explicitly via
 * [Closeable.close] (SequenceScope iterators offer no such hook). Resources
 * are opened lazily on the first [hasNext] call; [close] is idempotent and
 * safe whether iteration never started, stopped early, or ran to completion.
 */
@PublishedApi
internal abstract class ArrowDecodeIterator<T : Any>(
    private val dataset: Dataset<Row>,
    private val spark: SparkSession,
) : Iterator<T>, Closeable {
    private var allocator: RootAllocator? = null
    private var ipcReader: ConcatenatingIpcReader? = null
    private var started = false

    /** True once the stream is exhausted or [close] was called. */
    var isFinished = false
        private set

    private var rowDecoder: ((Int) -> T)? = null
    private var rowCount = 0
    private var rowIndex = 0

    /** Resolves the per-row decode function for one fresh record batch. */
    protected abstract fun resolveRowDecoder(root: org.apache.arrow.vector.VectorSchemaRoot): (Int) -> T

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
        try {
            val relation = ArrowConnectBridge.relationOf(dataset)
            val responses = ArrowConnectBridge.sendRelation(spark, relation)
            ipcReader = ConcatenatingIpcReader(alloc, chunksOf(responses))
        } catch (t: Throwable) {
            alloc.close()
            throw t
        }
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
            allocator?.close()
            ipcReader = null
            allocator = null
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
