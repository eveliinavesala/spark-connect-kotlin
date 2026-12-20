package spark.kotlin.arrow

import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.VectorUnloader
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.arrow.vector.ipc.WriteChannel
import org.apache.arrow.vector.ipc.message.IpcOption
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.sparkproject.com.google.protobuf.ByteString
import java.nio.channels.Channels

/**
 * Serializes [root] to Arrow IPC streaming-format bytes, returned directly
 * as a ByteString -- matching Spark's own ArrowSerializer.serialize() exactly
 * (common/client/arrow/ArrowSerializer.scala), not just the byte sequence but
 * the actual construction mechanism: writes straight into a
 * ByteString.newOutput() stream, then .toByteString(), avoiding the extra
 * full-array copy an intermediate ByteArray + ByteString.copyFrom(...) would
 * cost. An earlier draft of this file did exactly that extra copy; corrected
 * here to mirror Spark's real, already-proven-efficient approach instead.
 *
 * The write sequence itself (schema message, one RecordBatch, end-of-stream
 * marker) is unchanged and still matches Spark's writeIpcStream precisely:
 *   1. MessageSerializer.serialize(channel, root.getSchema)
 *   2. MessageSerializer.serialize(channel, new VectorUnloader(root).getRecordBatch())
 *   3. ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT)
 */
internal fun serializeToArrowIpcByteString(root: VectorSchemaRoot): ByteString {
    val output = ByteString.newOutput()
    val channel = WriteChannel(Channels.newChannel(output))
    MessageSerializer.serialize(channel, root.schema)
    val recordBatch = VectorUnloader(root).recordBatch
    MessageSerializer.serialize(channel, recordBatch)
    recordBatch.close()
    ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT)
    return output.toByteString()
}
