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
 * Serializes [root] as a self-contained Arrow IPC stream for a Spark local relation.
 * Writing directly to the [ByteString] output avoids an intermediate byte-array copy.
 * The payload contains the schema, one record batch, and the end-of-stream marker.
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
