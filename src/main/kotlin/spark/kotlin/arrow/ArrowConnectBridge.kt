package spark.kotlin.arrow

import org.apache.spark.connect.proto.ExecutePlanResponse
import org.apache.spark.connect.proto.Plan
import org.apache.spark.connect.proto.Relation
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connect.client.CloseableIterator
import org.apache.spark.sql.connect.client.SparkConnectClient

/**
 * Exposes the Connect-specific session client and dataset relation needed by the Arrow backend.
 * Direct method calls avoid reflection; runtime guards reject non-Connect receivers before casting.
 */
internal object ArrowConnectBridge {
    fun clientOf(session: SparkSession): SparkConnectClient {
        require(session.javaClass.name == "org.apache.spark.sql.connect.SparkSession") {
            "not a Spark Connect session: ${session.javaClass.name}"
        }
        return (session as org.apache.spark.sql.connect.SparkSession).client()
    }

    fun relationOf(dataset: Dataset<*>): Relation {
        require(dataset.javaClass.name == "org.apache.spark.sql.connect.Dataset") {
            "not a Spark Connect dataset: ${dataset.javaClass.name}"
        }
        return (dataset as org.apache.spark.sql.connect.Dataset<*>).plan().root
    }

    fun sendRelation(
        session: SparkSession,
        relation: Relation,
    ): CloseableIterator<ExecutePlanResponse> = clientOf(session).execute(Plan.newBuilder().setRoot(relation).build())
}
