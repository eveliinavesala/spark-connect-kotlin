package spark.kotlin.arrow

import org.apache.spark.connect.proto.ExecutePlanResponse
import org.apache.spark.connect.proto.Plan
import org.apache.spark.connect.proto.Relation
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connect.client.CloseableIterator
import org.apache.spark.sql.connect.client.SparkConnectClient

/**
 * Access points to Spark Connect's client internals. No reflection needed:
 * `SparkSession.client()` and `Dataset.plan()` are public methods on the
 * connect-specific classes (verified with javap against
 * spark-connect-client-jvm_2.13-4.0.0.jar — Scala emits a public accessor
 * even for a private[sql] constructor val). The casts below are the only
 * coupling: they require the connect-specific subclasses, enforced by the
 * require() guards.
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
