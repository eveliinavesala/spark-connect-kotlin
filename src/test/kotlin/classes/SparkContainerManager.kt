package classes

import org.apache.spark.sql.SparkSession
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.MountableFile
import java.io.File
import java.time.Duration

/**
 * A true singleton object to manage a single, shared Spark container and SparkSession
 * for the entire test suite (both Kotlin and Java).
 */
object SparkContainerManager {
    private val projectRoot = System.getProperty("user.dir")

    val sparkContainer: GenericContainer<*> by lazy {
        println("--- Starting single Spark container for the test suite ---")
        // Use the image name defined in the Makefile
        GenericContainer("spark-server:latest")
            .withExposedPorts(15002)
            .withCopyToContainer(
                MountableFile.forClasspathResource("data"),
                "/data",
            ).withCommand(
                "bash",
                "-c",
                "/opt/spark/bin/spark-submit " +
                    "--class org.apache.spark.sql.connect.service.SparkConnectServer " +
                    "--master local[*] " +
                    "--conf spark.connect.grpc.binding.port=15002 " +
                    "/opt/spark/jars/spark-connect_*.jar",
            ).waitingFor(
                Wait
                    .forLogMessage(".*Spark Connect server started.*", 1)
                    .withStartupTimeout(Duration.ofMinutes(2)),
            ).apply { start() }
    }

    // Singleton SparkSession
    val sparkSession: SparkSession by lazy {
        val session =
            SparkSession
                .builder()
                .remote("sc://localhost:${sparkContainer.getMappedPort(15002)}")
                .getOrCreate()

        // Add the test fat jar as an artifact. Glob rather than hardcode the version
        // string here — a hardcoded "-1.0-" previously drifted out of sync with the
        // real project version in build.gradle.kts (0.1.0) and silently pointed at a
        // jar that no longer existed after any `clean`.
        val jarFile =
            File(projectRoot, "build/libs")
                .listFiles { f -> f.name.startsWith("spark-connect-kotlin-") && f.name.endsWith("-test-fat.jar") }
                ?.firstOrNull()

        if (jarFile != null && jarFile.exists()) {
            session.addArtifact(jarFile.toURI())
        } else {
            error("Test fat JAR not found in build/libs. Please run the 'testFatJar' task.")
        }
        session
    }
}
