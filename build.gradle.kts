import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar
import org.gradle.api.file.DuplicatesStrategy

plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.kapt)
    alias(libs.plugins.kotlin.serialization)
    alias(libs.plugins.shadow)
    alias(libs.plugins.detekt)
    alias(libs.plugins.ktlint)
    id("java-library") // unlocks the `api` configuration, needed below + for publishing
    id("maven-publish") // required by JitPack — it runs `./gradlew publishToMavenLocal`
}

group = "io.github.eveliinavesala" // JitPack rewrites this to com.github.eveliinavesala at serve time,
// but Gradle still wants a real group for the generated POM.
version = "0.1.0"

// "jmh" source set — created BEFORE the dependencies block so its
// configurations (jmhImplementation, kaptJmh) exist when referenced there.
sourceSets {
    create("jmh") {
        kotlin.srcDir("src/jmh/kotlin")
        compileClasspath += sourceSets.main.get().output + configurations.runtimeClasspath.get()
        runtimeClasspath += output + compileClasspath
    }
}

dependencies {
    constraints {
        implementation(libs.commons.lang3) {
            because("Address security vulnerability in older versions of commons-lang3")
        }
        testImplementation(libs.commons.compress) {
            because("Address security vulnerabilities CVE-2024-25710 and CVE-2024-26308")
        }
        implementation(libs.netty.common) {
            because(
                "Address CVE-2024-47535 / CVE-2025-25193 (netty-common, fixed in 4.1.119+) — " +
                    "spark-connect-client-jvm pulls an older, vulnerable netty-common (4.1.118.Final) " +
                    "transitively via Spark Connect's gRPC transport, and arrow-memory-netty (used for " +
                    "decoding ML predict-path Arrow batches) would otherwise pull its own transitive " +
                    "version too — this constrains both to one patched version project-wide.",
            )
        }
        implementation(libs.netty.buffer) {
            because(
                "Align netty-buffer with the patched netty-common (4.1.134.Final) — " +
                    "Spark's transitive netty-buffer is 4.1.114.Final, and mixed-version netty " +
                    "artifacts are a real incompatibility risk; keep all netty artifacts on one " +
                    "patched line, matching the netty-common entry above.",
            )
        }
    }

    api(libs.spark.connect.client) {
        exclude(group = "org.slf4j", module = "jul-to-slf4j")
    }
    implementation(libs.kotlin.reflect)
    implementation(libs.kotlinx.datetime)
    // api: KSerializer<T> is a direct parameter type on schemaFor(...) and
    // toSerializableKotlinListInternal(...) — same compile-time exposure reasoning as above.
    api(libs.kotlinx.serialization.core)
    implementation(libs.kotlinx.serialization.json)

    // Decoding ExecutePlanResponse.arrow_batch (spark.kotlin.ml — real inference results).
    // Pinned to 18.1.0 to match the version Spark itself uses internally (confirmed via
    // Spark's own pom.xml's <arrow.version>) — spark-connect-client-jvm bundles Arrow too,
    // but shaded/relocated under org.sparkproject.*, so it's not usable directly; this is
    // our own unshaded copy of the real org.apache.arrow.* API. `implementation`, not
    // `testImplementation`: ArrowBatchDecoder lives in src/main now, not just test spikes.
    implementation(libs.arrow.vector)
    // arrow-vector only brings the abstract memory-management interface
    // (arrow-memory-core) — a concrete allocator implementation is a separate
    // dependency by Arrow's own design. Using -netty rather than -unsafe: this
    // pulls in io.netty:netty-common, which spark-connect-client-jvm already
    // depends on (4.1.118.Final, vulnerable to CVE-2024-47535/CVE-2025-25193 —
    // local-attack-vector, Windows-only DoS, fixed in 4.1.119+) — see the
    // netty-common entry in the constraints block above, which forces the whole
    // project to a patched version.
    implementation(libs.arrow.memory.netty)

    // Flow<FitProgress<M>> — spark.kotlin.ml's fit-progress reporting.
    implementation(libs.kotlinx.coroutines.core)

    testImplementation(libs.kotlin.test)
    testImplementation(libs.testcontainers.core)
    testImplementation(libs.testcontainers.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)

    // JMH microbenchmark harness (jmh source set only — never on main/test/published classpaths)
    "jmhImplementation"(libs.jmh.core)
    "kaptJmh"(libs.jmh.generator.annprocess)

    // Delta Lake for Unity Catalog tests
    testImplementation(libs.delta.lake)
}

tasks.processResources {
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}

// Demo source sets
//
// "demo"     — exploration / thesis illustration code (app/, classes/, collections/)
//              Depends on main library output + implementation runtime deps.
//              Not included in any library artifact.
//
// "demoTest" — tests for demo code (Idiomatic*Test, SparkETLTest, etc.)
//              Depends on demo output + test output (for SparkTestBase) + test runtime deps.
//              Run with: ./gradlew demoTest
//              NOT included in ./gradlew test (library tests only).
//
// "jmh"      — JMH microbenchmarks (constructor/getter call strategies).
//              Depends on main output + runtime deps. Not part of any published
//              artifact, `test`, or `benchmark` task. Run with: ./gradlew jmhRun
sourceSets {
    create("demo") {
        kotlin.srcDir("src/demo/kotlin")
        compileClasspath += sourceSets.main.get().output + configurations.runtimeClasspath.get()
        runtimeClasspath += output + compileClasspath
    }
    create("demoTest") {
        kotlin.srcDir("src/demo/test/kotlin")
        compileClasspath +=
            sourceSets.main.get().output + sourceSets["demo"].output + sourceSets.test.get().output +
            configurations.testRuntimeClasspath.get()
        runtimeClasspath += output + compileClasspath
    }
}

tasks.register<Test>("demoTest") {
    description = "Runs demo/exploration tests separately from library tests."
    group = "verification"
    testClassesDirs = sourceSets["demoTest"].output.classesDirs
    classpath = sourceSets["demoTest"].runtimeClasspath
    useJUnitPlatform()
    dependsOn(testFatJar)
    System.getenv("DOCKER_HOST")?.let {
        environment("DOCKER_HOST", it)
    }
    // When the UC stack is already running (make uc-up), pass UC_EXTERNAL=true so
    // UnityCatalogTestBase connects to it directly instead of starting a second compose stack.
    System.getenv("UC_EXTERNAL")?.let {
        environment("UC_EXTERNAL", it)
    }
    jvmArgs(
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    )
}

// Notebook fat JAR — bundles main library + full runtimeClasspath (Spark Connect, Arrow, gRPC, …)
// so demo notebooks only need a single @file:DependsOn. Output goes to notebooks/lib/ and is gitignored.
// Build: ./gradlew notebookFatJar
val notebookFatJar =
    tasks.register<ShadowJar>("notebookFatJar") {
        description =
            "Self-contained JAR for Kotlin notebook demos. Bundles Spark Connect client and all runtime dependencies."
        group = "build"
        archiveBaseName.set("spark-connect-kotlin-notebook")
        archiveClassifier.set("")
        archiveVersion.set("")
        destinationDirectory.set(file("notebooks/lib"))
        duplicatesStrategy = DuplicatesStrategy.EXCLUDE
        from(sourceSets.main.get().output)
        configurations = listOf(project.configurations.runtimeClasspath.get())
        mergeServiceFiles()
    }

// Optimized "test fat jar" - includes test classes but excludes provided dependencies
val testFatJar =
    tasks.register<ShadowJar>("testFatJar") {
        archiveClassifier.set("test-fat")
        duplicatesStrategy = DuplicatesStrategy.EXCLUDE
        dependsOn("compileDemoKotlin", "compileDemoTestKotlin")

        from(sourceSets.main.get().output)
        from(sourceSets.test.get().output)
        from(sourceSets["demo"].output)
        from(sourceSets["demoTest"].output)

        configurations = listOf(project.configurations.testRuntimeClasspath.get())

        dependencies {
            exclude(dependency("org.apache.spark:.*"))
            exclude(dependency("org.scala-lang:.*"))
            exclude(dependency("org.apache.arrow:.*"))
            exclude(dependency("org.apache.hadoop:.*"))
            exclude(dependency("io.netty:.*"))
            exclude(dependency("com.google.protobuf:.*"))
            exclude(dependency("org.slf4j:.*"))
            exclude(dependency("log4j:.*"))
            exclude(dependency("org.apache.logging.log4j:.*"))
            exclude(dependency("org.testcontainers:.*"))
            exclude(dependency("org.junit.jupiter:.*"))
            exclude(dependency("org.junit.platform:.*"))
            exclude(dependency("org.opentest4j:.*"))
        }
        mergeServiceFiles()
    }

tasks.test {
    dependsOn(testFatJar)
    useJUnitPlatform {
        excludeTags("benchmark")
    }
    System.getenv("DOCKER_HOST")?.let {
        environment("DOCKER_HOST", it)
    }
    jvmArgs(
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    )
}

tasks.register<Test>("benchmark") {
    description = "Runs @Tag(\"benchmark\") tests only."
    group = "verification"
    dependsOn(testFatJar)
    testClassesDirs =
        sourceSets.test
            .get()
            .output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        includeTags("benchmark")
    }
    // All benchmark tests share one SparkContainerManager singleton.
    // maxParallelForks = 1 ensures a single JVM process; forkEvery = 0 prevents
    // Gradle from forking a new JVM between test classes, which would create a
    // second SparkContainerManager instance and a second Spark container.
    maxParallelForks = 1
    forkEvery = 0
    System.getenv("DOCKER_HOST")?.let {
        environment("DOCKER_HOST", it)
    }
    jvmArgs(
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    )
    testLogging {
        events("passed", "failed")
        showStandardStreams = true
    }
}

// JMH microbenchmarks — run with ./gradlew jmhRun (add -PjmhArgs="regex -prof gc …").
// Measures per-row reflective constructor/getter strategies vs direct JVM calls;
// results land under build/jmh-results-*.txt. Purely measurement tooling.
tasks.register<JavaExec>("jmhRun") {
    description = "Runs the JMH microbenchmarks from the jmh source set (args via -PjmhArgs=\"…\")."
    group = "verification"
    dependsOn("jmhClasses")
    mainClass = "org.openjdk.jmh.Main"
    jvmArgs("-Xms64m", "-Xmx256m")
    classpath = sourceSets["jmh"].runtimeClasspath
    jvmArgs("--add-opens=java.base/java.nio=ALL-UNNAMED")
    args = ((project.findProperty("jmhArgs") as String?) ?: "")
        .split(" ")
        .filter { it.isNotBlank() }
}

kotlin {
    jvmToolchain(21)
}

// Detekt static analysis
detekt {
    buildUponDefaultConfig = true
    allRules = false
    autoCorrect = true
    config.setFrom("$projectDir/config/detekt/detekt.yml")
    baseline = file("$projectDir/config/detekt/baseline.xml")
}

dependencies {
    detektPlugins("io.gitlab.arturbosch.detekt:detekt-formatting:1.23.8")
}

// Shadow plugin auto-attaches a fat-jar variant to the `java` component whenever
// maven-publish is also applied. We only want the thin jar + transitive POM deps
// published (api/implementation, as configured above) — Skip the shadow variant explicitly.
shadow {
    addShadowVariantIntoJavaComponent = false
}

// Publishing — JitPack builds this by running `./gradlew publishToMavenLocal`.
// `from(components["java"])` only pulls in the `main` source set's output and its
// `api`/`implementation` dependency graph — demo/demoTest and the shadow fat jars
// are separate source sets/tasks and are not included here.
publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
        }
    }
}
