plugins {
    java
}

repositories {
    mavenCentral()
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

val springBootVersion = "3.5.16"
val testcontainersVersion = "1.21.4"

dependencies {
    implementation(platform("org.springframework.boot:spring-boot-dependencies:$springBootVersion"))
    implementation("org.springframework.boot:spring-boot-starter-data-mongodb")

    testImplementation(platform("org.springframework.boot:spring-boot-dependencies:$springBootVersion"))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("io.github.midagedev:jongodb")
    testImplementation(platform("org.testcontainers:testcontainers-bom:$testcontainersVersion"))
    testImplementation("org.testcontainers:mongodb")
    testImplementation("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.add("-parameters")
}

// `gradle test -PbenchBackend=jongodb|testcontainers` runs the suite the usual way.
// The measured runs go through run.py, which launches the same classes directly.
tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    systemProperty("bench.backend", (findProperty("benchBackend") as String?) ?: "jongodb")
    systemProperty("bench.mongoImage", (findProperty("benchMongoImage") as String?) ?: "mongo:7.0")
    outputs.upToDateWhen { false }
}

// Writes the test runtime classpath and resolved versions so run.py can start plain `java` processes.
tasks.register("benchClasspath") {
    dependsOn("testClasses")
    val classpathFile = layout.buildDirectory.file("bench/classpath.txt")
    val versionsFile = layout.buildDirectory.file("bench/versions.properties")
    val runtimeClasspath = sourceSets["test"].runtimeClasspath
    // Declaring the classpath as an input makes Gradle build the jongodb jar from the included build.
    inputs.files(runtimeClasspath)
    outputs.files(classpathFile, versionsFile)
    outputs.upToDateWhen { false }
    doLast {
        val files = runtimeClasspath.files
        classpathFile.get().asFile.apply {
            parentFile.mkdirs()
            writeText(files.joinToString(File.pathSeparator) { it.absolutePath })
        }
        fun versionOf(prefix: String): String =
            files.map { it.name }
                .firstOrNull { Regex("^" + Regex.escape(prefix) + "-\\d.*\\.jar$").matches(it) }
                ?.removePrefix("$prefix-")?.removeSuffix(".jar") ?: "unknown"
        versionsFile.get().asFile.writeText(
            listOf(
                "springBoot=${versionOf("spring-boot")}",
                "springDataMongodb=${versionOf("spring-data-mongodb")}",
                "mongoDriver=${versionOf("mongodb-driver-sync")}",
                "testcontainers=${versionOf("testcontainers")}",
                "junitJupiter=${versionOf("junit-jupiter-api")}",
                "gradle=${gradle.gradleVersion}",
            ).joinToString("\n") + "\n"
        )
    }
}
