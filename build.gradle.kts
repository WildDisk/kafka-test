
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(ktorLibs.plugins.ktor)
}

group = "ru.wilddisk"
version = "1.0.0-SNAPSHOT"

application {
    mainClass = "ru.wilddisk.Service1MainKt"
}

kotlin {
    jvmToolchain(21)
}
dependencies {
    implementation(ktorLibs.client.core)
    implementation(ktorLibs.server.config.yaml)
    implementation(ktorLibs.server.core)
    implementation(ktorLibs.server.netty)
    implementation(libs.kafka.clients)
    implementation(libs.flaxoos.ktorServerKafka)
    implementation(libs.logback.classic)

    testImplementation(kotlin("test"))
    testImplementation(ktorLibs.server.testHost)
}

tasks.register<JavaExec>("runService1") {
    group = "application"
    description = "Run bidirectional service1 on port 8080 using application-service1.yaml"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("ru.wilddisk.Service1MainKt")
}

tasks.register<JavaExec>("runService2") {
    group = "application"
    description = "Run bidirectional service2 on port 8082 using application-service2.yaml"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("ru.wilddisk.Service2MainKt")
}

tasks.register<Copy>("copyRuntimeLibs") {
    group = "build"
    description = "Copy runtime classpath jars for container image"
    from(configurations.runtimeClasspath)
    into(layout.buildDirectory.dir("runtime-libs"))
}
