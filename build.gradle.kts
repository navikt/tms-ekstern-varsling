import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    alias(managed.plugins.kotlin)
    alias(managed.plugins.tms.jarBundling)
    application
}

kotlin {
    jvmToolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

jarBundling {
    applicationName = "app"
    outputDirectory = "libs"
}

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven")
    maven {
        url = uri("https://github-package-registry-mirror.gc.nav.no/cached/maven-release")
    }
    mavenLocal()
}

dependencies {
    runtimeOnly(managed.kotlinLogging)
    runtimeOnly(managed.ktor.server.core)
    runtimeOnly(managed.ktor.server.statusPages)
    runtimeOnly(managed.ktor.server.auth)
    runtimeOnly(managed.ktor.client.contentNegotiation)
    runtimeOnly(managed.ktor.serialization.jackson)

    implementation(libs.avroSerializer)
    implementation(libs.doknotifikasjonAvro)

    implementation(managed.flyway.core)
    implementation(managed.flyway.postgres)
    implementation(managed.hikariCp)
    implementation(managed.jackson.datatypeJsr310)
    implementation(managed.kafka.clients)
    implementation(managed.kotliQuery)
    implementation(managed.ktor.server.netty)
    implementation(managed.ktor.server.html)
    implementation(managed.ktor.client.apache5)
    implementation(managed.logback.encoder)
    implementation(managed.postgresql)
    implementation(managed.tms.commonLib.utils)
    implementation(managed.tms.commonLib.kubernetes)
    implementation(managed.tms.commonLib.observability)
    implementation(managed.tms.commonLib.postgres)
    implementation(managed.tms.commonLib.teamLogger)
    implementation(managed.tms.kafka.application)
    implementation(managed.tms.kafka.producerUtils)
    implementation(managed.prometheus.metricsCore)
    implementation(managed.jackson.moduleKotlin)

    testImplementation(managed.junit.launcher)
    testImplementation(managed.junit.api)
    testImplementation(managed.junit.engine)
    testImplementation(managed.mockk)
    testImplementation(managed.testContainers.postgresql)
    testImplementation(managed.kotest.runner)
    testImplementation(managed.kotest.assertion)
}

application {
    mainClass.set("no.nav.tms.ekstern.varsling.ApplicationKt")
}

tasks {
    withType<Test> {
        useJUnitPlatform()
        testLogging {
            exceptionFormat = TestExceptionFormat.FULL
            events("passed", "skipped", "failed")
        }
    }
}
