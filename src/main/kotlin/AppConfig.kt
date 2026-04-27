package ru.wilddisk

import io.ktor.server.config.ApplicationConfig

data class AppConfig(
    val serviceName: String,
    val port: Int,
    val kafkaEnabled: Boolean,
    val bootstrapServers: String,
    val incomingTopic: String,
    val outgoingTopic: String,
    val consumerGroup: String,
    val clientId: String,
)

fun loadAppConfig(config: ApplicationConfig): AppConfig {
    return AppConfig(
        serviceName = config.property("service.name").getString(),
        port = config.property("ktor.deployment.port").getString().toInt(),
        kafkaEnabled = config.property("kafka.enabled").getString().toBoolean(),
        bootstrapServers = config.property("kafka.bootstrapServers").getString(),
        incomingTopic = config.property("kafka.incomingTopic").getString(),
        outgoingTopic = config.property("kafka.outgoingTopic").getString(),
        consumerGroup = config.property("kafka.consumerGroup").getString(),
        clientId = config.property("kafka.clientId").getString(),
    )
}
