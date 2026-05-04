package ru.wilddisk

import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.request.receiveText
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import org.apache.kafka.clients.producer.ProducerRecord
import java.util.concurrent.TimeUnit

fun Application.configureBidirectionalService() {
    val config = loadAppConfig(environment.config)

    configureKafka(config)

    routing {
        get("/") {
            call.respondText(
                """
                ${config.serviceName} is running on port ${config.port}
                Kafka: ${config.bootstrapServers}
                Incoming topic: ${config.incomingTopic}
                Outgoing topic: ${config.outgoingTopic}
                POST /messages/send?key=order-1&message=hello-1"
                GET /messages/received
                """.trimIndent()
            )
        }

        post("/messages/send") {
            val services = this@configureBidirectionalService.attributes[KafkaServicesKey]
            val message = call.request.queryParameters["message"]
                ?: call.receiveText().takeIf { it.isNotBlank() }

            if (message == null) {
                call.respondText(
                    "Provide a message via query param ?message=... or request body.",
                    status = HttpStatusCode.BadRequest,
                )
                return@post
            }

            val producer = services.producer
            if (producer == null) {
                call.respondText("Kafka producer is unavailable.", status = HttpStatusCode.ServiceUnavailable)
                return@post
            }

            val key = call.request.queryParameters["key"]
            val metadata = producer.send(ProducerRecord(config.outgoingTopic, key, message)).get(5, TimeUnit.SECONDS)

            call.respondText(
                """
                accepted
                service=${config.serviceName}
                topic=${metadata.topic()}
                partition=${metadata.partition()}
                offset=${metadata.offset()}
                key=${key ?: ""}
                message=$message
                """.trimIndent(),
                status = HttpStatusCode.Accepted,
            )
        }

        get("/messages/received") {
            val store = this@configureBidirectionalService.attributes[KafkaServicesKey].receivedMessagesStore
            if (store == null) {
                call.respondText("Consumer store is unavailable.", status = HttpStatusCode.ServiceUnavailable)
                return@get
            }

            val body = buildString {
                appendLine("service=${config.serviceName}")
                appendLine("incomingTopic=${config.incomingTopic}")
                appendLine("outgoingTopic=${config.outgoingTopic}")
                appendLine("messages:")
                store.snapshot().forEachIndexed { index, message ->
                    appendLine(
                        "${index + 1}. topic=${message.topic}, key=${message.key ?: ""}, partition=${message.partition}, offset=${message.offset}, value=${message.value}"
                    )
                }
            }.trimEnd()

            call.respondText(body)
        }
    }
}
