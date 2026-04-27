package ru.wilddisk

import io.ktor.client.request.get
import io.ktor.http.HttpStatusCode
import io.ktor.server.config.MapApplicationConfig
import io.ktor.server.testing.testApplication
import kotlin.test.*

class ServerTest {

    @Test
    fun `service1 root endpoint responds with 200`() = testApplication {
        environment {
            config = serviceConfig(
                serviceName = "service-1",
                port = "8080",
                incomingTopic = "service2-to-service1",
                outgoingTopic = "service1-to-service2",
                consumerGroup = "service-1-group",
                clientId = "service-1-client",
            )
        }
        application {
            configureBidirectionalService()
        }

        assertEquals(HttpStatusCode.OK, client.get("/").status)
    }

    @Test
    fun `service2 received endpoint responds with 200`() = testApplication {
        environment {
            config = serviceConfig(
                serviceName = "service-2",
                port = "8082",
                incomingTopic = "service1-to-service2",
                outgoingTopic = "service2-to-service1",
                consumerGroup = "service-2-group",
                clientId = "service-2-client",
            )
        }
        application {
            configureBidirectionalService()
        }

        assertEquals(HttpStatusCode.OK, client.get("/messages/received").status)
    }

    @Test
    fun `service1 received endpoint responds with 200`() = testApplication {
        environment {
            config = serviceConfig(
                serviceName = "service-1",
                port = "8080",
                incomingTopic = "service2-to-service1",
                outgoingTopic = "service1-to-service2",
                consumerGroup = "service-1-group",
                clientId = "service-1-client",
            )
        }
        application {
            configureBidirectionalService()
        }

        assertEquals(HttpStatusCode.OK, client.get("/messages/received").status)
    }

    private fun serviceConfig(
        serviceName: String,
        port: String,
        incomingTopic: String,
        outgoingTopic: String,
        consumerGroup: String,
        clientId: String,
    ) = MapApplicationConfig(
        "service.name" to serviceName,
        "ktor.deployment.port" to port,
        "kafka.enabled" to "false",
        "kafka.bootstrapServers" to "localhost:9092",
        "kafka.incomingTopic" to incomingTopic,
        "kafka.outgoingTopic" to outgoingTopic,
        "kafka.consumerGroup" to consumerGroup,
        "kafka.clientId" to clientId,
    )
}
