package ru.wilddisk

import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.application.log
import io.ktor.util.AttributeKey
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Duration
import java.util.Properties
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

data class ConsumedMessage(
    val topic: String,
    val key: String?,
    val value: String,
    val partition: Int,
    val offset: Long,
)

class ReceivedMessagesStore {
    private val messages = CopyOnWriteArrayList<ConsumedMessage>()

    fun add(record: ConsumerRecord<String, String>) {
        messages += ConsumedMessage(
            topic = record.topic(),
            key = record.key(),
            value = record.value(),
            partition = record.partition(),
            offset = record.offset(),
        )
    }

    fun snapshot(): List<ConsumedMessage> = messages.toList()
}

data class KafkaServices(
    val config: AppConfig,
    val producer: KafkaProducer<String, String>?,
    val receivedMessagesStore: ReceivedMessagesStore?,
)

val KafkaServicesKey = AttributeKey<KafkaServices>("kafka-services")

fun Application.configureKafka(config: AppConfig) {
    if (!config.kafkaEnabled) {
        attributes.put(KafkaServicesKey, KafkaServices(config, null, ReceivedMessagesStore()))
        log.info("Kafka is disabled for service='{}'", config.serviceName)
        return
    }

    val producer = KafkaProducer<String, String>(producerProperties(config))
    val receivedMessagesStore = ReceivedMessagesStore()

    attributes.put(KafkaServicesKey, KafkaServices(config, producer, receivedMessagesStore))

    val isRunning = AtomicBoolean(true)
    val consumerExecutor = Executors.newSingleThreadExecutor { runnable ->
        Thread(runnable, "kafka-${config.serviceName}-consumer").apply { isDaemon = true }
    }

    consumerExecutor.submit {
        KafkaConsumer<String, String>(consumerProperties(config)).use { consumer ->
            consumer.subscribe(listOf(config.incomingTopic))
            log.info(
                "Service='{}' subscribed to topic='{}' group='{}'",
                config.serviceName,
                config.incomingTopic,
                config.consumerGroup,
            )

            while (isRunning.get()) {
                val records = consumer.poll(Duration.ofSeconds(1))
                for (record in records) {
                    receivedMessagesStore.add(record)
                    log.info(
                        "Service='{}' consumed topic='{}' partition={} offset={} key='{}' value='{}'",
                        config.serviceName,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        record.key(),
                        record.value(),
                    )
                }
            }
        }
    }

    monitor.subscribe(ApplicationStopped) {
        isRunning.set(false)
        consumerExecutor.shutdownNow()
        consumerExecutor.awaitTermination(5, TimeUnit.SECONDS)
        producer.close(Duration.ofSeconds(5))
    }
}

private fun producerProperties(config: AppConfig) = Properties().apply {
    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
    put(ProducerConfig.CLIENT_ID_CONFIG, config.clientId)
    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
    put(ProducerConfig.ACKS_CONFIG, "all")
}

private fun consumerProperties(config: AppConfig) = Properties().apply {
    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
    put(ConsumerConfig.GROUP_ID_CONFIG, config.consumerGroup)
    put(ConsumerConfig.CLIENT_ID_CONFIG, config.clientId)
    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
}
