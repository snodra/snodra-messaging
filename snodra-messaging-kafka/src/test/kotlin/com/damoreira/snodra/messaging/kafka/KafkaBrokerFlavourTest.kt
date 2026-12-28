package com.damoreira.snodra.messaging.kafka

import com.damoreira.snodra.messaging.test.KafkaFlavour
import com.damoreira.snodra.messaging.test.SnodraContainers
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

/** The broker `SNODRA_KAFKA_TEST_FLAVOUR` names starts, and a record with a header goes through it and back. */
class KafkaBrokerFlavourTest {
    @Test
    fun `the broker the environment names starts and carries a record there and back`() {
        val expected = KafkaFlavour.fromEnvironment()
        SnodraContainers.kafkaBroker().use { broker ->
            assertEquals(expected, broker.flavour)
            assertEquals(KafkaFlavour.imageFromEnvironment(expected), broker.image)
            broker.start()
            val topic = "snodra.flavour." + UUID.randomUUID().toString().replace("-", "")
            Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers)).use { admin ->
                admin.createTopics(listOf(NewTopic(topic, 1, 1.toShort()))).all().get(30, TimeUnit.SECONDS)
            }
            KafkaProducer(
                mapOf<String, Any>(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers,
                    ProducerConfig.ACKS_CONFIG to "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG to true,
                ),
                StringSerializer(), StringSerializer(),
            ).use { producer ->
                val record = ProducerRecord(topic, "k", "hello ${broker.flavour.id}")
                record.headers().add(RecordHeader("id", "e1".toByteArray()))
                producer.send(record).get(30, TimeUnit.SECONDS)
            }
            KafkaConsumer(
                mapOf<String, Any>(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to broker.bootstrapServers),
                StringDeserializer(), StringDeserializer(),
            ).use { consumer ->
                val partition = TopicPartition(topic, 0)
                consumer.assign(listOf(partition))
                consumer.seekToBeginning(listOf(partition))
                val deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos()
                var records = consumer.poll(Duration.ofMillis(200))
                while (records.isEmpty && System.nanoTime() < deadline) records = consumer.poll(Duration.ofMillis(200))
                assertEquals(1, records.count(), "one record back from $topic within 30 s, got ${records.count()}")
                val record = records.first()
                assertEquals("hello ${expected.id}", record.value())
                assertEquals("e1", String(record.headers().lastHeader("id").value()))
            }
        }
    }
}
