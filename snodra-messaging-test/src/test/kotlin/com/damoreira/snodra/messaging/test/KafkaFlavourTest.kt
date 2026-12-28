package com.damoreira.snodra.messaging.test

import org.junit.jupiter.api.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class KafkaFlavourTest {
    @Test
    fun `no flavour is Apache Kafka, and the names are read without regard to case or spaces`() {
        assertEquals(KafkaFlavour.APACHE, KafkaFlavour.of(null))
        assertEquals(KafkaFlavour.APACHE, KafkaFlavour.of(""))
        assertEquals(KafkaFlavour.APACHE, KafkaFlavour.of("apache"))
        assertEquals(KafkaFlavour.REDPANDA, KafkaFlavour.of(" Redpanda "))
    }

    @Test
    fun `an unknown flavour fails and names the variable and the accepted flavours`() {
        val error = assertFailsWith<IllegalArgumentException> { KafkaFlavour.of("pulsar") }
        assertContains(error.message!!, "SNODRA_KAFKA_TEST_FLAVOUR='pulsar'")
        assertContains(error.message!!, "apache, redpanda")
    }

    @Test
    fun `each flavour has its pinned image`() {
        assertEquals(SnodraContainers.KAFKA_IMAGE, KafkaFlavour.APACHE.defaultImage)
        assertEquals(
            "redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd",
            KafkaFlavour.REDPANDA.defaultImage,
        )
    }

    @Test
    fun `an image pinned by tag and digest is pulled by its digest`() {
        assertEquals(
            "redpandadata/redpanda@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd",
            KafkaBroker.dockerImageName(SnodraContainers.REDPANDA_IMAGE).asCanonicalNameString(),
        )
        assertEquals("apache/kafka:4.4.0", KafkaBroker.dockerImageName("apache/kafka:4.4.0").asCanonicalNameString())
        assertEquals(
            "localhost:5000/apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b",
            KafkaBroker.dockerImageName(
                "localhost:5000/apache/kafka:4.4.0@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b",
            ).asCanonicalNameString(),
        )
    }

    @Test
    fun `an Apache Kafka image from a mirror is accepted as Apache Kafka`() {
        // KafkaContainer refuses at construction an image it does not know as apache/kafka; nothing is pulled here.
        val broker = SnodraContainers.kafkaBroker(KafkaFlavour.APACHE, "mirror.example.com:5000/library/kafka:4.4.0")
        assertEquals("mirror.example.com:5000/library/kafka:4.4.0", broker.image)
    }
}
