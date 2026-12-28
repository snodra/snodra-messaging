package com.damoreira.snodra.messaging.test

import com.github.dockerjava.api.command.InspectContainerResponse
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startable
import org.testcontainers.utility.DockerImageName
import java.time.Duration

/**
 * The Kafka-compatible broker a test runs against. `SNODRA_KAFKA_TEST_FLAVOUR` names it (`apache`, the default, or
 * `redpanda`); `SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned [defaultImage].
 */
enum class KafkaFlavour(val id: String, val defaultImage: String) {
    APACHE("apache", SnodraContainers.KAFKA_IMAGE),
    REDPANDA("redpanda", SnodraContainers.REDPANDA_IMAGE),
    ;

    companion object {
        const val FLAVOUR_VARIABLE = "SNODRA_KAFKA_TEST_FLAVOUR"
        const val IMAGE_VARIABLE = "SNODRA_KAFKA_TEST_IMAGE"

        /** The flavour [value] names; null or blank is [APACHE]. Anything else fails with the accepted names. */
        fun of(value: String?): KafkaFlavour {
            if (value.isNullOrBlank()) return APACHE
            return entries.firstOrNull { it.id == value.trim().lowercase() }
                ?: throw IllegalArgumentException(
                    "$FLAVOUR_VARIABLE='$value' names no Kafka test broker: use one of ${entries.joinToString { it.id }}",
                )
        }

        /** The flavour `SNODRA_KAFKA_TEST_FLAVOUR` names (default [APACHE]). */
        fun fromEnvironment(): KafkaFlavour = of(System.getenv(FLAVOUR_VARIABLE))

        /** The image `SNODRA_KAFKA_TEST_IMAGE` names, else [flavour]'s [defaultImage]. */
        fun imageFromEnvironment(flavour: KafkaFlavour = fromEnvironment()): String =
            System.getenv(IMAGE_VARIABLE)?.takeIf { it.isNotBlank() }?.trim() ?: flavour.defaultImage
    }
}

/**
 * An unstarted Kafka-compatible broker of one node (replication factor 1) for tests: [container] runs [image] of [flavour], and
 * [bootstrapServers] is the address a client on the host connects to once it started. See [SnodraContainers.kafkaBroker].
 */
class KafkaBroker internal constructor(
    val flavour: KafkaFlavour,
    val image: String,
    val container: GenericContainer<*>,
    private val bootstrap: () -> String,
) : Startable {
    /** `host:port` of the broker's Kafka listener, as advertised to clients on the host. */
    val bootstrapServers: String get() = bootstrap()

    override fun start() = container.start()

    override fun stop() = container.stop()

    companion object {
        internal fun of(flavour: KafkaFlavour, image: String): KafkaBroker = when (flavour) {
            KafkaFlavour.APACHE -> {
                val container = KafkaContainer(dockerImageName(image).asCompatibleSubstituteFor("apache/kafka")).withReuse(true)
                KafkaBroker(flavour, image, container) { container.bootstrapServers }
            }
            KafkaFlavour.REDPANDA -> {
                val container = RedpandaTestContainer(dockerImageName(image)).withReuse(true)
                KafkaBroker(flavour, image, container) { container.bootstrapServers }
            }
        }

        /**
         * Docker pulls `name:tag@sha256:…` by its digest; Testcontainers' parser does not accept the tag next to the digest, so
         * the tag (documentation only once a digest pins the image) is dropped.
         */
        internal fun dockerImageName(image: String): DockerImageName {
            val at = image.indexOf("@sha256:")
            if (at < 0) return DockerImageName.parse(image)
            val name = image.substring(0, at)
            val tag = name.lastIndexOf(':')
            val unversioned = if (tag > name.lastIndexOf('/')) name.substring(0, tag) else name
            return DockerImageName.parse(unversioned + image.substring(at))
        }
    }
}

/**
 * Redpanda in development-container mode on one core: the Kafka listener on 9092, advertised as the host and mapped port a test
 * connects to, which exist only once the container started; the start script waits for them.
 */
private class RedpandaTestContainer(image: DockerImageName) : GenericContainer<RedpandaTestContainer>(image) {
    init {
        withExposedPorts(KAFKA_PORT)
        withCreateContainerCmdModifier { it.withEntrypoint("sh") }
        withCommand("-c", "until grep -qx '$SCRIPT_END' $SCRIPT 2>/dev/null; do sleep 0.1; done; exec sh $SCRIPT")
        waitingFor(Wait.forLogMessage(".*Successfully started Redpanda!.*", 1))
        withStartupTimeout(Duration.ofMinutes(3))
    }

    val bootstrapServers: String get() = "$host:${getMappedPort(KAFKA_PORT)}"

    override fun containerIsStarting(containerInfo: InspectContainerResponse) {
        super.containerIsStarting(containerInfo)
        val script = listOf(
            "exec /usr/bin/rpk redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned" +
                " --kafka-addr PLAINTEXT://0.0.0.0:$KAFKA_PORT --advertise-kafka-addr PLAINTEXT://$bootstrapServers",
            SCRIPT_END,
        ).joinToString("\n", postfix = "\n")
        copyFileToContainer(Transferable.of(script, 0b111_101_101), SCRIPT)
    }

    companion object {
        const val KAFKA_PORT = 9092
        const val SCRIPT = "/tmp/snodra-redpanda-start.sh"
        const val SCRIPT_END = "# snodra: end of script"
    }
}
