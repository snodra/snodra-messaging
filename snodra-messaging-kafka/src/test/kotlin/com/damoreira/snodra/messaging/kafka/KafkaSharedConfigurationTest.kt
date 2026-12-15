package com.damoreira.snodra.messaging.kafka

import com.damoreira.snodra.messaging.config.SharedEnvironment
import com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration

/** The Kafka add-on's shared variables, and the security subset mapped onto the Java client's settings. */
class KafkaSharedConfigurationTest {
    private val runner = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, KafkaEventStoreAutoConfiguration::class.java))
        .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=orders", "snodra.messaging.hub.enabled=false")

    /** The variables [pairs] read as Boot reads them for an application. */
    private fun ApplicationContextRunner.withEnv(vararg pairs: Pair<String, String>) = withInitializer { context ->
        context.environment.propertySources.addFirst(
            SystemEnvironmentPropertySource("test-" + StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, mapOf<String, Any>(*pairs)),
        )
        SharedEnvironment().postProcessEnvironment(context.environment, SpringApplication())
    }

    private fun failure(runner: ApplicationContextRunner): String {
        var chain = ""
        runner.run { context -> chain = generateSequence(context.startupFailure as Throwable?) { it.cause }.joinToString(" | ") { it.message.orEmpty() } }
        assertTrue(chain.isNotEmpty(), "the context should have failed to start")
        return chain
    }

    @Test
    fun `every Kafka variable sets its property`(@TempDir dir: Path) {
        val secret = Files.writeString(dir.resolve("k"), "pw")
        val cert = Files.writeString(dir.resolve("c.pem"), "CERT")
        val key = Files.writeString(dir.resolve("c.key"), "KEY")
        runner.withEnv(
            "SNODRA_KAFKA_BOOTSTRAP_SERVERS" to "k1:9092,k2:9092",
            "SNODRA_KAFKA_SECURITY_PROTOCOL" to "sasl_ssl",
            "SNODRA_KAFKA_SASL_MECHANISM" to "SCRAM-SHA-256",
            "SNODRA_KAFKA_SASL_USERNAME" to "orders",
            "SNODRA_KAFKA_SASL_PASSWORD" to "pw",
            "SNODRA_KAFKA_TLS_CA_FILE" to "/etc/kafka-ca.pem",
            "SNODRA_KAFKA_ADMIN_TIMEOUT_MS" to "15000",
            "SNODRA_KAFKA_STATUS_REFRESH" to "2s",
            "SNODRA_KAFKA_MAX_POLL_RECORDS" to "50",
        ).run { context ->
            assertNull(context.startupFailure)
            val p = context.getBean(KafkaProperties::class.java)
            assertEquals("k1:9092,k2:9092", p.bootstrapServers)
            assertEquals("SASL_SSL", p.securityProtocol)
            assertEquals("SCRAM-SHA-256", p.sasl.mechanism)
            assertEquals("orders", p.sasl.username)
            assertEquals("pw", p.sasl.password)
            assertEquals(Path.of("/etc/kafka-ca.pem"), p.tls.caFile)
            assertEquals(Duration.ofSeconds(15), p.adminTimeout)
            assertEquals(Duration.ofSeconds(2), p.statusRefresh)
            assertEquals(50, p.maxPollRecords)
        }
        runner.withEnv("SNODRA_KAFKA_SASL_MECHANISM" to "PLAIN", "SNODRA_KAFKA_SASL_USERNAME" to "u", "SNODRA_KAFKA_SASL_PASSWORD_FILE" to secret.toString(), "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE" to cert.toString(), "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE" to key.toString())
            .run { context ->
                val p = context.getBean(KafkaProperties::class.java)
                assertNull(context.startupFailure)
                assertEquals(secret, p.sasl.passwordFile)
                assertEquals(cert, p.tls.clientCertFile)
                assertEquals(key, p.tls.clientKeyFile)
            }
    }

    @Test
    fun `the defaults, and a blank variable is unset`() {
        runner.withEnv(
            "SNODRA_KAFKA_BOOTSTRAP_SERVERS" to " ", "SNODRA_KAFKA_SECURITY_PROTOCOL" to "", "SNODRA_KAFKA_MAX_POLL_RECORDS" to "  ",
        ).run { context ->
            assertNull(context.startupFailure)
            val p = context.getBean(KafkaProperties::class.java)
            assertEquals("broker:19092", p.bootstrapServers)
            assertNull(p.securityProtocol)
            assertEquals(100, p.maxPollRecords)
            assertEquals(emptyMap<String, Any>(), p.toSettings().clientProperties, "the subset has no defaults of its own")
        }
    }

    @Test
    fun `a security protocol or SASL mechanism outside the list fails the startup naming the variable`() {
        val protocol = failure(runner.withEnv("SNODRA_KAFKA_SECURITY_PROTOCOL" to "TLS"))
        assertTrue("SNODRA_KAFKA_SECURITY_PROTOCOL" in protocol && "TLS" in protocol, protocol)
        val mechanism = failure(runner.withEnv("SNODRA_KAFKA_SASL_MECHANISM" to "GSSAPI"))
        assertTrue("SNODRA_KAFKA_SASL_MECHANISM" in mechanism && "GSSAPI" in mechanism, mechanism)
        val property = failure(runner.withPropertyValues("snodra.messaging.kafka.security-protocol=TLS"))
        assertTrue("snodra.messaging.kafka.security-protocol" in property, property)
    }

    @Test
    fun kafkaSecuritySubsetMapsToClientProperties(@TempDir dir: Path) {
        val ca = Files.writeString(dir.resolve("ca.pem"), "-----BEGIN CERTIFICATE-----\nCA\n-----END CERTIFICATE-----\n")
        val cert = Files.writeString(dir.resolve("client.pem"), "-----BEGIN CERTIFICATE-----\nLEAF\n-----END CERTIFICATE-----\n")
        val key = Files.writeString(dir.resolve("client.key"), "-----BEGIN PRIVATE KEY-----\nKEY\n-----END PRIVATE KEY-----\n")
        runner.withEnv(
            "SNODRA_KAFKA_SECURITY_PROTOCOL" to "SASL_SSL",
            "SNODRA_KAFKA_SASL_MECHANISM" to "SCRAM-SHA-512",
            "SNODRA_KAFKA_SASL_USERNAME" to "orders",
            "SNODRA_KAFKA_SASL_PASSWORD" to "p\"w\\d",
            "SNODRA_KAFKA_TLS_CA_FILE" to ca.toString(),
            "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE" to cert.toString(),
            "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE" to key.toString(),
        ).withPropertyValues("snodra.messaging.kafka.client-properties[client.id]=orders-client").run { context ->
            assertNull(context.startupFailure)
            val client = context.getBean(KafkaProperties::class.java).toSettings().clientProperties
            assertEquals("SASL_SSL", client["security.protocol"])
            assertEquals("SCRAM-SHA-512", client["sasl.mechanism"])
            assertEquals(
                "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"orders\" password=\"p\\\"w\\\\d\";",
                client["sasl.jaas.config"],
            )
            assertEquals("PEM", client["ssl.truststore.type"])
            assertEquals(ca.toString(), client["ssl.truststore.location"])
            assertEquals("PEM", client["ssl.keystore.type"])
            assertEquals(Files.readString(cert).trim(), client["ssl.keystore.certificate.chain"])
            assertEquals(Files.readString(key).trim(), client["ssl.keystore.key"])
            assertEquals("orders-client", client["client.id"], "the pass-through stays")
            val producer = context.getBean(KafkaProperties::class.java).toSettings().producerProperties()
            assertEquals("SASL_SSL", producer["security.protocol"], "every client gets the subset")
        }
        // PLAIN, and the password file winning over the password.
        val file = Files.writeString(dir.resolve("password"), "from-file\n")
        val plain = KafkaProperties(
            securityProtocol = "SASL_PLAINTEXT",
            sasl = KafkaProperties.Sasl(mechanism = "PLAIN", username = "u", password = "ignored", passwordFile = file),
        ).toSettings().clientProperties
        assertEquals("org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"from-file\";", plain["sasl.jaas.config"])
        assertFalse("ignored" in KafkaProperties(sasl = KafkaProperties.Sasl(mechanism = "PLAIN", username = "u", password = "ignored")).toString(), "the password never prints")
    }

    @Test
    fun `a subset variable and the same client setting in the pass-through fail the startup naming both, even when they agree`() {
        val cases = listOf(
            arrayOf("SNODRA_KAFKA_SECURITY_PROTOCOL" to "SSL") to "snodra.messaging.kafka.client-properties[security.protocol]=SSL",
            arrayOf("SNODRA_KAFKA_SASL_MECHANISM" to "PLAIN") to "snodra.messaging.kafka.client-properties[sasl.mechanism]=PLAIN",
            arrayOf("SNODRA_KAFKA_SASL_USERNAME" to "u", "SNODRA_KAFKA_SASL_PASSWORD" to "p", "SNODRA_KAFKA_SASL_MECHANISM" to "PLAIN") to "snodra.messaging.kafka.client-properties[sasl.jaas.config]=x",
            arrayOf("SNODRA_KAFKA_TLS_CA_FILE" to "/ca.pem") to "snodra.messaging.kafka.client-properties[ssl.truststore.location]=/ca.pem",
            arrayOf("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE" to "/c.pem", "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE" to "/c.key") to
                "snodra.messaging.kafka.client-properties[ssl.keystore.key]=x",
        )
        for ((variables, passThrough) in cases) {
            val message = failure(runner.withEnv(*variables).withPropertyValues(passThrough))
            val key = passThrough.substringAfter('[').substringBefore(']')
            assertTrue(variables.any { it.first in message } && "client-properties[$key]" in message, message)
            assertFalse("=x" in message || "\"p\"" in message, "never a value: $message")
        }
        // The Spring-property route as well.
        val spring = failure(
            runner.withPropertyValues("snodra.messaging.kafka.security-protocol=SSL", "snodra.messaging.kafka.client-properties[security.protocol]=SSL"),
        )
        assertTrue("snodra.messaging.kafka.security-protocol" in spring && "client-properties[security.protocol]" in spring, spring)
    }

    @Test
    fun `a SASL user without a password, or a client certificate without its key, fails the startup`(@TempDir dir: Path) {
        val noPassword = failure(runner.withEnv("SNODRA_KAFKA_SASL_USERNAME" to "u"))
        assertTrue("SNODRA_KAFKA_SASL_USERNAME" in noPassword && "SNODRA_KAFKA_SASL_PASSWORD" in noPassword, noPassword)
        val noMechanism = failure(runner.withEnv("SNODRA_KAFKA_SASL_USERNAME" to "u", "SNODRA_KAFKA_SASL_PASSWORD" to "p"))
        assertTrue("SNODRA_KAFKA_SASL_MECHANISM" in noMechanism, noMechanism)
        val noKey = failure(runner.withEnv("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE" to "/c.pem"))
        assertTrue("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE" in noKey && "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE" in noKey, noKey)
        val missing = dir.resolve("nope")
        val unreadable = runCatching {
            KafkaProperties(sasl = KafkaProperties.Sasl(mechanism = "PLAIN", username = "u", passwordFile = missing)).toSettings()
        }.exceptionOrNull()
        assertNotNull(unreadable)
        assertTrue(missing.toString() in unreadable!!.message!!, unreadable.message)
    }

    @Test
    fun `the old Kafka names are refused naming their replacements`() {
        for ((old, replacement) in listOf(
            "SNODRA_KAFKA_BOOTSTRAP" to "SNODRA_KAFKA_BOOTSTRAP_SERVERS",
            "SNODRA_KAFKA_TOPIC" to "SNODRA_EVENTS_SOURCE",
        )) {
            val message = failure(runner.withEnv(old to "x", replacement to "y"))
            assertTrue(old in message && replacement in message, message)
        }
    }

    @Test
    fun `the SASL password is masked in the actuator output in every form`() {
        runner.run { context ->
            val functions = context.getBeansOfType(org.springframework.boot.actuate.endpoint.SanitizingFunction::class.java).values
            for (key in listOf("snodra.messaging.kafka.sasl.password", "SNODRA_KAFKA_SASL_PASSWORD", "SNODRA_MESSAGING_KAFKA_SASL_PASSWORD")) {
                val masked = functions.any {
                    it.apply(org.springframework.boot.actuate.endpoint.SanitizableData(null, key, "v")).value ==
                        org.springframework.boot.actuate.endpoint.SanitizableData.SANITIZED_VALUE
                }
                assertTrue(masked, key)
            }
        }
    }
}
