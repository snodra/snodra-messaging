package com.damoreira.snodra.messaging.rabbitmq

import com.damoreira.snodra.messaging.config.SharedEnvironment
import com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.SpringApplication
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import java.nio.file.Path
import java.time.Duration

/** The RabbitMQ Streams add-on's shared variables, its timings among them (once constants). */
class RabbitSharedConfigurationTest {
    private val runner = ApplicationContextRunner()
        .withUserConfiguration(PropertiesOnly::class.java)
        .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=orders")

    @org.springframework.context.annotation.Configuration(proxyBeanMethods = false)
    @org.springframework.boot.context.properties.EnableConfigurationProperties(RabbitProperties::class)
    class PropertiesOnly

    private fun ApplicationContextRunner.withEnv(vararg pairs: Pair<String, String>) = withInitializer { context ->
        context.environment.propertySources.addFirst(
            SystemEnvironmentPropertySource("test-" + StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, mapOf<String, Any>(*pairs)),
        )
        SharedEnvironment().postProcessEnvironment(context.environment, SpringApplication())
    }

    @Test
    fun `every RabbitMQ variable sets its property`() {
        runner.withEnv(
            "SNODRA_RABBITMQ_HOSTS" to "rabbit-1, rabbit-2:5553",
            "SNODRA_RABBITMQ_PORT" to "5560",
            "SNODRA_RABBITMQ_VIRTUAL_HOST" to "/orders",
            "SNODRA_RABBITMQ_USERNAME" to "orders",
            "SNODRA_RABBITMQ_PASSWORD" to "pw",
            "SNODRA_RABBITMQ_PASSWORD_FILE" to "/run/secrets/r",
            "SNODRA_RABBITMQ_TLS" to "yes",
            "SNODRA_RABBITMQ_TLS_CA_FILE" to "/etc/r-ca.pem",
            "SNODRA_RABBITMQ_LOAD_BALANCER" to "on",
            "SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES" to "500",
            "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS" to "2000",
            "SNODRA_RABBITMQ_CONFIRM_TIMEOUT" to "45s",
            "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS" to "20000",
            "SNODRA_RABBITMQ_STATUS_REFRESH" to "3s",
            "SNODRA_RABBITMQ_MANAGEMENT_URL" to "https://rabbit:15671",
            "SNODRA_RABBITMQ_MANAGEMENT_USERNAME" to "admin",
            "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD" to "apw",
            "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE" to "/run/secrets/m",
            "SNODRA_RABBITMQ_MANAGEMENT_CA_FILE" to "/etc/m-ca.pem",
            "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS" to "8000",
        ).run { context ->
            assertNull(context.startupFailure)
            val p = context.getBean(RabbitProperties::class.java)
            assertEquals(listOf("rabbit-1", "rabbit-2:5553"), p.hosts)
            assertEquals(5560, p.port)
            assertEquals("/orders", p.virtualHost)
            assertEquals("orders", p.username)
            assertEquals("pw", p.password)
            assertEquals(Path.of("/run/secrets/r"), p.passwordFile)
            assertEquals(true, p.tls)
            assertEquals(Path.of("/etc/r-ca.pem"), p.tlsCaFile)
            assertEquals(true, p.loadBalancer)
            assertEquals(500L, p.offsetStoreMessages)
            assertEquals(Duration.ofSeconds(2), p.offsetStoreInterval)
            assertEquals(Duration.ofSeconds(45), p.confirmTimeout)
            assertEquals(Duration.ofSeconds(20), p.requestTimeout)
            assertEquals(Duration.ofSeconds(3), p.statusRefresh)
            assertEquals("https://rabbit:15671", p.management.url)
            assertEquals("admin", p.management.username)
            assertEquals("apw", p.management.password)
            assertEquals(Path.of("/run/secrets/m"), p.management.passwordFile)
            assertEquals(Path.of("/etc/m-ca.pem"), p.management.caFile)
            assertEquals(Duration.ofSeconds(8), p.management.timeout)
        }
    }

    @Test
    fun `the timings default to the values that were constants, and reach the event store's settings`() {
        val defaults = RabbitProperties()
        assertEquals(Duration.ofSeconds(10), defaults.requestTimeout)
        assertEquals(Duration.ofSeconds(5), defaults.statusRefresh)
        assertEquals(Duration.ofSeconds(5), defaults.management.timeout)
        val settings = RabbitProperties(
            requestTimeout = Duration.ofSeconds(11), statusRefresh = Duration.ofSeconds(6),
            management = RabbitProperties.Management(url = "http://rabbit:15672", timeout = Duration.ofSeconds(7)),
        ).toSettings()
        assertEquals(Duration.ofSeconds(11), settings.requestTimeout)
        assertEquals(Duration.ofSeconds(6), settings.statusRefresh)
        assertEquals(Duration.ofSeconds(7), settings.management!!.timeout)
        assertEquals(Duration.ofSeconds(10), RabbitEventStoreSettings().requestTimeout)
        assertEquals(Duration.ofSeconds(5), RabbitEventStoreSettings().statusRefresh)
        assertEquals(Duration.ofSeconds(5), RabbitManagementSettings("http://rabbit:15672").timeout)
    }

    @Test
    fun `a timing that is not positive is refused naming its setting`() {
        for ((build, name) in listOf<Pair<() -> Any, String>>(
            { RabbitEventStoreSettings(requestTimeout = Duration.ZERO) } to "snodra.messaging.rabbitmq.request-timeout",
            { RabbitEventStoreSettings(statusRefresh = Duration.ofSeconds(-1)) } to "snodra.messaging.rabbitmq.status-refresh",
            { RabbitManagementSettings("http://rabbit:15672", timeout = Duration.ZERO) } to "snodra.messaging.rabbitmq.management.timeout",
        )) {
            val e = assertThrows(IllegalArgumentException::class.java) { build() }
            assertTrue(name in e.message!!, e.message)
        }
    }

    @Test
    fun `a blank variable is unset, a boolean outside the forms is refused`() {
        runner.withEnv("SNODRA_RABBITMQ_TLS" to " ", "SNODRA_RABBITMQ_HOSTS" to "", "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS" to " ").run { context ->
            assertNull(context.startupFailure)
            val p = context.getBean(RabbitProperties::class.java)
            assertEquals(false, p.tls)
            assertEquals(listOf("rabbitmq"), p.hosts)
            assertEquals(Duration.ofSeconds(10), p.requestTimeout)
        }
        val e = assertThrows(IllegalStateException::class.java) {
            val env = StandardEnvironment()
            env.propertySources.addFirst(SystemEnvironmentPropertySource("v", mapOf<String, Any>("SNODRA_RABBITMQ_LOAD_BALANCER" to "maybe")))
            SharedEnvironment().postProcessEnvironment(env, SpringApplication())
        }
        assertTrue("SNODRA_RABBITMQ_LOAD_BALANCER" in e.message!!, e.message)
    }

    @Test
    fun `the shared password variables are masked in the actuator output`() {
        for (key in listOf("SNODRA_RABBITMQ_PASSWORD", "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD")) assertTrue(RabbitSecretKeys.matches(key), key)
        for (key in listOf("SNODRA_RABBITMQ_PASSWORD_FILE", "SNODRA_RABBITMQ_USERNAME")) assertTrue(!RabbitSecretKeys.matches(key), key)
    }

    @Test
    fun `a timing variable that is not positive fails the startup naming the variable`() {
        ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, RabbitEventStoreAutoConfiguration::class.java))
            .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=orders", "snodra.messaging.hub.enabled=false")
            .withEnv("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS" to "0")
            .run { context ->
                val chain = generateSequence(context.startupFailure as Throwable?) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
                assertTrue("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS" in chain && "request-timeout" in chain, chain)
            }
    }

    @Test
    fun `the auto-configuration still starts with the core`() {
        ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, RabbitEventStoreAutoConfiguration::class.java))
            .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=orders", "snodra.messaging.hub.enabled=false")
            .run { context -> assertNull(context.startupFailure) }
    }
}
