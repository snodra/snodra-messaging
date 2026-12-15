package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.deadletter.DeadLetterMode
import org.junit.jupiter.api.Test
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class PropertiesBindingTest {
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(SnodraMessagingProperties::class)
    class PropertiesOnly

    private val runner = ApplicationContextRunner().withUserConfiguration(PropertiesOnly::class.java)
    private val required = arrayOf("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=snodra.orders")

    @Test fun `defaults match spec`() {
        runner.withPropertyValues(*required).run { context ->
            val p = context.getBean(SnodraMessagingProperties::class.java)
            assertEquals("orders", p.serviceName)
            assertEquals("snodra.orders", p.typePrefix)
            assertEquals(true, p.hub.enabled)
            assertEquals("static://snodra-server:7000", p.hub.address)
            assertEquals(null, p.hub.requestTimeout) // unset: the hub's default or per-type override applies
            assertEquals(256, p.hub.maxConcurrentHandlers)
            assertEquals(Duration.ofMillis(500), p.hub.reconnectBackoff.min)
            assertEquals(Duration.ofSeconds(5), p.hub.reconnectBackoff.max)
            assertEquals(Duration.ofMinutes(10), p.hub.streamCreditTimeout) // the hub's default max stream duration
            assertEquals(1024, p.hub.maxSubscriptions) // the hub's default per-instance subscription limit
            assertEquals(null, p.eventStore)
            assertEquals("snodra.events", p.events.source)
            assertEquals(true, p.events.consumer.enabled)
            assertEquals(5, p.events.consumer.maxAttempts)
            assertEquals(true, p.outbox.enabled)
            assertEquals(Duration.ofMillis(200), p.outbox.pollInterval)
            assertEquals(100, p.outbox.batchSize)
            assertEquals(10, p.outbox.maxAttempts)
            assertEquals(Duration.ofDays(7), p.outbox.retention)
            assertEquals(Duration.ofMinutes(2), p.outbox.lease)
            assertEquals(Duration.ofDays(30), p.idempotency.retention)
            assertEquals(true, p.security.forwardJwt)
        }
    }

    @Test fun `always-route-through-hub is off by default and binds from the property and the environment`() {
        runner.withPropertyValues(*required).run { context ->
            assertEquals(false, context.getBean(SnodraMessagingProperties::class.java).hub.alwaysRouteThroughHub)
        }
        runner.withPropertyValues(*required, "snodra.messaging.hub.always-route-through-hub=true").run { context ->
            assertEquals(true, context.getBean(SnodraMessagingProperties::class.java).hub.alwaysRouteThroughHub)
        }
        val env = mapOf<String, Any>(
            "SNODRA_MESSAGING_SERVICE_NAME" to "billing",
            "SNODRA_MESSAGING_TYPE_PREFIX" to "snodra.billing",
            "SNODRA_MESSAGING_HUB_ALWAYSROUTETHROUGHHUB" to "true",
        )
        runner
            .withInitializer { context ->
                val name = "test-" + StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME
                context.environment.propertySources.addFirst(SystemEnvironmentPropertySource(name, env))
            }
            .run { context -> assertEquals(true, context.getBean(SnodraMessagingProperties::class.java).hub.alwaysRouteThroughHub) }
        val json = checkNotNull(javaClass.getResourceAsStream("/META-INF/spring-configuration-metadata.json")).use { String(it.readAllBytes()) }
        assertTrue("\"snodra.messaging.hub.always-route-through-hub\"" in json)
    }

    @Test fun `always-route-through-hub with the hub turned off is refused at startup, from properties and from the environment`() {
        val messages = startupFailure("snodra.messaging.hub.enabled=false", "snodra.messaging.hub.always-route-through-hub=true")
        assertTrue("snodra.messaging.hub.always-route-through-hub" in messages && "snodra.messaging.hub.enabled" in messages, messages)
        assertTrue("SNODRA_MESSAGING_HUB_ALWAYSROUTETHROUGHHUB" in messages && "SNODRA_MESSAGING_HUB_ENABLED" in messages, messages)

        val env = mapOf<String, Any>(
            "SNODRA_MESSAGING_SERVICE_NAME" to "billing",
            "SNODRA_MESSAGING_TYPE_PREFIX" to "snodra.billing",
            "SNODRA_MESSAGING_HUB_ENABLED" to "false",
            "SNODRA_MESSAGING_HUB_ALWAYSROUTETHROUGHHUB" to "true",
        )
        runner
            .withInitializer { context ->
                val name = "test-" + StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME
                context.environment.propertySources.addFirst(SystemEnvironmentPropertySource(name, env))
            }
            .run { context ->
                val failure = assertNotNull(context.startupFailure, "context started with the hub off and always-route-through-hub on")
                val fromEnv = generateSequence<Throwable>(failure) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
                assertTrue("snodra.messaging.hub.always-route-through-hub" in fromEnv && "snodra.messaging.hub.enabled" in fromEnv, fromEnv)
                assertTrue("SNODRA_MESSAGING_HUB_ALWAYSROUTETHROUGHHUB" in fromEnv && "SNODRA_MESSAGING_HUB_ENABLED" in fromEnv, fromEnv)
            }

        // Either one alone starts.
        runner.withPropertyValues(*required, "snodra.messaging.hub.enabled=false").run { assertEquals(null, it.startupFailure) }
        runner.withPropertyValues(*required, "snodra.messaging.hub.always-route-through-hub=true").run { assertEquals(null, it.startupFailure) }
    }

    @Test fun `relaxed env binding SNODRA_MESSAGING_HUB_ADDRESS`() {
        val env = mapOf<String, Any>(
            "SNODRA_MESSAGING_SERVICE_NAME" to "billing",
            "SNODRA_MESSAGING_TYPE_PREFIX" to "snodra.billing",
            "SNODRA_MESSAGING_HUB_ADDRESS" to "static://hub.internal:7443",
            "SNODRA_MESSAGING_HUB_RECONNECTBACKOFF_MIN" to "1s",
            "SNODRA_MESSAGING_OUTBOX_RETENTION" to "3d",
        )
        runner
            .withInitializer { context ->
                // Named like the real environment source so Boot applies the environment-variable name mapping.
                val name = "test-" + StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME
                context.environment.propertySources.addFirst(SystemEnvironmentPropertySource(name, env))
            }
            .run { context ->
                val p = context.getBean(SnodraMessagingProperties::class.java)
                assertEquals("billing", p.serviceName)
                assertEquals("static://hub.internal:7443", p.hub.address)
                assertEquals(Duration.ofSeconds(1), p.hub.reconnectBackoff.min)
                assertEquals(Duration.ofSeconds(5), p.hub.reconnectBackoff.max)
                assertEquals(Duration.ofDays(3), p.outbox.retention)
            }
    }

    @Test fun `hub defaults`() {
        runner.withPropertyValues(*required).run { context ->
            val hub = context.getBean(SnodraMessagingProperties::class.java).hub
            assertEquals(100, hub.loadFactor)
            assertEquals(emptyMap(), hub.tags)
            assertEquals(emptyMap(), hub.priorities)
            assertEquals(false, hub.retry.enabled)
            assertEquals(3, hub.retry.maxAttempts)
            assertEquals(java.time.Duration.ofMillis(100), hub.retry.initialBackoff)
            assertEquals(2.0, hub.retry.multiplier)
            assertEquals(java.time.Duration.ofSeconds(2), hub.retry.maxBackoff)
            assertEquals(null, hub.retry.policy())
        }
    }

    @Test fun `load factor, tags, per-type priorities and retry bind`() {
        runner.withPropertyValues(
            *required,
            "snodra.messaging.hub.load-factor=250",
            "snodra.messaging.hub.tags.zone=eu-1",
            "snodra.messaging.hub.priorities.orders.PlaceOrder=5",
            "snodra.messaging.hub.priorities[orders.CancelOrder]=-1",
            "snodra.messaging.hub.retry.enabled=true",
            "snodra.messaging.hub.retry.max-attempts=4",
            "snodra.messaging.hub.retry.initial-backoff=50ms",
        ).run { context ->
            val hub = context.getBean(SnodraMessagingProperties::class.java).hub
            assertEquals(250, hub.loadFactor)
            assertEquals(mapOf("zone" to "eu-1"), hub.tags)
            assertEquals(mapOf("orders.PlaceOrder" to 5, "orders.CancelOrder" to -1), hub.priorities)
            assertEquals(com.damoreira.snodra.messaging.RetryPolicy(maxAttempts = 4, initialBackoff = java.time.Duration.ofMillis(50)), hub.retry.policy())
        }
    }

    @Test fun `request-timeout binds when set`() {
        runner.withPropertyValues(*required, "snodra.messaging.hub.request-timeout=12s").run { context ->
            assertEquals(Duration.ofSeconds(12), context.getBean(SnodraMessagingProperties::class.java).hub.requestTimeout)
        }
    }

    @Test fun `stream-credit-timeout binds and must be positive`() {
        runner.withPropertyValues(*required, "snodra.messaging.hub.stream-credit-timeout=30s").run { context ->
            assertEquals(Duration.ofSeconds(30), context.getBean(SnodraMessagingProperties::class.java).hub.streamCreditTimeout)
        }
        for (value in listOf("0s", "-1s")) {
            val messages = startupFailure("snodra.messaging.hub.stream-credit-timeout=$value")
            assertTrue("snodra.messaging.hub.stream-credit-timeout must be positive" in messages, messages)
        }
    }

    @Test fun `max-subscriptions binds and must be at least 1`() {
        runner.withPropertyValues(*required, "snodra.messaging.hub.max-subscriptions=7").run { context ->
            assertEquals(7, context.getBean(SnodraMessagingProperties::class.java).hub.maxSubscriptions)
        }
        for (value in listOf("0", "-3")) {
            val messages = startupFailure("snodra.messaging.hub.max-subscriptions=$value")
            assertTrue("snodra.messaging.hub.max-subscriptions must be >= 1" in messages, messages)
        }
    }

    @Test fun `reconnect-backoff binds and max must be positive with min not above it`() {
        runner.withPropertyValues(*required, "snodra.messaging.hub.reconnect-backoff.min=100ms", "snodra.messaging.hub.reconnect-backoff.max=2s").run { context ->
            val backoff = context.getBean(SnodraMessagingProperties::class.java).hub.reconnectBackoff
            assertEquals(Duration.ofMillis(100), backoff.min)
            assertEquals(Duration.ofSeconds(2), backoff.max)
        }
        for (value in listOf("0s", "-1s")) {
            val messages = startupFailure("snodra.messaging.hub.reconnect-backoff.max=$value")
            assertTrue("snodra.messaging.hub.reconnect-backoff.max must be positive" in messages, messages)
        }
        val above = startupFailure("snodra.messaging.hub.reconnect-backoff.min=10s", "snodra.messaging.hub.reconnect-backoff.max=2s")
        assertTrue("snodra.messaging.hub.reconnect-backoff.min" in above && "must not be above" in above && "reconnect-backoff.max" in above, above)
        for (value in listOf("0s", "-1s")) {
            val messages = startupFailure("snodra.messaging.hub.reconnect-backoff.min=$value")
            assertTrue("snodra.messaging.hub.reconnect-backoff.min must be positive" in messages, messages)
        }
    }

    /** The messages of the startup failure (and its causes) with [properties] set; fails if the context started. */
    private fun startupFailure(vararg properties: String): String {
        var messages = ""
        runner.withPropertyValues(*required, *properties).run { context ->
            val failure = assertNotNull(context.startupFailure, "context started with ${properties.toList()}")
            messages = generateSequence<Throwable>(failure) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
        }
        return messages
    }

    @Test fun `invalid retry settings fail at startup whether or not retry is enabled`() {
        for (enabled in listOf("false", "true")) {
            val on = "snodra.messaging.hub.retry.enabled=$enabled"
            for ((property, expected) in listOf(
                "snodra.messaging.hub.retry.max-attempts=0" to "maxAttempts must be >= 1",
                "snodra.messaging.hub.retry.multiplier=0.5" to "multiplier must be >= 1",
                "snodra.messaging.hub.retry.initial-backoff=-1ms" to "backoffs must not be negative",
                "snodra.messaging.hub.retry.max-backoff=-1s" to "backoffs must not be negative",
            )) {
                val messages = startupFailure(on, property)
                assertTrue(expected in messages, "$on, $property: $messages")
                assertTrue("snodra.messaging.hub.retry" in messages, "$on, $property: $messages")
            }
        }
    }

    @Test fun `the store type, the event store and the in-memory segments bind, the type beside init-schema`() {
        runner.withPropertyValues(*required).run { context ->
            val p = context.getBean(SnodraMessagingProperties::class.java)
            assertEquals(null, p.store.type)
            assertEquals(true, p.store.initSchema)
            assertEquals(4, p.memory.segments)
        }
        runner.withPropertyValues(
            *required, "snodra.messaging.store.type=memory", "snodra.messaging.store.init-schema=false",
            "snodra.messaging.event-store=memory", "snodra.messaging.memory.segments=8",
        ).run { context ->
            val p = context.getBean(SnodraMessagingProperties::class.java)
            assertEquals("memory", p.store.type)
            assertEquals(false, p.store.initSchema)
            assertEquals("memory", p.eventStore)
            assertEquals(8, p.memory.segments)
            assertEquals("false", context.environment.getProperty("snodra.messaging.store.init-schema"))
        }
        runner.withPropertyValues(*required, "snodra.messaging.store.init-schema=false").run { context ->
            assertEquals(null, context.getBean(SnodraMessagingProperties::class.java).store.type, "init-schema alone is no store name")
        }
        runner.withPropertyValues(*required, "snodra.messaging.memory.segments=0").run { context ->
            assertTrue("snodra.messaging.memory.segments must be between 1 and 1024, was 0" in generateSequence(context.startupFailure) { it.cause }.joinToString { it.message.orEmpty() })
        }
    }

    @Test fun `outbox lease binds and must be longer than a send`() {
        runner.withPropertyValues(*required, "snodra.messaging.outbox.lease=90s").run { context ->
            assertEquals(Duration.ofSeconds(90), context.getBean(SnodraMessagingProperties::class.java).outbox.lease)
        }
        for (value in listOf("45s", "10s")) {
            val messages = startupFailure("snodra.messaging.outbox.lease=$value")
            assertTrue("snodra.messaging.outbox.lease must be longer than a send" in messages, messages)
        }
    }

    @Test fun aLeaseAtOrBelowItsFloorIsRefused() {
        for ((property, floor) in listOf(
            "snodra.messaging.outbox.lease=45s" to "longer than a send (45s), was 45s",
            "snodra.messaging.sagas.relay.lease=10ms" to "longer than the heartbeat floor (10ms), was 10ms",
            "snodra.messaging.sagas.relay.lease=4ms" to "longer than the heartbeat floor (10ms), was 4ms",
            "snodra.messaging.deadlines.lease=0s" to "must be positive",
            "snodra.messaging.external.calls.lease=0s" to "must be positive",
        )) {
            val messages = startupFailure(property)
            val name = property.substringBefore('=')
            assertTrue("$name must be" in messages && floor in messages, "$property: $messages")
        }
        runner.withPropertyValues(*required, "snodra.messaging.sagas.relay.lease=11ms").run { context ->
            assertEquals(Duration.ofMillis(11), context.getBean(SnodraMessagingProperties::class.java).sagas.relay.lease)
        }
        val relay = kotlin.test.assertFailsWith<IllegalArgumentException> { com.damoreira.snodra.messaging.saga.RelaySettings(lease = Duration.ofMillis(10)) }
        assertTrue("longer than the heartbeat floor (10ms)" in relay.message.orEmpty(), relay.message)
    }

    @Test fun aRetentionNotLongerThanItsLeaseIsRefused() {
        for ((properties, named) in listOf(
            listOf("snodra.messaging.external.calls.retention=5m") to
                "snodra.messaging.external.calls.retention must be longer than snodra.messaging.external.calls.lease: 5m is not longer than 5m",
            listOf("snodra.messaging.external.calls.lease=10m", "snodra.messaging.external.calls.retention=1m") to
                "snodra.messaging.external.calls.retention must be longer than snodra.messaging.external.calls.lease: 1m is not longer than 10m",
            listOf("snodra.messaging.sagas.dispatch-retention=30s") to
                "snodra.messaging.sagas.dispatch-retention must be longer than snodra.messaging.sagas.relay.lease: 30s is not longer than 30s",
            listOf("snodra.messaging.sagas.relay.lease=2m", "snodra.messaging.sagas.dispatch-retention=1m") to
                "snodra.messaging.sagas.dispatch-retention must be longer than snodra.messaging.sagas.relay.lease: 1m is not longer than 2m",
        )) {
            val messages = startupFailure(*properties.toTypedArray())
            assertTrue(named in messages, "$properties: $messages")
        }
        runner.withPropertyValues(*required, "snodra.messaging.external.calls.retention=301s", "snodra.messaging.sagas.dispatch-retention=31s").run { context ->
            assertEquals(null, context.startupFailure)
        }
    }

    @Test fun `max-concurrent-handlers below 1 fails at startup`() {
        for (value in listOf("0", "-4")) {
            val messages = startupFailure("snodra.messaging.hub.enabled=false", "snodra.messaging.hub.max-concurrent-handlers=$value")
            assertTrue("snodra.messaging.hub.max-concurrent-handlers must be >= 1, was $value" in messages, messages)
        }
    }

    @Test fun `a negative load factor fails at startup, 0 is allowed`() {
        val messages = startupFailure("snodra.messaging.hub.enabled=false", "snodra.messaging.hub.load-factor=-1")
        assertTrue("snodra.messaging.hub.load-factor must not be negative, was -1" in messages, messages)
        runner.withPropertyValues(*required, "snodra.messaging.hub.load-factor=0").run { context ->
            assertEquals(null, context.startupFailure) // the hub reads 0 as 100
            assertEquals(0, context.getBean(SnodraMessagingProperties::class.java).hub.loadFactor)
        }
    }

    @Test fun `hub address takes a list or a dns target, and status-interval binds`() {
        runner.withPropertyValues(*required, "snodra.messaging.hub.address=static://hub-1:7000,hub-2:7000", "snodra.messaging.hub.status-interval=2s")
            .run { context ->
                val hub = context.getBean(SnodraMessagingProperties::class.java).hub
                assertEquals("static://hub-1:7000,hub-2:7000", hub.address)
                assertEquals(Duration.ofSeconds(2), hub.statusInterval)
            }
        runner.withPropertyValues(*required).run { context ->
            assertEquals(Duration.ofSeconds(5), context.getBean(SnodraMessagingProperties::class.java).hub.statusInterval)
        }
        runner.withPropertyValues(*required, "snodra.messaging.hub.address=dns:///snodra-server:7000").run { context ->
            assertEquals(null, context.startupFailure)
        }
    }

    @Test fun `a malformed hub address or a zero status-interval fails at startup`() {
        for (address in listOf("dns:///snodra-server", "dns:///hub-a:7000,hub-b:7000", " , ")) {
            val messages = startupFailure("snodra.messaging.hub.enabled=false", "snodra.messaging.hub.address=$address")
            assertTrue("snodra.messaging.hub.address" in messages, "$address: $messages")
        }
        val messages = startupFailure("snodra.messaging.hub.status-interval=0s")
        assertTrue("snodra.messaging.hub.status-interval must be positive" in messages, messages)
    }

    @Test fun `missing service-name fails binding`() {
        runner.withPropertyValues("snodra.messaging.type-prefix=snodra.orders").run { context ->
            val failure = assertNotNull(context.startupFailure)
            val messages = generateSequence<Throwable>(failure) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
            assertTrue("snodra.messaging" in messages, messages)
            assertTrue("parameter serviceName" in messages, messages)
        }
    }

    @Test fun `events settings, the dead-letter mode and retention and the subscription prefix default and bind`() {
        runner.withPropertyValues(*required).run { context ->
            val p = context.getBean(SnodraMessagingProperties::class.java)
            assertEquals(null, p.events.subscriptionPrefix)
            assertEquals("orders", p.events.subscriptionPrefix("orders"))
            assertEquals(DeadLetterMode.COLLECTION, p.events.deadLetter.mode)
            assertEquals(Duration.ofDays(30), p.events.deadLetter.retention)
        }
        for (mode in listOf("event-store", "EVENT_STORE", "log")) {
            runner.withPropertyValues(*required, "snodra.messaging.events.dead-letter.mode=$mode", "snodra.messaging.events.dead-letter.retention=1s",
                "snodra.messaging.events.subscription-prefix=orders-v2", "snodra.messaging.events.source=orders.events",
                "snodra.messaging.event-store=kafka").run { context ->
                val p = context.getBean(SnodraMessagingProperties::class.java)
                assertEquals(if (mode == "log") "log" else "event-store", p.events.deadLetter.mode.wireName)
                assertEquals(Duration.ofSeconds(1), p.events.deadLetter.retention)
                assertEquals("orders-v2", p.events.subscriptionPrefix("orders"))
                assertEquals("orders.events", p.events.source)
                assertEquals("kafka", p.eventStore)
            }
        }
        runner.withPropertyValues(*required, "snodra.messaging.events.dead-letter.mode=topic").run { context ->
            assertNotNull(context.startupFailure, "the mode topic is now event-store")
        }
    }

    @Test fun `a dead-letter retention below 1 s or an unknown mode fails at startup`() {
        runner.withPropertyValues(*required, "snodra.messaging.events.dead-letter.retention=999ms").run { context ->
            assertNotNull(context.startupFailure)
            assertTrue(generateSequence(context.startupFailure) { it.cause }.any { it.message?.contains("snodra.messaging.events.dead-letter.retention") == true })
        }
        runner.withPropertyValues(*required, "snodra.messaging.events.dead-letter.mode=queue").run { context ->
            assertNotNull(context.startupFailure)
        }
    }
}
