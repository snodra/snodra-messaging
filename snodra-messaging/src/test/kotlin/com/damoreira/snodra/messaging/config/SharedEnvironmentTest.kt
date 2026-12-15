package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.deadletter.DeadLetterMode
import com.damoreira.snodra.messaging.hub.HubChannelFactory
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.messaging.test.AclEntry
import com.damoreira.snodra.messaging.test.HubAuth
import com.damoreira.snodra.messaging.test.InProcessHub
import org.awaitility.kotlin.atMost
import org.awaitility.kotlin.await
import org.awaitility.kotlin.until
import org.junit.jupiter.api.Test
import org.springframework.boot.SpringApplication
import org.springframework.boot.WebApplicationType
import org.springframework.boot.autoconfigure.ImportAutoConfiguration
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.context.properties.bind.Bindable
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import java.net.URI
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The shared environment variables of every official library (the library authors' configuration page), read onto the
 * `snodra.messaging.*` properties: one alias per row, the two duration forms, booleans, maps, the old names refused, and a
 * shared variable that disagrees with its Spring property refused.
 */
class SharedEnvironmentTest {
    private val variablesSource = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME

    /** An environment whose variables are exactly [vars] and whose application properties are [properties]. */
    private fun environment(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()): ConfigurableEnvironment =
        StandardEnvironment().apply {
            propertySources.replace(variablesSource, SystemEnvironmentPropertySource(variablesSource, mapOf<String, Any>(*vars)))
            if (properties.isNotEmpty()) propertySources.addFirst(MapPropertySource("application", properties))
        }

    private fun applied(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()) =
        environment(*vars, properties = properties).also { SharedEnvironment().postProcessEnvironment(it, SpringApplication()) }

    private fun refusal(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()): String =
        assertFailsWith<IllegalStateException> { applied(*vars, properties = properties) }.message.orEmpty()

    private fun <T : Any> ConfigurableEnvironment.bound(property: String, type: Class<T>): T? =
        Binder.get(this).bind(property, type).orElse(null)

    private fun ConfigurableEnvironment.boundMap(property: String, valueType: Class<*>): Map<String, Any?> =
        Binder.get(this).bind(property, Bindable.mapOf(String::class.java, valueType)).orElse(null)?.toMap() ?: emptyMap()

    /** One row of the configuration page: the variable, a value, the Kotlin property and what it binds to. */
    private data class Row(val variable: String, val value: String, val property: String, val expected: Any)

    private val m = "snodra.messaging."

    private val coreRows = listOf(
        Row("SNODRA_SERVICE_NAME", "orders", "${m}service-name", "orders"),
        Row("SNODRA_INSTANCE_ID", "pod-7", "${m}instance-id", "pod-7"),
        Row("SNODRA_SERVER_ENABLED", "false", "${m}hub.enabled", false),
        Row("SNODRA_SERVER_ADDRESS", "dns:///hub:7000", "${m}hub.address", "dns:///hub:7000"),
        Row("SNODRA_SERVER_STATUS_INTERVAL_MS", "2500", "${m}hub.status-interval", Duration.ofMillis(2500)),
        Row("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "7000", "${m}hub.request-timeout", Duration.ofSeconds(7)),
        Row("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "250", "${m}hub.reconnect-backoff.min", Duration.ofMillis(250)),
        Row("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "9000", "${m}hub.reconnect-backoff.max", Duration.ofSeconds(9)),
        Row("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "32", "${m}hub.max-concurrent-handlers", 32),
        Row("SNODRA_SERVER_LOAD_FACTOR", "150", "${m}hub.load-factor", 150),
        Row("SNODRA_SERVER_TAGS", "zone=eu-1,Tier=Gold", "${m}hub.tags", mapOf("zone" to "eu-1", "Tier" to "Gold")),
        Row("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=5,orders.Cancel=1", "${m}hub.priorities", mapOf("orders.PlaceOrder" to 5, "orders.Cancel" to 1)),
        Row("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "60000", "${m}hub.stream-credit-timeout", Duration.ofMinutes(1)),
        Row("SNODRA_SERVER_MAX_SUBSCRIPTIONS", "64", "${m}hub.max-subscriptions", 64),
        Row("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "yes", "${m}hub.always-route-through-hub", true),
        Row("SNODRA_SERVER_RETRY_ENABLED", "on", "${m}hub.retry.enabled", true),
        Row("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "4", "${m}hub.retry.max-attempts", 4),
        Row("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", "50", "${m}hub.retry.initial-backoff", Duration.ofMillis(50)),
        Row("SNODRA_SERVER_RETRY_MULTIPLIER", "1.5", "${m}hub.retry.multiplier", 1.5),
        Row("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", "3000", "${m}hub.retry.max-backoff", Duration.ofSeconds(3)),
        Row("SNODRA_SERVER_TOKEN", "secret-token", "${m}hub.token", "secret-token"),
        Row("SNODRA_SERVER_TOKEN_FILE", "/run/secrets/hub-token", "${m}hub.token-file", Path.of("/run/secrets/hub-token")),
        Row("SNODRA_SERVER_TLS_ENABLED", "1", "${m}hub.tls.enabled", true),
        Row("SNODRA_SERVER_TLS_CA_FILE", "/etc/ca.pem", "${m}hub.tls.ca-file", Path.of("/etc/ca.pem")),
        Row("SNODRA_SERVER_TLS_SERVER_NAME", "hub.internal", "${m}hub.tls.server-name", "hub.internal"),
        Row("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", "/certs/c.pem", "${m}hub.tls.client-cert-file", Path.of("/certs/c.pem")),
        Row("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", "/certs/c.key", "${m}hub.tls.client-key-file", Path.of("/certs/c.key")),
        Row("SNODRA_SERVER_OAUTH2_TOKEN_URI", "https://idp/token", "${m}hub.oauth2.token-uri", URI.create("https://idp/token")),
        Row("SNODRA_SERVER_OAUTH2_CLIENT_ID", "orders", "${m}hub.oauth2.client-id", "orders"),
        Row("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "s3cret", "${m}hub.oauth2.client-secret", "s3cret"),
        Row("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE", "/run/secrets/s", "${m}hub.oauth2.client-secret-file", Path.of("/run/secrets/s")),
        Row("SNODRA_SERVER_OAUTH2_SCOPE", "snodra openid", "${m}hub.oauth2.scope", "snodra openid"),
        Row("SNODRA_SERVER_OAUTH2_CA_FILE", "/etc/idp-ca.pem", "${m}hub.oauth2.ca-file", Path.of("/etc/idp-ca.pem")),
        Row("SNODRA_STORE_INIT_SCHEMA", "off", "${m}store.init-schema", false),
        Row("SNODRA_EVENTS_SOURCE", "orders.events", "${m}events.source", "orders.events"),
        Row("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", "orders-v2", "${m}events.subscription-prefix", "orders-v2"),
        Row("SNODRA_EVENTS_CONSUMER_ENABLED", "no", "${m}events.consumer.enabled", false),
        Row("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "7", "${m}events.consumer.max-attempts", 7),
        Row("SNODRA_EVENTS_DEAD_LETTER_MODE", "event-store", "${m}events.dead-letter.mode", DeadLetterMode.EVENT_STORE),
        Row("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "86400000", "${m}events.dead-letter.retention", Duration.ofDays(1)),
        Row("SNODRA_OUTBOX_ENABLED", "false", "${m}outbox.enabled", false),
        Row("SNODRA_OUTBOX_POLL_INTERVAL_MS", "300", "${m}outbox.poll-interval", Duration.ofMillis(300)),
        Row("SNODRA_OUTBOX_BATCH_SIZE", "50", "${m}outbox.batch-size", 50),
        Row("SNODRA_OUTBOX_RETENTION_MS", "172800000", "${m}outbox.retention", Duration.ofDays(2)),
        Row("SNODRA_OUTBOX_MAX_ATTEMPTS", "3", "${m}outbox.max-attempts", 3),
        Row("SNODRA_OUTBOX_LEASE_MS", "180000", "${m}outbox.lease", Duration.ofMinutes(3)),
        Row("SNODRA_IDEMPOTENCY_RETENTION_MS", "3600000", "${m}idempotency.retention", Duration.ofHours(1)),
        Row("SNODRA_SECURITY_FORWARD_JWT", "FALSE", "${m}security.forward-jwt", false),
        Row("SNODRA_SECURITY_ROLES_CLAIM", "realm_access.roles", "${m}security.roles-claim", "realm_access.roles"),
        Row("SNODRA_JWKS_URL", "https://idp/jwks", "spring.security.oauth2.resourceserver.jwt.jwk-set-uri", "https://idp/jwks"),
        Row("SNODRA_ISSUER", "https://idp/realms/r", "spring.security.oauth2.resourceserver.jwt.issuer-uri", "https://idp/realms/r"),
        Row("SNODRA_SAGAS_ENABLED", "0", "${m}sagas.enabled", false),
        Row("SNODRA_SAGAS_MAX_ATTEMPTS", "6", "${m}sagas.max-attempts", 6),
        Row("SNODRA_SAGAS_ENDED_RETENTION_MS", "60000", "${m}sagas.ended-retention", Duration.ofMinutes(1)),
        Row("SNODRA_SAGAS_DISPATCH_RETENTION_MS", "120000", "${m}sagas.dispatch-retention", Duration.ofMinutes(2)),
        Row("SNODRA_SAGAS_FAILED_RETENTION_MS", "180000", "${m}sagas.failed-retention", Duration.ofMinutes(3)),
        Row("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "700", "${m}sagas.relay.poll-interval", Duration.ofMillis(700)),
        Row("SNODRA_SAGAS_RELAY_LEASE_MS", "40000", "${m}sagas.relay.lease", Duration.ofSeconds(40)),
        Row("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "12", "${m}sagas.relay.max-attempts", 12),
        Row("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "2000", "${m}sagas.relay.initial-backoff", Duration.ofSeconds(2)),
        Row("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "600000", "${m}sagas.relay.max-backoff", Duration.ofMinutes(10)),
        Row("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "90000", "${m}sagas.relay.send-timeout", Duration.ofSeconds(90)),
        Row("SNODRA_DEADLINES_POLL_INTERVAL_MS", "1500", "${m}deadlines.poll-interval", Duration.ofMillis(1500)),
        Row("SNODRA_DEADLINES_LEASE_MS", "45000", "${m}deadlines.lease", Duration.ofSeconds(45)),
        Row("SNODRA_DEADLINES_RETENTION_MS", "86400000", "${m}deadlines.retention", Duration.ofDays(1)),
        Row("SNODRA_EXTERNAL_CALLS_LEASE_MS", "600000", "${m}external.calls.lease", Duration.ofMinutes(10)),
        Row("SNODRA_EXTERNAL_CALLS_RETENTION_MS", "604800000", "${m}external.calls.retention", Duration.ofDays(7)),
    )

    private fun ConfigurableEnvironment.assertBound(row: Row) {
        when (val expected = row.expected) {
            is Map<*, *> -> assertEquals(expected, boundMap(row.property, expected.values.first()!!.javaClass), row.variable)
            is Path -> assertEquals(expected, bound(row.property, Path::class.java), row.variable)
            else -> assertEquals(expected, bound(row.property, expected.javaClass), row.variable)
        }
    }

    @Test fun theSharedNameSetsTheProperty() {
        for (row in coreRows) applied(row.variable to row.value).assertBound(row)
        // All of them at once too: none hides another.
        val all = applied(*coreRows.map { it.variable to it.value }.toTypedArray())
        coreRows.forEach { all.assertBound(it) }
        // The alias table has every row of the page, no more of the core's.
        val known = SharedEnvironment.names(javaClass.classLoader).map { it.variable }.toSet()
        assertTrue(known.containsAll(coreRows.map { it.variable }), (coreRows.map { it.variable } - known).toString())
    }

    @Test fun theBoundPropertiesComeFromTheSharedNames() {
        val env = applied(
            "SNODRA_SERVICE_NAME" to "orders", "SNODRA_SERVER_PRIORITIES" to "orders.PlaceOrder=5", "SNODRA_OUTBOX_LEASE" to "3m",
        )
        // type-prefix is Kotlin's own setting, with no shared variable: the binding still needs it.
        env.propertySources.addLast(MapPropertySource("type-prefix", mapOf("snodra.messaging.type-prefix" to "orders")))
        val p = Binder.get(env).bind("snodra.messaging", SnodraMessagingProperties::class.java).get()
        assertEquals("orders", p.serviceName)
        assertEquals(mapOf("orders.PlaceOrder" to 5), p.hub.priorities)
        assertEquals(Duration.ofMinutes(3), p.outbox.lease)
    }

    @Test fun aDurationInMillisecondsAndItsUnitFormAreBothAccepted() {
        val property = "snodra.messaging.outbox.poll-interval"
        assertEquals(Duration.ofMillis(200), applied("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200").bound(property, Duration::class.java))
        assertEquals(Duration.ofMillis(200), applied("SNODRA_OUTBOX_POLL_INTERVAL" to "200ms").bound(property, Duration::class.java))
        assertEquals(Duration.ofMillis(200), applied("SNODRA_OUTBOX_POLL_INTERVAL" to "200").bound(property, Duration::class.java), "a bare integer is milliseconds")
        for ((value, expected) in listOf("5s" to Duration.ofSeconds(5), "2m" to Duration.ofMinutes(2), "1h" to Duration.ofHours(1), "7d" to Duration.ofDays(7))) {
            assertEquals(expected, applied("SNODRA_OUTBOX_RETENTION" to value).bound("snodra.messaging.outbox.retention", Duration::class.java), value)
        }
        for (bad in listOf("1.5s", "PT5S", "5 s", "5sec", "-5s", "")) {
            if (bad.isEmpty()) continue
            val message = refusal("SNODRA_OUTBOX_POLL_INTERVAL" to bad)
            assertTrue("SNODRA_OUTBOX_POLL_INTERVAL" in message && bad in message, message)
        }
        val unitInMs = refusal("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200ms")
        assertTrue("SNODRA_OUTBOX_POLL_INTERVAL_MS" in unitInMs && "200ms" in unitInMs, unitInMs)
    }

    @Test fun bothDurationFormsSetIsRefused() {
        val message = refusal("SNODRA_OUTBOX_LEASE_MS" to "120000", "SNODRA_OUTBOX_LEASE" to "2m")
        assertTrue("SNODRA_OUTBOX_LEASE_MS" in message && "SNODRA_OUTBOX_LEASE " in "$message ", message)
        // A blank one is unset, so only one form is set.
        assertEquals(
            Duration.ofMinutes(2),
            applied("SNODRA_OUTBOX_LEASE_MS" to "  ", "SNODRA_OUTBOX_LEASE" to "2m").bound("snodra.messaging.outbox.lease", Duration::class.java),
        )
    }

    @Test fun aSharedNameAndItsPropertySetDifferentlyIsRefused() {
        val property = "snodra.messaging.outbox.poll-interval"
        val message = refusal("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200", properties = mapOf(property to "300ms"))
        assertTrue("SNODRA_OUTBOX_POLL_INTERVAL_MS" in message && property in message, message)
        // Through Spring's relaxed variable too, and in any of Spring's duration formats.
        val relaxed = refusal("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200", "SNODRA_MESSAGING_OUTBOX_POLLINTERVAL" to "PT0.3S")
        assertTrue("SNODRA_OUTBOX_POLL_INTERVAL_MS" in relaxed && property in relaxed, relaxed)
        // Values are compared after parsing: these agree.
        assertEquals(Duration.ofMillis(200), applied("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200", properties = mapOf(property to "200ms")).bound(property, Duration::class.java))
        applied("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200", "SNODRA_MESSAGING_OUTBOX_POLLINTERVAL" to "PT0.2S")
        applied("SNODRA_SERVER_TLS_ENABLED" to "on", properties = mapOf("snodra.messaging.hub.tls.enabled" to "true"))
        applied("SNODRA_SERVICE_NAME" to " orders ", properties = mapOf("snodra.messaging.service-name" to "orders"))
        val name = refusal("SNODRA_SERVICE_NAME" to "orders", properties = mapOf("snodra.messaging.service-name" to "billing"))
        assertTrue("SNODRA_SERVICE_NAME" in name && "snodra.messaging.service-name" in name, name)
        // A secret's values never appear.
        val token = refusal("SNODRA_SERVER_TOKEN" to "token-one", properties = mapOf("snodra.messaging.hub.token" to "token-two"))
        assertTrue("SNODRA_SERVER_TOKEN" in token && "snodra.messaging.hub.token" in token, token)
        assertFalse("token-one" in token || "token-two" in token, token)
        // A spring.* row as well.
        val jwks = refusal("SNODRA_JWKS_URL" to "https://a/jwks", properties = mapOf("spring.security.oauth2.resourceserver.jwt.jwk-set-uri" to "https://b/jwks"))
        assertTrue("SNODRA_JWKS_URL" in jwks && "jwk-set-uri" in jwks, jwks)
    }

    /** The old names and their replacements, as the configuration page lists them. */
    private val oldNames = mapOf(
        "SNODRA_RECONNECT_BACKOFF_MIN_MS" to "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
        "SNODRA_RECONNECT_BACKOFF_MAX_MS" to "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
        "SNODRA_MAX_CONCURRENT_HANDLERS" to "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
        "SNODRA_SERVER_TLS" to "SNODRA_SERVER_TLS_ENABLED",
        "SNODRA_SERVER_TLS_CA" to "SNODRA_SERVER_TLS_CA_FILE",
        "SNODRA_SERVER_TLS_CLIENT_CERT" to "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
        "SNODRA_SERVER_TLS_CLIENT_KEY" to "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
        "SNODRA_SERVER_OAUTH2_CA" to "SNODRA_SERVER_OAUTH2_CA_FILE",
        "SNODRA_CONSUMER_ENABLED" to "SNODRA_EVENTS_CONSUMER_ENABLED",
        "SNODRA_CONSUMER_MAX_ATTEMPTS" to "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS",
        "SNODRA_FORWARD_JWT" to "SNODRA_SECURITY_FORWARD_JWT",
        "SNODRA_KAFKA_BOOTSTRAP" to "SNODRA_KAFKA_BOOTSTRAP_SERVERS",
        "SNODRA_STORE_SQL_DRIVER" to "SNODRA_STORE_SQL_DIALECT",
        "SNODRA_KAFKA_TOPIC" to "SNODRA_EVENTS_SOURCE",
        "SNODRA_KAFKA_DEAD_LETTER_MODE" to "SNODRA_EVENTS_DEAD_LETTER_MODE",
        "SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS" to "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS",
    )

    @Test fun everyOldNameIsRefusedNamingItsReplacement() {
        for ((old, replacement) in oldNames) {
            val alone = refusal(old to "x")
            assertTrue(old in alone && replacement in alone, alone)
            // With its new name too, whatever the new one holds: never read as a fallback.
            val withNew = refusal(old to "x", replacement to "1")
            assertTrue(old in withNew && replacement in withNew, withNew)
        }
        // Every one in one message.
        val all = refusal(*oldNames.keys.map { it to "x" }.toTypedArray())
        oldNames.keys.forEach { assertTrue(it in all, it) }
        // The removed dead-letter mode value.
        val topic = refusal("SNODRA_EVENTS_DEAD_LETTER_MODE" to "topic")
        assertTrue("SNODRA_EVENTS_DEAD_LETTER_MODE" in topic && "event-store" in topic, topic)
    }

    @Test fun booleanFormsAreAcceptedInAnyCase() {
        val property = "snodra.messaging.hub.tls.enabled"
        for ((value, expected) in listOf("on" to true, "OFF" to false, "Yes" to true, "0" to false, "TRUE" to true, "no" to false, "1" to true)) {
            assertEquals(expected, applied("SNODRA_SERVER_TLS_ENABLED" to value).bound(property, Boolean::class.javaObjectType), value)
        }
        // Blank is unset: no property, the default applies.
        assertNull(applied("SNODRA_SERVER_TLS_ENABLED" to "").getProperty(property))
        assertNull(applied("SNODRA_SERVER_TLS_ENABLED" to "   ").getProperty(property))
        val message = refusal("SNODRA_OUTBOX_ENABLED" to "maybe")
        assertTrue("SNODRA_OUTBOX_ENABLED" in message && "maybe" in message, message)
    }

    @Test fun aBlankVariableIsUnsetForEveryKind() {
        val env = applied(*coreRows.map { it.variable to " " }.toTypedArray())
        for (row in coreRows) assertNull(env.getProperty(row.property), row.variable)
        assertNull(env.propertySources.get(SharedEnvironment.NAME), "nothing to add")
    }

    @Test fun prioritiesAndTagsAreReadFromOneString() {
        val env = applied(
            "SNODRA_SERVER_PRIORITIES" to " orders.PlaceOrder = 5 , ,Billing.ChargeCard=-2,",
            "SNODRA_SERVER_TAGS" to "zone=eu-1,Rack=A=1",
        )
        assertEquals(mapOf("orders.PlaceOrder" to 5, "Billing.ChargeCard" to -2), env.boundMap("snodra.messaging.hub.priorities", Int::class.javaObjectType))
        assertEquals(mapOf("zone" to "eu-1", "Rack" to "A=1"), env.boundMap("snodra.messaging.hub.tags", String::class.java), "split at the first =")
        for ((variable, value, entry) in listOf(
            Triple("SNODRA_SERVER_TAGS", "zone", "zone"),
            Triple("SNODRA_SERVER_TAGS", "=a", "=a"),
            Triple("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=high", "orders.PlaceOrder=high"),
        )) {
            val message = refusal(variable to value)
            assertTrue(variable in message && entry in message, message)
        }
        // The YAML map form stays Kotlin's own.
        val yaml = applied(properties = mapOf("snodra.messaging.hub.priorities.orders.PlaceOrder" to "5"))
        assertEquals(5, yaml.boundMap("snodra.messaging.hub.priorities", Int::class.javaObjectType).values.single())
    }

    @Test fun aValueThatDoesNotParseIsRefusedNamingTheVariable() {
        for ((variable, value) in listOf(
            "SNODRA_SERVER_LOAD_FACTOR" to "heavy",
            "SNODRA_SERVER_RETRY_MULTIPLIER" to "two",
            "SNODRA_SERVER_RETRY_MULTIPLIER" to "0x1p3",
            "SNODRA_EVENTS_DEAD_LETTER_MODE" to "park",
        )) {
            val message = refusal(variable to value)
            assertTrue(variable in message && value in message, message)
        }
    }

    // --- a value that parses but breaks its setting's rule: the startup failure names the variable ---

    private fun startupFailure(vararg variables: Pair<String, String>): String {
        val failure = assertFailsWith<Throwable> { start(variables = mapOf(*variables)).close() }
        return generateSequence(failure) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
    }

    @Test fun aConstraintFailureNamesTheSharedVariable() {
        val base = arrayOf("SNODRA_SERVICE_NAME" to "orders", "SNODRA_EVENTS_CONSUMER_ENABLED" to "false", "SNODRA_OUTBOX_ENABLED" to "false")
        val load = startupFailure(*base, "SNODRA_SERVER_LOAD_FACTOR" to "-1")
        assertTrue("SNODRA_SERVER_LOAD_FACTOR" in load && "load-factor" in load, load)
        val lease = startupFailure(*base, "SNODRA_OUTBOX_LEASE_MS" to "1000")
        assertTrue("SNODRA_OUTBOX_LEASE_MS" in lease && "outbox.lease" in lease, lease)
        val unitLease = startupFailure(*base, "SNODRA_OUTBOX_LEASE" to "1s")
        assertTrue(Regex("SNODRA_OUTBOX_LEASE(?!_MS)").containsMatchIn(unitLease), unitLease)
        val relayLease = startupFailure(*base, "SNODRA_SAGAS_RELAY_LEASE_MS" to "10")
        assertTrue("sagas.relay.lease (environment variable SNODRA_SAGAS_RELAY_LEASE_MS)" in relayLease && "heartbeat floor" in relayLease, relayLease)
        val pair = startupFailure(*base, "SNODRA_EXTERNAL_CALLS_RETENTION_MS" to "300000")
        assertTrue("external.calls.retention (environment variable SNODRA_EXTERNAL_CALLS_RETENTION_MS)" in pair && "external.calls.lease" in pair, pair)
        val dispatch = startupFailure(*base, "SNODRA_SAGAS_RELAY_LEASE" to "2m", "SNODRA_SAGAS_DISPATCH_RETENTION" to "1m")
        assertTrue("SNODRA_SAGAS_RELAY_LEASE)" in dispatch && "SNODRA_SAGAS_DISPATCH_RETENTION)" in dispatch, dispatch)
        val uri = startupFailure(*base, "SNODRA_SERVER_OAUTH2_TOKEN_URI" to "http://a b/token", "SNODRA_SERVER_OAUTH2_CLIENT_SECRET" to "s3cret")
        assertTrue("SNODRA_SERVER_OAUTH2_TOKEN_URI" in uri, uri)
        assertFalse("s3cret" in uri, uri)
        // A URI the conversion itself refuses, at binding.
        val unparsable = startupFailure(*base, "SNODRA_SERVER_OAUTH2_TOKEN_URI" to "http://[bad/token", "SNODRA_SERVER_OAUTH2_CLIENT_SECRET" to "s3cret")
        assertTrue("SNODRA_SERVER_OAUTH2_TOKEN_URI" in unparsable, unparsable)
        val https = startupFailure(*base, "SNODRA_SERVER_ADDRESS" to "https://hub:7000")
        assertTrue("SNODRA_SERVER_ADDRESS" in https && "https://hub:7000" in https, https)
        // What Boot prints at a failed startup (its failure analysis of the binding error) names it too.
        val failure = assertFailsWith<Throwable> { start(variables = mapOf(*base, "SNODRA_SERVER_LOAD_FACTOR" to "-1")).close() }
        val analysis = run {
            val bind = generateSequence(failure) { it.cause }.filterIsInstance<org.springframework.boot.context.properties.bind.BindException>().first()
            val analyzer = Class.forName("org.springframework.boot.diagnostics.analyzer.BindFailureAnalyzer").getDeclaredConstructor()
                .apply { isAccessible = true }.newInstance() as org.springframework.boot.diagnostics.FailureAnalyzer
            analyzer.analyze(bind)!!
        }
        assertTrue("SNODRA_SERVER_LOAD_FACTOR" in analysis.description, analysis.description)
        // A property set in application.yaml is still named as a property only.
        val property = assertFailsWith<Throwable> {
            start(variables = mapOf(*base), properties = arrayOf("snodra.messaging.hub.load-factor=-1")).close()
        }.let { f -> generateSequence(f) { it.cause }.joinToString(" | ") { it.message.orEmpty() } }
        assertTrue("snodra.messaging.hub.load-factor" in property && "SNODRA_SERVER_LOAD_FACTOR" !in property, property)
    }

    @Test fun theSharedSourceRecordsEachVariableAsTheOrigin() {
        val env = applied("SNODRA_SERVER_LOAD_FACTOR" to "150", "SNODRA_OUTBOX_LEASE" to "3m", "SNODRA_SERVER_TAGS" to "Zone=a")
        val source = env.propertySources.get(SharedEnvironment.NAME) as org.springframework.boot.origin.OriginLookup<String>
        assertEquals("environment variable SNODRA_SERVER_LOAD_FACTOR", source.getOrigin("snodra.messaging.hub.load-factor").toString())
        assertEquals("environment variable SNODRA_OUTBOX_LEASE", source.getOrigin("snodra.messaging.outbox.lease").toString())
        assertEquals("environment variable SNODRA_SERVER_TAGS", source.getOrigin("snodra.messaging.hub.tags[Zone]").toString())
        assertEquals("150", env.getProperty("snodra.messaging.hub.load-factor"))
    }

    @Test fun anApplicationDefaultYieldsToTheSharedVariable() {
        val env = environment("SNODRA_OUTBOX_POLL_INTERVAL_MS" to "200").apply {
            propertySources.addLast(MapPropertySource("defaultProperties", mapOf("snodra.messaging.outbox.poll-interval" to "1s")))
        }
        SharedEnvironment().postProcessEnvironment(env, SpringApplication())
        assertEquals(Duration.ofMillis(200), env.bound("snodra.messaging.outbox.poll-interval", Duration::class.java))
    }

    // --- a whole application, configured from the shared names alone ---

    @Test fun aContextStartsFromSharedNamesOnly() {
        val hub = InProcessHub().start()
        val token = "token-" + java.util.UUID.randomUUID()
        hub.auth = HubAuth.enforce(mapOf(token to AclEntry("orders", handle = listOf("test.*"), send = listOf("*"))))
        SharedNamesApplication.hub = hub
        try {
            val shared = start(
                variables = mapOf(
                    "SNODRA_SERVICE_NAME" to "orders",
                    "SNODRA_INSTANCE_ID" to "orders-shared",
                    "SNODRA_SERVER_ADDRESS" to "static://hub-a:7000",
                    "SNODRA_SERVER_TOKEN" to token,
                    "SNODRA_SERVER_LOAD_FACTOR" to "150",
                    "SNODRA_SERVER_TAGS" to "zone=eu-1,Tier=Gold",
                    "SNODRA_SERVER_PRIORITIES" to "test.PlaceOrder=5",
                    "SNODRA_SERVER_RECONNECT_BACKOFF_MAX" to "2s",
                    "SNODRA_SERVER_TLS_ENABLED" to "",
                    "SNODRA_EVENTS_CONSUMER_ENABLED" to "off",
                    "SNODRA_OUTBOX_ENABLED" to "no",
                ),
            )
            val spring = start(
                properties = arrayOf(
                    "snodra.messaging.service-name=orders",
                    "snodra.messaging.instance-id=orders-spring",
                    "snodra.messaging.hub.address=static://hub-a:7000",
                    "snodra.messaging.hub.token=$token",
                    "snodra.messaging.hub.load-factor=150",
                    "snodra.messaging.hub.tags[zone]=eu-1",
                    "snodra.messaging.hub.tags[Tier]=Gold",
                    "snodra.messaging.hub.priorities[test.PlaceOrder]=5",
                    "snodra.messaging.hub.reconnect-backoff.max=2s",
                    "snodra.messaging.events.consumer.enabled=false",
                    "snodra.messaging.outbox.enabled=false",
                ),
            )
            shared.use { a ->
                spring.use { b ->
                    val pa = a.getBean(SnodraMessagingProperties::class.java)
                    val pb = b.getBean(SnodraMessagingProperties::class.java)
                    assertEquals(pb.hub, pa.hub)
                    assertEquals(pb.events, pa.events)
                    assertEquals(pb.outbox, pa.outbox)
                    assertEquals("orders-shared", pa.instanceId)
                    for ((context, instance) in listOf(a to "orders-shared", b to "orders-spring")) {
                        val connections = context.getBean(HubConnections::class.java)
                        assertEquals(instance, connections.instanceId)
                        await atMost Duration.ofSeconds(10) until { hub.acksSentTo(instance) >= 1 }
                    }
                    val ra = hub.lastRegisterFrom("orders-shared")!!
                    val rb = hub.lastRegisterFrom("orders-spring")!!
                    assertEquals(150, ra.loadFactor)
                    assertEquals(rb.loadFactor, ra.loadFactor)
                    assertEquals(mapOf("zone" to "eu-1", "Tier" to "Gold"), ra.tagsMap)
                    assertEquals(rb.tagsMap, ra.tagsMap)
                    assertEquals(listOf<String?>(token), hub.tokensSeenFrom("orders-shared").distinct())
                    assertEquals(hub.tokensSeenFrom("orders-spring").distinct(), hub.tokensSeenFrom("orders-shared").distinct())
                    fun targetsOf(instance: String) = SharedNamesApplication.targets.filter { it.startsWith("$instance:") }.map { it.substringAfter(':') }.toSet()
                    assertEquals(targetsOf("orders-spring"), targetsOf("orders-shared"))
                    assertEquals(1, targetsOf("orders-shared").size)
                }
            }
        } finally {
            hub.close()
        }
    }

    private fun start(variables: Map<String, String> = emptyMap(), properties: Array<String> = emptyArray()): ConfigurableApplicationContext {
        val env = StandardEnvironment().apply {
            propertySources.replace(variablesSource, SystemEnvironmentPropertySource(variablesSource, variables.toMap<String, Any>()))
        }
        // type-prefix is Kotlin's own setting (wire type names derived from class names): it has no shared variable.
        return SpringApplicationBuilder(SharedNamesApplication::class.java).environment(env).web(WebApplicationType.NONE)
            .properties("spring.main.banner-mode=off", "snodra.messaging.type-prefix=test", *properties)
            .run()
    }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration(SnodraMessagingAutoConfiguration::class, HubAutoConfiguration::class, EventsAutoConfiguration::class)
    class SharedNamesApplication {
        @Bean(HubAutoConfiguration.CHANNEL_FACTORY)
        fun snodraHubChannelFactory(properties: SnodraMessagingProperties): HubChannelFactory = HubChannelFactory { target ->
            targets += "${properties.instanceId}:$target"
            hub!!.channel()
        }

        companion object {
            @Volatile var hub: InProcessHub? = null
            val targets = CopyOnWriteArrayList<String>()
        }
    }
}
