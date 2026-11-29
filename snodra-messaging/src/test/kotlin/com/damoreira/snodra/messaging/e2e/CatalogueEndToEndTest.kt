package com.damoreira.snodra.messaging.e2e

import com.damoreira.snodra.messaging.HubRegistrationRejectedException
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.NoHandlerException
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.Event
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.SchemaGenerator
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.EventHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.hub.HubBus
import com.damoreira.snodra.messaging.hub.HubConnection
import com.damoreira.snodra.messaging.hub.HubSettings
import com.damoreira.snodra.messaging.hub.InboundRequestDispatcher
import com.damoreira.snodra.messaging.hub.contractsOf
import com.damoreira.snodra.messaging.security.ForwardedIdentityResolver
import com.damoreira.snodra.messaging.test.SnodraContainers
import com.damoreira.snodra.messaging.tracing.TraceHeaders
import com.damoreira.snodra.server.v1.CatalogGrpcKt
import com.damoreira.snodra.server.v1.ContractKind
import com.damoreira.snodra.server.v1.ListCatalogRequest
import io.grpc.ManagedChannel
import io.grpc.ManagedChannelBuilder
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assumptions
import org.junit.jupiter.api.Test
import org.testcontainers.containers.GenericContainer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** The two shapes of one command a rollout serves side by side: version 1 answers a reply of version 1, version 2 a reply of version 2. */
@MessageType("cat.PlaceOrder", version = 1)
data class CatPlaceOrderV1(val orderId: String) : Command<CatReceiptV1>

@MessageType("cat.Receipt", version = 1)
data class CatReceiptV1(val orderId: String)

@MessageType("cat.PlaceOrder", version = 2)
data class CatPlaceOrderV2(val orderId: String, val quantity: Int) : Command<CatReceiptV2>

@MessageType("cat.Receipt", version = 2)
data class CatReceiptV2(val orderId: String, val total: Int)

/** The same type and version as [CatPlaceOrderV1] with another shape: a changed schema that did not get a new version. */
@MessageType("cat.PlaceOrder", version = 1)
data class CatPlaceOrderChanged(val orderId: String, val express: Boolean) : Command<CatReceiptV1>

@MessageType("cat.Shipped", version = 3)
data class CatShipped(val orderId: String) : Event

class CatServiceV1 {
    val seen = CopyOnWriteArrayList<MessageContext>()
    @CommandHandler fun place(command: CatPlaceOrderV1, ctx: MessageContext): CatReceiptV1 { seen += ctx; return CatReceiptV1("v1:${command.orderId}") }
}

class CatServiceV2 {
    val seen = CopyOnWriteArrayList<MessageContext>()
    @CommandHandler fun place(command: CatPlaceOrderV2, ctx: MessageContext): CatReceiptV2 { seen += ctx; return CatReceiptV2("v2:${command.orderId}", command.quantity * 10) }
}

class CatServiceChanged {
    @CommandHandler fun place(command: CatPlaceOrderChanged): CatReceiptV1 = CatReceiptV1(command.orderId)
}

class CatShippedConsumer {
    @EventHandler fun on(event: CatShipped) = Unit
}

/**
 * The schema catalogue end to end: this library's `Register` (the contracts it generates) against the real hub image, which keeps
 * its catalogue on. Two services of one type at `(1,1)` and `(2,2)` route exactly, `Catalog.List` shows what they declared, a changed
 * schema at the same version is refused with the hub's own text, an event consumer's contract is declared, and a request for a
 * version nobody serves is `NO_HANDLER` naming the live ones.
 */
class CatalogueEndToEndTest {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val connections = mutableListOf<HubConnection>()
    private val containers = mutableListOf<GenericContainer<*>>()
    private val channels = mutableListOf<ManagedChannel>()
    private val codec = JsonCodec()
    private val resolver = MessageTypeResolver("cat")
    private val contracts = MessageContracts(resolver, SchemaGenerator(resolver), CatalogueEndToEndTest::class.java.classLoader)
    private val settings = HubSettings(requestTimeout = null, backoffMin = Duration.ofMillis(200), backoffMax = Duration.ofSeconds(1))
    private val wait = Duration.ofSeconds(15)

    @AfterEach fun tearDown() = runBlocking {
        connections.forEach { it.stop() }
        scope.cancel()
        channels.forEach { it.shutdownNow() }
        containers.forEach { runCatching { it.stop() } }
    }

    private fun hub(): GenericContainer<*> {
        Assumptions.assumeTrue(SnodraContainers.hubImageAvailable(), "hub image under test not built")
        return SnodraContainers.hub().withEnv("SNODRA_SERVER_OTLP_ENDPOINT", "").also {
            containers += it
            it.start()
        }
    }

    private fun connect(hub: GenericContainer<*>, service: String, vararg beans: Any): HubConnection {
        val registry = HandlerRegistry(resolver).also { r -> beans.forEach { r.register(it) } }
        val dispatcher = InboundRequestDispatcher(HandlerInvoker(registry, codec), ForwardedIdentityResolver(null), codec)
        val connection = HubConnection(
            channelFactory = { ManagedChannelBuilder.forAddress(hub.host, hub.getMappedPort(7000)).usePlaintext().build() },
            serviceName = service,
            instanceId = "$service-" + UUID.randomUUID(),
            settings = settings,
            inbound = { dispatcher.dispatch(it) },
            scope = scope,
        ).also { connections += it }
        val (messages, events) = contractsOf(registry, emptyList(), contracts)
        connection.register(
            registry.commandTypes(), registry.exclusiveQueryTypes(), registry.sharedQueryTypes(), registry.subscriptionQueryTypes(), messages, events,
        )
        return connection
    }

    private fun start(connection: HubConnection) {
        connection.start()
        assertTrue(runBlocking { connection.awaitRegistered(wait) })
    }

    private fun senderOf(hub: GenericContainer<*>): HubBus {
        val connection = connect(hub, "cat-sender").also(::start)
        val registry = HandlerRegistry(resolver)
        return HubBus(connection, registry, HandlerInvoker(registry, codec), codec, resolver, true, TraceHeaders(null, null), Duration.ofSeconds(5))
    }

    private fun catalogue(hub: GenericContainer<*>) = CatalogGrpcKt.CatalogCoroutineStub(
        ManagedChannelBuilder.forAddress(hub.host, hub.getMappedPort(7000)).usePlaintext().build().also { channels += it },
    )

    @Test fun `two services of one type at (1,1) and (2,2) route exactly and Catalog List shows both with their generated schemas`() = runBlocking {
        val hub = hub()
        val v1 = CatServiceV1()
        val v2 = CatServiceV2()
        // The hub owns a type per service: the two versions are served by instances of one service during a rollout.
        start(connect(hub, "cat-orders", v1))
        start(connect(hub, "cat-orders", v2))
        val sender = senderOf(hub)

        assertEquals("v1:a", sender.send(CatPlaceOrderV1("a")).orderId)
        assertEquals("v2:b", sender.send(CatPlaceOrderV2("b", 4)).orderId)
        assertEquals(1, v1.seen.size)
        assertEquals(1, v2.seen.size)
        assertEquals("1" to "1", v1.seen.single().headers["snodra-schema-version"] to v1.seen.single().headers["snodra-response-schema-version"])
        assertEquals("2" to "2", v2.seen.single().headers["snodra-schema-version"] to v2.seen.single().headers["snodra-response-schema-version"])
        assertEquals(40, sender.send(CatPlaceOrderV2("c", 4)).total)

        val entries = catalogue(hub).list(ListCatalogRequest.getDefaultInstance()).entriesList.filter { it.type == "cat.PlaceOrder" }
        assertEquals(listOf(1 to 1, 2 to 2), entries.map { it.payloadVersion to it.responseVersion })
        for (entry in entries) {
            assertEquals(ContractKind.CONTRACT_KIND_COMMAND, entry.kind)
            assertEquals(listOf("cat-orders"), entry.servicesList)
        }
        val generatedV1 = contracts.payload(CatPlaceOrderV1::class)
        val generatedV2 = contracts.payload(CatPlaceOrderV2::class)
        assertEquals(MessageContracts.canonical(generatedV1.schema), entries[0].payloadSchema.toStringUtf8(), "the hub keeps the canonical generated schema")
        assertEquals(MessageContracts.canonical(generatedV2.schema), entries[1].payloadSchema.toStringUtf8())
        assertEquals(MessageContracts.canonical(contracts.response(CatPlaceOrderV2::class).schema), entries[1].responseSchema.toStringUtf8())
        assertTrue("\"quantity\"" in entries[1].payloadSchema.toStringUtf8() && "\"quantity\"" !in entries[0].payloadSchema.toStringUtf8())
    }

    @Test fun `a changed schema at the same version marks the second instance rejected with the hub's FAILED_PRECONDITION text`() = runBlocking {
        val hub = hub()
        start(connect(hub, "cat-orders", CatServiceV1()))

        val changed = connect(hub, "cat-orders", CatServiceChanged()).also { it.start() }
        val e = assertFailsWith<HubRegistrationRejectedException> { changed.awaitRegistered(wait) }
        assertTrue("FAILED_PRECONDITION" in e.message!!, e.message)
        assertTrue("cat.PlaceOrder (payload 1, response 1) already has a live definition with a different schema" in e.message!!, e.message)
        assertTrue("a changed schema needs a new version" in e.message!!, e.message)
        assertTrue(changed.lastRejection.value != null, "the connection is marked rejected")

        // The live contract is untouched, and the refusal listed nothing of the changed one.
        val entries = catalogue(hub).list(ListCatalogRequest.getDefaultInstance()).entriesList.filter { it.type == "cat.PlaceOrder" }
        assertEquals(listOf(1 to 1), entries.map { it.payloadVersion to it.responseVersion })
        assertTrue("\"express\"" !in entries.single().payloadSchema.toStringUtf8())
    }

    @Test fun `an event consumer's contract is declared and the hub lists it with its version, service and schema`() = runBlocking {
        val hub = hub()
        start(connect(hub, "cat-shipping", CatShippedConsumer()))
        // Events are not part of the Catalog service: the hub lists them on its HTTP API.
        val body = java.net.URI("http://${hub.host}:${hub.getMappedPort(7001)}/api/v1/catalog").toURL().readText()
        val events = codec.mapper.readTree(body).path("events").filter { it.path("type").asString() == "cat.Shipped" }
        val event = events.single()
        assertEquals(3, event.path("version").asInt(), body)
        val services = event.path("services").iterator().asSequence().map { it.asString("") }.toList()
        assertEquals(listOf("cat-shipping"), services, body)
        val schema = event.path("schema")
        val listed = if (schema.isString) schema.asString() else codec.mapper.writeValueAsString(schema)
        assertEquals(MessageContracts.canonical(contracts.payload(CatShipped::class).schema), MessageContracts.canonical(listed), "the hub keeps the generated schema")
        assertEquals(false, event.path("schemaOverride").asBoolean(), body)
    }

    @Test fun `a request for a version nobody serves is NO_HANDLER naming the live versions`() = runBlocking {
        val hub = hub()
        start(connect(hub, "cat-orders", CatServiceV2()))
        val sender = senderOf(hub)

        val e = assertFailsWith<NoHandlerException> { sender.send(CatPlaceOrderV1("lonely")) }
        assertTrue("cat.PlaceOrder (payload 1, response 1)" in e.message!!, e.message)
        assertTrue("live: (payload 2, response 2)" in e.message!!, e.message)
        assertEquals("no handler for cat.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)", e.detail, "the hub's own text")
        assertEquals("cat.PlaceOrder", e.type)
        assertEquals("v2:ok", sender.send(CatPlaceOrderV2("ok", 1)).orderId, "the served version still answers")
    }
}
