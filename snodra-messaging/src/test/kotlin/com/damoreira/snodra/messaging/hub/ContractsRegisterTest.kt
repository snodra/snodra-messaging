package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.HubRegistrationRejectedException
import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.Event
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.SchemaGenerator
import com.damoreira.snodra.messaging.config.HubAutoConfiguration
import com.damoreira.snodra.messaging.config.HubLifecycle
import com.damoreira.snodra.messaging.handler.HandlerMethod
import com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.EventHandler
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.handler.ProcessingGroup
import com.damoreira.snodra.messaging.handler.QueryHandler
import com.damoreira.snodra.messaging.saga.EndSaga
import com.damoreira.snodra.messaging.saga.Saga
import com.damoreira.snodra.messaging.saga.SagaCommandFailed
import com.damoreira.snodra.messaging.saga.SagaEventClass
import com.damoreira.snodra.messaging.saga.SagaEventHandler
import com.damoreira.snodra.messaging.saga.SagaModelScanner
import com.damoreira.snodra.messaging.saga.SagaRuntime
import com.damoreira.snodra.messaging.saga.SagaStage
import com.damoreira.snodra.messaging.saga.StartSaga
import com.damoreira.snodra.messaging.store.memory.MemoryMessageStore
import com.damoreira.snodra.messaging.test.InProcessHub
import com.damoreira.snodra.server.v1.ContractKind
import com.damoreira.snodra.server.v1.MessageContract
import com.damoreira.snodra.server.v1.Reply
import com.damoreira.snodra.server.v1.Request
import com.google.protobuf.ByteString
import io.grpc.Status
import io.grpc.inprocess.InProcessChannelBuilder
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.transaction.support.TransactionOperations
import tools.jackson.databind.PropertyNamingStrategies
import tools.jackson.databind.json.JsonMapper
import tools.jackson.module.kotlin.KotlinModule
import java.net.InetAddress
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@MessageType("ct.PlaceOrder", version = 2)
data class CtPlaceOrder(val orderId: String, val quantity: Int) : Command<CtOrderPlaced>

@MessageType("ct.OrderPlaced")
data class CtOrderPlaced(val orderId: String)

@MessageType("ct.Cancel")
data class CtCancel(val orderId: String) : Command<Unit>

@MessageType("ct.GetOrder")
data class CtGetOrder(val orderId: String) : Query<CtOrder>

@MessageType("ct.Order", version = 3)
data class CtOrder(val total: Int)

@MessageType("ct.Prices")
data class CtPrices(val sku: String) : Query<List<CtPrice>>

data class CtPrice(val amount: Int)

@MessageType("ct.Watch")
data class CtWatch(val account: Int) : SubscriptionQuery<CtBalance, CtChange>

@MessageType("ct.WatchAll")
data class CtWatchAll(val region: String) : SubscriptionQuery<CtBalance, CtChange>

@MessageType("ct.Balance", version = 6)
data class CtBalance(val value: Int)

data class CtChange(val account: Int, val delta: Int)

@MessageType("ct.Export", version = 5)
data class CtExport(val count: Int) : StreamingQuery<CtRow>

@MessageType("ct.Row", version = 4)
data class CtRow(val n: Int)

@MessageType("ct.Shipped")
data class CtShipped(val orderId: String) : Event

@MessageType("ct.Paid", version = 2)
data class CtPaid(val orderId: String, val amount: Int) : Event

@MessageType("ct.SagaStarted", version = 7)
data class CtSagaStarted(val orderId: String) : Event

@MessageType("ct.Tick", version = 1)
data class CtTickOne(val at: String) : Event

@MessageType("ct.Tick", version = 2)
data class CtTickTwo(val at: String) : Event

@MessageType("ct.Tick", version = 1)
data class CtTickWider(val at: String, val zone: String) : Event

@MessageType("ct.Tick", version = 1)
data class CtTickSame(val at: String) : Event

class CtOrderHandlers {
    @CommandHandler fun place(command: CtPlaceOrder): CtOrderPlaced = CtOrderPlaced(command.orderId)
    @CommandHandler fun cancel(command: CtCancel) = Unit
    @QueryHandler fun get(query: CtGetOrder): CtOrder = CtOrder(1)
    @QueryHandler(shared = true) fun prices(query: CtPrices): List<CtPrice> = emptyList()
    @QueryHandler fun watch(query: CtWatch): CtBalance = CtBalance(1)
    @QueryHandler(shared = true) fun watchAll(query: CtWatchAll): CtBalance = CtBalance(1)
    @QueryHandler fun export(query: CtExport): Flow<CtRow> = flow { emit(CtRow(1)) }
}

class CtShippingProjection {
    @EventHandler fun on(event: CtShipped) = Unit
    @EventHandler fun on(event: CtPaid) = Unit
}

@ProcessingGroup("audit")
class CtAuditProjection {
    @EventHandler fun on(event: CtPaid) = Unit
}

class CtLateHandler { @CommandHandler fun handle(command: CtLate) = Unit }

@MessageType("ct.Late")
data class CtLate(val id: String) : Command<Unit>

class CtTickOneHandler { @EventHandler fun on(event: CtTickOne) = Unit }
@ProcessingGroup("ticks") class CtTickTwoHandler { @EventHandler fun on(event: CtTickTwo) = Unit }
class CtTickTwoDefaultHandler { @EventHandler fun on(event: CtTickTwo) = Unit }
class CtTickWiderHandler { @EventHandler fun on(event: CtTickWider) = Unit }
class CtTickSameHandler { @EventHandler fun on(event: CtTickSame) = Unit }

class CtFailureHandlers { @EventHandler fun on(event: SagaCommandFailed) = Unit }

@Saga
class CtFailureSaga {
    @StartSaga
    @SagaEventHandler(associationProperty = "orderId")
    fun on(event: CtSagaStarted) = Unit

    @SagaEventHandler(associationProperty = "sagaId")
    fun on(event: SagaCommandFailed) = Unit
}

@Saga
class CtPaymentSaga {
    @StartSaga
    @SagaEventHandler(associationProperty = "orderId")
    fun on(event: CtSagaStarted) = Unit

    @EndSaga
    @SagaEventHandler(associationProperty = "orderId")
    fun on(event: CtPaid) = Unit
}

@MessageType("ct.Loop")
data class CtLoop(val next: CtLoop?) : Command<Unit>

class CtLoopHandler { @CommandHandler fun handle(command: CtLoop) = Unit }

@MessageType("ct.SnakeCase")
data class CtSnakeCase(val orderId: String, val lineItems: List<String>) : Command<Unit>

class CtSnakeHandler { @CommandHandler fun handle(command: CtSnakeCase) = Unit }

@Configuration(proxyBeanMethods = false)
class CtSnakeConfig {
    @Bean fun snakeHandler() = CtSnakeHandler()
    @Bean fun jsonCodec() = JsonCodec(
        JsonMapper.builder().addModule(KotlinModule.Builder().build()).propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE).build(),
    )
}

@Configuration(proxyBeanMethods = false)
class CtLoopConfig {
    @Bean fun loopHandler() = CtLoopHandler()
}

class ContractsRegisterTest {
    private val hub = InProcessHub().start()
    private val extraHubs = mutableListOf<InProcessHub>()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val connections = mutableListOf<HubConnection>()
    private val clients = mutableListOf<HubConnections>()
    private val resolver = MessageTypeResolver("ct")
    private val contracts = MessageContracts(resolver, SchemaGenerator(resolver), ContractsRegisterTest::class.java.classLoader)
    private val fast = HubSettings(requestTimeout = Duration.ofSeconds(2), backoffMin = Duration.ofMillis(20), backoffMax = Duration.ofMillis(200))
    private val wait = Duration.ofSeconds(5)

    @AfterEach fun tearDown() = runBlocking {
        connections.forEach { it.stop() }
        clients.forEach { it.stop() }
        scope.cancel()
        extraHubs.forEach { it.close() }
        hub.close()
    }

    private fun registryOf(vararg beans: Any) = HandlerRegistry(resolver).also { registry -> beans.forEach { registry.register(it) } }

    private fun saga(): SagaRuntime = SagaRuntime(
        types = SagaModelScanner(resolver, JsonCodec()).scan(listOf(CtPaymentSaga::class)),
        ports = MemoryMessageStore().sagas,
        tx = TransactionOperations.withoutTransaction(),
        codec = JsonCodec(),
        typeResolver = resolver,
        beans = { error("no bean $it") },
    )

    private fun connection(instanceId: String, serviceName: String = "svc-$instanceId", settings: HubSettings = fast, target: InProcessHub = hub) = HubConnection(
        { InProcessChannelBuilder.forName(target.name).build() }, serviceName, instanceId, settings, { req -> Reply.newBuilder().setRequestId(req.id).build() }, scope,
    ).also { connections += it }

    /** Registers what [registry] handles, with the contracts [contractsOf] makes of it, the way the lifecycle announces it. */
    private fun HubConnection.announce(registry: HandlerRegistry, sagas: List<SagaStage> = emptyList()) {
        val (messages, events) = contractsOf(registry, sagas, contracts)
        register(
            registry.commandTypes(), registry.exclusiveQueryTypes(), registry.sharedQueryTypes(), registry.subscriptionQueryTypes(), messages, events,
        )
    }

    private fun contractOf(register: com.damoreira.snodra.server.v1.Register, type: String): MessageContract = register.contractsList.single { it.type == type }

    private fun canonical(json: ByteString) = MessageContracts.canonical(json.toStringUtf8())

    @Test fun `Register carries one contract per handled type with matching flags`() = runBlocking {
        val registry = registryOf(CtOrderHandlers())
        val conn = connection("a").also { it.announce(registry) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))

        val register = hub.lastRegisterFrom("a")!!
        assertEquals(
            listOf("ct.Cancel", "ct.Export", "ct.GetOrder", "ct.PlaceOrder", "ct.Prices", "ct.Watch", "ct.WatchAll"), register.contractsList.map { it.type },
            "one contract per handled type, sorted",
        )
        assertEquals(setOf("ct.Cancel", "ct.PlaceOrder"), register.commandTypesList.toSet())

        val place = contractOf(register, "ct.PlaceOrder")
        assertEquals(ContractKind.CONTRACT_KIND_COMMAND, place.kind)
        assertFalse(place.shared || place.subscription)
        assertEquals(2, place.payloadVersion)
        assertEquals(1, place.responseVersion, "the reply type has a name and the default version")
        assertEquals(canonical(place.payloadSchema), contracts.payload(CtPlaceOrder::class).schema)
        assertEquals(contracts.response(CtPlaceOrder::class).schema, canonical(place.responseSchema))
        assertEquals("ct.OrderPlaced", tree(place.responseSchema)["title"].asString())
        assertFalse(place.schemaOverride)

        val cancel = contractOf(register, "ct.Cancel")
        assertEquals(ContractKind.CONTRACT_KIND_COMMAND, cancel.kind)
        assertEquals(1, cancel.payloadVersion)
        assertEquals("ct.Cancel.Response", tree(cancel.responseSchema)["title"].asString(), "a Unit reply is titled by its request")

        val get = contractOf(register, "ct.GetOrder")
        assertEquals(ContractKind.CONTRACT_KIND_QUERY, get.kind)
        assertFalse(get.shared || get.subscription)
        assertEquals(3, get.responseVersion)

        val export = contractOf(register, "ct.Export")
        assertEquals(ContractKind.CONTRACT_KIND_QUERY, export.kind)
        assertEquals(5, export.payloadVersion)
        assertEquals(4, export.responseVersion, "a streaming query's response is its item type")
        assertEquals("ct.Row", tree(export.responseSchema)["title"].asString())

        assertEquals(emptyList(), register.eventContractsList)
        assertEquals(hub.contracts().map { it.type }, register.contractsList.map { it.type })
    }

    @Test fun `a shared query and a subscription query carry their flags`() = runBlocking {
        val registry = registryOf(CtOrderHandlers())
        val conn = connection("a").also { it.announce(registry) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))

        val register = hub.lastRegisterFrom("a")!!
        val prices = contractOf(register, "ct.Prices")
        assertTrue(prices.shared)
        assertFalse(prices.subscription)
        assertEquals(listOf("ct.Prices", "ct.WatchAll"), register.sharedQueryTypesList)

        val watch = contractOf(register, "ct.Watch")
        assertTrue(watch.subscription)
        assertFalse(watch.shared)
        assertEquals(ContractKind.CONTRACT_KIND_QUERY, watch.kind)
        assertEquals(6, watch.responseVersion, "the version of the initial type")
        val response = tree(watch.responseSchema)
        assertEquals("ct.Watch.Response", response["title"].asString())
        assertEquals(setOf("initial", "update"), response["\$defs"].propertyNames().asSequence().toSet())

        val both = contractOf(register, "ct.WatchAll")
        assertTrue(both.shared && both.subscription)
        assertEquals(listOf("ct.Watch", "ct.WatchAll"), register.subscriptionQueryTypesList)
    }

    @Test fun `consumed events and saga events carry event contracts`() = runBlocking {
        val registry = registryOf(CtOrderHandlers(), CtShippingProjection(), CtAuditProjection())
        val conn = connection("a").also { it.announce(registry, listOf(saga())) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))

        val events = hub.lastRegisterFrom("a")!!.eventContractsList
        assertEquals(
            listOf("ct.Paid" to 2, "ct.SagaStarted" to 7, "ct.Shipped" to 1), events.map { it.type to it.payloadVersion },
            "once per type across the handlers of every processor and the sagas, sorted",
        )
        val paid = events.single { it.type == "ct.Paid" }
        assertEquals(contracts.payload(CtPaid::class).schema, canonical(paid.payloadSchema))
        assertFalse(paid.schemaOverride)
        assertEquals(listOf("ct.Paid", "ct.SagaStarted", "ct.Shipped"), hub.eventContracts().map { it.type })
    }

    @Test fun `the saga failure notice is local and never declared as an event contract`() {
        val stage = SagaRuntime(
            types = SagaModelScanner(resolver, JsonCodec()).scan(listOf(CtFailureSaga::class)),
            ports = MemoryMessageStore().sagas, tx = TransactionOperations.withoutTransaction(), codec = JsonCodec(), typeResolver = resolver, beans = { error("no bean $it") },
        )
        assertTrue("snodra.SagaCommandFailed" in stage.eventTypes(), "the saga does handle the notice")
        val (_, events) = contractsOf(registryOf(CtFailureHandlers(), CtShippingProjection()), listOf(stage), contracts)
        assertEquals(listOf("ct.Paid", "ct.SagaStarted", "ct.Shipped"), events.map { it.type })
    }

    @Test fun `a service that only publishes an event type declares nothing for it`() {
        val (messages, events) = contractsOf(registryOf(CtOrderHandlers()), listOf(saga()), contracts)
        assertEquals(7, messages.size)
        assertEquals(listOf("ct.Paid", "ct.SagaStarted"), events.map { it.type })
    }

    @Test fun `two handlers of one event type with different versions fail startup`() {
        val registry = registryOf(CtTickOneHandler(), CtTickTwoHandler())
        val e = assertFailsWith<InvalidContractException> { contractsOf(registry, emptyList(), contracts) }
        assertTrue("'ct.Tick'" in e.message!!, e.message)
        assertTrue("CtTickOneHandler.on" in e.message!! && "CtTickTwoHandler.on" in e.message!!, "names both handlers: ${e.message}")
        assertTrue("different versions" in e.message!!, e.message)
    }

    @Test fun `two handler classes of one event type in one processor with different versions fail at registration, without a hub`() {
        val registry = HandlerRegistry(resolver).also { it.register(CtTickOneHandler()) }
        val other = CtTickTwoDefaultHandler()
        val e = assertFailsWith<InvalidContractException> { registry.register(other) }
        assertTrue("'ct.Tick'" in e.message!! && "processor 'default'" in e.message!!, e.message)
        assertTrue("CtTickOneHandler.on" in e.message!! && "CtTickTwoDefaultHandler.on" in e.message!!, "names both handlers: ${e.message}")
        assertEquals(1, registry.eventHandlers("ct.Tick").size, "nothing of the refused bean is registered")
        assertEquals(1, registry.eventHandlers("ct.Tick", "default").size)
    }

    @Test fun `two handlers of one event type with different schemas fail startup`() {
        val registry = registryOf(CtTickOneHandler(), CtTickWiderHandler())
        val e = assertFailsWith<InvalidContractException> { contractsOf(registry, emptyList(), contracts) }
        assertTrue("'ct.Tick'" in e.message!! && "different schemas" in e.message!!, e.message)
    }

    @Test fun `two handlers of one event type that agree declare it once`() {
        val (_, events) = contractsOf(registryOf(CtTickOneHandler(), CtTickSameHandler()), emptyList(), contracts)
        assertEquals(listOf("ct.Tick" to 1), events.map { it.type to it.payloadVersion })
    }

    @Test fun `a saga stage that lists an event type without its class stops the startup, naming the type`() {
        val stage = object : SagaStage {
            override fun interested(type: String) = true
            override fun process(type: String, payload: ByteArray, ctx: com.damoreira.snodra.messaging.MessageContext) = false
            override fun eventTypes() = setOf("ct.Opaque")
        }
        val e = assertFailsWith<InvalidContractException> { contractsOf(registryOf(), listOf(stage), contracts) }
        assertTrue("'ct.Opaque'" in e.message!!, e.message)
    }

    @Test fun `a saga stage that names the class declares its event`() {
        val stage = object : SagaStage {
            override fun interested(type: String) = true
            override fun process(type: String, payload: ByteArray, ctx: com.damoreira.snodra.messaging.MessageContext) = false
            override fun eventTypes() = setOf("ct.Shipped")
            override fun eventClasses() = mapOf("ct.Shipped" to listOf(SagaEventClass("ct.Fulfilment", "on", CtShipped::class)))
        }
        assertEquals(listOf("ct.Shipped"), contractsOf(registryOf(), listOf(stage), contracts).second.map { it.type })
    }

    @Test fun `an invalid contract fails the lifecycle before any hub is dialled`() = runBlocking {
        val dialled = AtomicInteger()
        val registry = registryOf(CtLoopHandler())
        val connectionsOfService = HubConnections(
            targets = HubTargets.Static(listOf(hub.name)),
            channelFactory = HubChannelFactory { dialled.incrementAndGet(); InProcessChannelBuilder.forName(hub.name).build() },
            serviceName = "svc", instanceId = "x", settings = fast, inbound = { Reply.getDefaultInstance() }, scope = scope,
        ).also { clients += it }
        val lifecycle = HubLifecycle(connectionsOfService, registry, scope, declare = { handlers -> declaredBy(handlers, emptyList(), contracts) })

        val e = assertFailsWith<InvalidContractException> { lifecycle.start() }
        assertTrue("ct.Loop" in e.message!!, e.message)
        assertFalse(lifecycle.isRunning)
        delay(200)
        assertEquals(0, dialled.get(), "no connection attempt")
        assertEquals(emptySet(), hub.connectedInstances())
    }

    @Test fun `the application's codec names the properties of the declared schemas`() {
        val dialled = AtomicInteger()
        ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, HubAutoConfiguration::class.java))
            .withPropertyValues(
                "snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=ct", "snodra.messaging.hub.enabled=true",
                "snodra.messaging.hub.address=ignored:1",
            )
            .withBean("snodraHubChannelFactory", HubChannelFactory::class.java, { HubChannelFactory { dialled.incrementAndGet(); hub.channel() } })
            .withUserConfiguration(CtSnakeConfig::class.java)
            .run { context ->
                assertNull(context.startupFailure)
                val instance = context.getBean(HubConnections::class.java).instanceId
                withTimeoutBlocking { hub.lastRegisterFrom(instance) != null }
                val schema = tree(contractOf(hub.lastRegisterFrom(instance)!!, "ct.SnakeCase").payloadSchema)
                assertEquals(setOf("order_id", "line_items"), schema["properties"].propertyNames().asSequence().toSet())
                assertEquals("""["line_items","order_id"]""", schema["required"].toString())
            }
    }

    @Test fun `a type no schema can describe fails the startup naming the type, before connecting`() {
        val dialled = AtomicInteger()
        ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, HubAutoConfiguration::class.java))
            .withPropertyValues(
                "snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=ct", "snodra.messaging.hub.enabled=true",
                "snodra.messaging.hub.address=ignored:1",
            )
            .withBean("snodraHubChannelFactory", HubChannelFactory::class.java, { HubChannelFactory { dialled.incrementAndGet(); hub.channel() } })
            .withUserConfiguration(CtLoopConfig::class.java)
            .run { context ->
                val failure = assertNotNull(context.startupFailure)
                var cause: Throwable? = failure
                while (cause != null && cause !is InvalidContractException) cause = cause.cause
                assertTrue(cause is InvalidContractException && "ct.Loop" in cause.message!!, failure.toString())
                assertEquals(0, dialled.get())
            }
    }

    @Test fun `a draining Register carries no contracts, and the next stream carries them again`() = runBlocking {
        val registry = registryOf(CtOrderHandlers(), CtShippingProjection())
        val conn = connection("a").also { it.announce(registry) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))
        assertTrue(hub.lastRegisterFrom("a")!!.contractsCount > 0)

        val during = AtomicReference<com.damoreira.snodra.server.v1.Register>()
        assertTrue(conn.rollOver(Duration.ofSeconds(2), Duration.ofSeconds(5), onDrained = { during.set(hub.lastRegisterFrom("a")) }))

        val drain = during.get()
        assertEquals(emptyList(), drain.commandTypesList + drain.queryTypesList + drain.sharedQueryTypesList)
        assertEquals(0, drain.contractsCount)
        assertEquals(0, drain.eventContractsCount)
        val back = hub.lastRegisterFrom("a")!!
        assertEquals(7, back.contractsCount, "the new stream declares everything again")
        assertEquals(2, back.eventContractsCount)
    }

    @Test fun `the Register of a stop carries no contracts, and a hub has none of them live`() = runBlocking {
        val registry = registryOf(CtOrderHandlers())
        val conn = connection("a").also { it.announce(registry) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))
        assertEquals(7, hub.contracts().size)

        conn.register(emptySet(), emptySet())
        assertTrue(conn.awaitRegistered(wait))
        assertEquals(0, hub.lastRegisterFrom("a")!!.contractsCount)
        assertEquals(emptyList(), hub.contracts())
    }

    @Test fun `every re-register carries the contracts, a reconnect too`() = runBlocking {
        val registry = registryOf(CtOrderHandlers())
        val conn = connection("a").also { it.announce(registry) }
        conn.start()
        assertTrue(conn.awaitRegistered(wait))
        conn.announce(registry)
        assertTrue(conn.awaitRegistered(wait))
        assertEquals(7, hub.lastRegisterFrom("a")!!.contractsCount)

        val before = hub.registrationsFrom("a")
        hub.dropInstance("a")
        withTimeoutBlocking { hub.registrationsFrom("a") > before }
        assertEquals(7, hub.lastRegisterFrom("a")!!.contractsCount)
    }

    @Test fun `a revived Register carries the contracts again`() = runBlocking<Unit> {
        val a = InProcessHub().start().also { extraHubs += it }
        val b = InProcessHub().start().also { extraHubs += it }
        val routes = java.util.concurrent.ConcurrentHashMap(mapOf("10.0.0.1:7000" to a.name, "10.0.0.2:7000" to b.name))
        val answer = AtomicReference(listOf("10.0.0.1", "10.0.0.2"))
        val release = CompletableDeferred<Unit>()
        val registry = registryOf(CtOrderHandlers(), CtShippingProjection())
        val x = HubConnections(
            targets = HubTargets.Dns("snodra-server", 7000),
            channelFactory = HubChannelFactory { target -> InProcessChannelBuilder.forName(routes[target] ?: target).build() },
            serviceName = "svc-x", instanceId = "x", settings = fast,
            inbound = { req -> release.await(); Reply.newBuilder().setRequestId(req.id).setPayload(ByteString.copyFromUtf8("{}")).build() },
            scope = scope, dnsRefresh = Duration.ofMillis(100), resolver = { answer.get().map(InetAddress::getByName) },
        ).also { clients += it }
        val (messages, events) = contractsOf(registry, emptyList(), contracts)
        x.register(
            registry.commandTypes(), registry.exclusiveQueryTypes(), registry.sharedQueryTypes(), registry.subscriptionQueryTypes(), messages, events,
        )
        x.start()
        withTimeoutBlocking { x.liveHubIds().toSet() == setOf(a.hubId, b.hubId) }
        assertTrue(x.awaitRegistered(wait))
        for (hub in listOf(a, b)) {
            assertEquals(7, hub.lastRegisterFrom("x")!!.contractsCount, "a new target declares the contracts")
            assertEquals(2, hub.lastRegisterFrom("x")!!.eventContractsCount)
        }

        val sender = connection("s", target = a).also { it.start(); assertTrue(it.awaitRegistered(wait)) }
        val call = async { sender.send(Request.newBuilder().setId("r1").setType("ct.Cancel").setTimeoutMs(5_000).setPayload(ByteString.copyFromUtf8("{}")).build()) }
        withTimeoutBlocking { x.inFlightHandlers.value == 1 }

        answer.set(listOf("10.0.0.2")) // the busy stream to hub A drains: an empty Register
        withTimeoutBlocking { x.connections().map { it.target } == listOf("10.0.0.2:7000") }
        withTimeoutBlocking { a.lastRegisterFrom("x")!!.contractsCount == 0 }
        assertEquals(0, a.lastRegisterFrom("x")!!.eventContractsCount)
        assertEquals(emptyList(), a.contracts())

        answer.set(listOf("10.0.0.1", "10.0.0.2")) // and comes back within the drain window
        withTimeoutBlocking { x.connections().size == 2 }
        withTimeoutBlocking { a.lastRegisterFrom("x")!!.contractsCount == 7 }
        assertEquals(2, a.lastRegisterFrom("x")!!.eventContractsCount)
        assertEquals(1, a.streamsOpenedBy("x"), "revived, never dialled a second time")
        assertEquals(7, a.contracts().size)

        release.complete(Unit)
        call.await()
    }

    @Test fun `FAILED_PRECONDITION is a refusal with at most one Register in 1 s`() = runBlocking {
        val holder = connection("a", serviceName = "svc")
        holder.register(setOf("ct.Ping"), emptySet(), contracts = listOf(pingContract("""{"type":"object","title":"one"}""")))
        holder.start()
        assertTrue(holder.awaitRegistered(wait))

        // Back-off of a second at least: the refusal is retried at the cap, never at the floor.
        val slow = fast.copy(backoffMin = Duration.ofMillis(20), backoffMax = Duration.ofSeconds(2))
        val rival = connection("b", serviceName = "svc", settings = slow)
        rival.register(setOf("ct.Ping"), emptySet(), contracts = listOf(pingContract("""{"type":"object","title":"two"}""")))
        rival.start()

        val status = withTimeout(5_000) { rival.lastRejection.first { it != null } }!!
        assertEquals(Status.Code.FAILED_PRECONDITION, status.code)
        assertTrue("a changed schema needs a new version" in status.description!!, status.description)
        val registers = { hub.tokensSeenFrom("b").size }
        assertEquals(1, registers())
        delay(1_000)
        assertEquals(1, registers(), "no Register within the second after the refusal")
        val e = assertFailsWith<HubRegistrationRejectedException> { rival.awaitRegistered(wait) }
        assertTrue("FAILED_PRECONDITION" in e.message!! && "different schema" in e.message!!, e.message)
        assertEquals(setOf("a"), hub.connectedInstances())
    }


    @Test fun `a handler added after the start is announced with its contract, from one snapshot`() = runBlocking<Unit> {
        val registry = registryOf(CtOrderHandlers())
        val clientConnections = HubConnections(
            targets = HubTargets.Static(listOf(hub.name)),
            channelFactory = HubChannelFactory { InProcessChannelBuilder.forName(hub.name).build() },
            serviceName = "svc", instanceId = "late", settings = fast, inbound = { Reply.getDefaultInstance() }, scope = scope,
        ).also { clients += it }
        val lifecycle = HubLifecycle(clientConnections, registry, scope, declare = { handlers -> declaredBy(handlers, emptyList(), contracts) })
        lifecycle.start()
        assertTrue(clientConnections.awaitRegistered(wait))

        registry.register(CtLateHandler())
        withTimeoutBlocking { hub.lastRegisterFrom("late")?.commandTypesList?.contains("ct.Late") == true }
        val register = hub.lastRegisterFrom("late")!!
        assertEquals(
            (register.commandTypesList + register.queryTypesList + register.sharedQueryTypesList).toSet(), register.contractsList.map { it.type }.toSet(),
            "every listed type has its contract, and nothing else does",
        )
        lifecycle.stop()
    }

    @Test fun `a late handler with an invalid contract is refused before it is added and leaves nothing behind`() = runBlocking<Unit> {
        val registry = registryOf(CtOrderHandlers())
        val clientConnections = HubConnections(
            targets = HubTargets.Static(listOf(hub.name)),
            channelFactory = HubChannelFactory { InProcessChannelBuilder.forName(hub.name).build() },
            serviceName = "svc", instanceId = "late-bad", settings = fast, inbound = { Reply.getDefaultInstance() }, scope = scope,
        ).also { clients += it }
        val lifecycle = HubLifecycle(clientConnections, registry, scope, declare = { handlers -> declaredBy(handlers, emptyList(), contracts) })
        lifecycle.start()
        assertTrue(clientConnections.awaitRegistered(wait))
        val registrations = hub.registrationsFrom("late-bad")
        val bean = CtLoopHandler()

        val e = assertFailsWith<InvalidContractException> { registry.register(bean) }
        assertTrue("ct.Loop" in e.message!!, e.message)
        assertFalse("ct.Loop" in registry.commandTypes(), "not registered")
        delay(300)
        assertEquals(registrations, hub.registrationsFrom("late-bad"), "not announced")
        assertFalse(hub.lastRegisterFrom("late-bad")!!.commandTypesList.contains("ct.Loop"))
        // The refused bean was not left marked as registered: registering it again is judged again, not silently skipped.
        assertFailsWith<InvalidContractException> { registry.register(bean) }
        lifecycle.stop()
    }

    private fun pingContract(schema: String): MessageContract = MessageContract.newBuilder()
        .setType("ct.Ping").setKind(ContractKind.CONTRACT_KIND_COMMAND).setPayloadVersion(1).setResponseVersion(1)
        .setPayloadSchema(ByteString.copyFromUtf8(schema)).setResponseSchema(ByteString.copyFromUtf8("""{"type":"object"}""")).build()

    private fun tree(json: ByteString) = JsonCodec().decodeTree(json.toByteArray())

    private fun withTimeoutBlocking(condition: () -> Boolean) = runBlocking {
        withTimeout(5_000) { while (!condition()) delay(10) }
    }
}
