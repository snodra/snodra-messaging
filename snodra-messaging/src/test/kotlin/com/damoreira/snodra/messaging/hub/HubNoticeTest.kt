package com.damoreira.snodra.messaging.hub

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.google.protobuf.ByteString
import com.damoreira.snodra.server.v1.Notice
import com.damoreira.snodra.server.v1.NoticeKind
import com.damoreira.snodra.server.v1.Reply
import com.damoreira.snodra.server.v1.Request
import com.damoreira.snodra.server.v1.RequestKind
import com.damoreira.snodra.server.v1.ServerMessage
import com.damoreira.snodra.messaging.test.InProcessHub
import io.grpc.inprocess.InProcessChannelBuilder
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** `ServerMessage.notice`: logged once per contract per stream session, counted and handed to the [HubNoticeListener]s. */
class HubNoticeTest {
    private val hub = InProcessHub().apply { catalog = false }.start()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val clients = mutableListOf<HubConnections>()
    private val wait = Duration.ofSeconds(5)
    private val fast = HubSettings(requestTimeout = Duration.ofSeconds(2), backoffMin = Duration.ofMillis(20), backoffMax = Duration.ofMillis(200))

    private val logs = listOf(HubConnection::class.java, HubConnections::class.java).map { LoggerFactory.getLogger(it) as Logger }
    private val appender = ListAppender<ILoggingEvent>()

    @BeforeEach fun captureLog() {
        appender.start()
        logs.forEach { it.addAppender(appender) }
    }

    @AfterEach fun tearDown() = runBlocking {
        logs.forEach { it.detachAppender(appender) }
        clients.forEach { it.stop() }
        scope.cancel()
        hub.close()
    }

    private fun client(
        instanceId: String,
        listeners: List<HubNoticeListener> = emptyList(),
        inbound: suspend (Request) -> Reply = { req -> Reply.newBuilder().setRequestId(req.id).setPayload(ByteString.copyFromUtf8("{}")).build() },
    ) = HubConnections(
        targets = HubTargets.Static(listOf(hub.name)),
        channelFactory = { target -> InProcessChannelBuilder.forName(target).build() },
        serviceName = "svc-$instanceId",
        instanceId = instanceId,
        settings = fast,
        inbound = inbound,
        scope = scope,
        noticeListeners = { listeners },
    ).also { clients += it }

    private fun notice(
        kind: Int = NoticeKind.NOTICE_KIND_DEPRECATED_VALUE,
        type: String = "orders.PlaceOrder",
        payloadVersion: Int = 2,
        responseVersion: Int = 1,
        event: Boolean = false,
        message: String = "orders.PlaceOrder v2 is deprecated: move to v3",
        retireAtMs: Long = 0,
    ): ServerMessage = ServerMessage.newBuilder().setNotice(
        Notice.newBuilder().setKindValue(kind).setType(type).setPayloadVersion(payloadVersion).setResponseVersion(responseVersion)
            .setEvent(event).setMessage(message).setRetireAtMs(retireAtMs),
    ).build()

    /** The notice log lines (the connection's), not the listener failures. */
    private fun warnings() = appender.list.filter { it.level == Level.WARN && it.loggerName == HubConnection::class.java.name && "notice" in it.formattedMessage }

    private fun count(registry: SimpleMeterRegistry, kind: String, type: String): Double =
        registry.find("snodra.hub.client.notices").tags("kind", kind, "type", type).functionCounter()?.count() ?: 0.0

    private suspend fun eventually(condition: () -> Boolean) = withTimeout(5_000) { while (!condition()) delay(10) }

    @Test fun `notice is logged, counted and passed to callback`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client("a", listOf(HubNoticeListener { seen += it }))
        val registry = SimpleMeterRegistry()
        HubClientMetrics(conns).bindTo(registry)
        conns.start()
        assertTrue(conns.awaitRegistered(wait))

        val retireAt = Instant.parse("2027-03-01T00:00:00Z")
        hub.inject("a", notice(retireAtMs = retireAt.toEpochMilli()))
        eventually { seen.isNotEmpty() }

        assertEquals(
            HubNotice(
                kind = HubNoticeKind.DEPRECATED, type = "orders.PlaceOrder", payloadVersion = 2, responseVersion = 1, event = false,
                message = "orders.PlaceOrder v2 is deprecated: move to v3", retireAt = retireAt, hubId = hub.hubId,
            ),
            seen.single(),
        )
        assertEquals(1.0, count(registry, "deprecated", "orders.PlaceOrder"))
        val warning = warnings().single().formattedMessage
        assertTrue(hub.hubId in warning && "orders.PlaceOrder" in warning && "move to v3" in warning, warning)
        assertTrue("(retires at 2027-03-01T00:00:00.000Z)" in warning, "the retirement date in RFC 3339 UTC with milliseconds, as every library logs it: $warning")

        hub.inject("a", notice(kind = NoticeKind.NOTICE_KIND_INCOMPATIBLE_VALUE, type = "orders.OrderPlaced", payloadVersion = 1, responseVersion = 0, event = true))
        eventually { seen.size == 2 }
        assertEquals(HubNoticeKind.INCOMPATIBLE, seen[1].kind)
        assertTrue(seen[1].event)
        assertEquals(null, seen[1].retireAt)
        assertEquals(1.0, count(registry, "incompatible", "orders.OrderPlaced"))
    }

    @Test fun `a retirement date past year 9999 is no date`() {
        fun retireAt(ms: Long) = HubNotice.of(notice(retireAtMs = ms).notice, "hub-1").retireAt
        assertEquals(null, retireAt(253_402_300_800_000))
        assertEquals(Instant.parse("9999-12-31T23:59:59.999Z"), retireAt(253_402_300_799_999))
        assertEquals(null, retireAt(0))
        assertEquals(null, retireAt(-5))
        assertEquals(null, retireAt(Long.MAX_VALUE))
    }

    @Test fun `the log line says an incompatible notice`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client("a", listOf(HubNoticeListener { seen += it }))
        conns.start()
        assertTrue(conns.awaitRegistered(wait))
        hub.inject("a", notice(kind = NoticeKind.NOTICE_KIND_INCOMPATIBLE_VALUE))
        hub.inject("a", notice())
        eventually { seen.size == 2 }
        val lines = warnings().map { it.formattedMessage }
        assertTrue(lines[0].startsWith("Hub ${hub.hubId} sent an incompatible notice for orders.PlaceOrder v2 (response v1): "), lines[0])
        assertTrue(lines[1].startsWith("Hub ${hub.hubId} sent a deprecated notice for "), lines[1])
    }

    @Test fun `notice logged once per contract per session`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client("a", listOf(HubNoticeListener { seen += it }))
        val registry = SimpleMeterRegistry()
        HubClientMetrics(conns).bindTo(registry)
        conns.start()
        assertTrue(conns.awaitRegistered(wait))

        hub.inject("a", notice())
        hub.inject("a", notice(message = "worded differently"))
        hub.inject("a", notice(payloadVersion = 3))
        eventually { seen.size == 3 }
        assertEquals(2, warnings().size, "one warning per (kind, type, payload version, response version, event)")
        assertEquals(3.0, count(registry, "deprecated", "orders.PlaceOrder"), "every notice is counted")

        // A new stream session logs it again.
        hub.dropInstance("a")
        eventually { hub.streamsOpenedBy("a") == 2 && hub.connectedInstances().contains("a") }
        assertTrue(conns.awaitRegistered(wait))
        hub.inject("a", notice())
        eventually { seen.size == 4 }
        assertEquals(3, warnings().size)
    }

    @Test fun `unknown notice kind is counted as unknown`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client("a", listOf(HubNoticeListener { seen += it }))
        val registry = SimpleMeterRegistry()
        HubClientMetrics(conns).bindTo(registry)
        conns.start()
        assertTrue(conns.awaitRegistered(wait))

        hub.inject("a", notice(kind = 7))
        hub.inject("a", notice(kind = NoticeKind.NOTICE_KIND_UNSPECIFIED_VALUE, type = "orders.Other"))
        eventually { seen.size == 2 }
        assertEquals(listOf(HubNoticeKind.UNKNOWN, HubNoticeKind.UNKNOWN), seen.map { it.kind })
        assertEquals(1.0, count(registry, "unknown", "orders.PlaceOrder"))
        assertEquals(1.0, count(registry, "unknown", "orders.Other"))
        assertEquals(2, warnings().size)
        assertTrue(conns.connected.value, "the stream stays up")
        assertEquals(1, hub.streamsOpenedBy("a"))
    }

    @Test fun `notice callback failure does not break the stream`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val handler = client(
            "b",
            listOf(HubNoticeListener { throw IllegalStateException("listener broke") }, HubNoticeListener { seen += it }),
        ) { req -> Reply.newBuilder().setRequestId(req.id).setPayload(ByteString.copyFromUtf8("{\"by\":\"b\"}")).build() }
        handler.register(setOf("test.Ping"), emptySet())
        handler.start()
        assertTrue(handler.awaitRegistered(wait))
        val sender = client("a").apply { start(); assertTrue(awaitRegistered(wait)) }

        hub.inject("b", notice())
        eventually { seen.size == 1 }
        eventually { appender.list.any { it.level == Level.WARN && it.throwableProxy?.message == "listener broke" } }

        val reply = sender.send(
            Request.newBuilder().setId(UUID.randomUUID().toString()).setKind(RequestKind.COMMAND).setType("test.Ping")
                .setPayload(ByteString.copyFromUtf8("{}")).setTimeoutMs(2_000).build(),
        )
        assertEquals("{\"by\":\"b\"}", reply.reply.payload.toStringUtf8())
        hub.inject("b", notice(type = "orders.Next"))
        eventually { seen.size == 2 }
        assertEquals(1, hub.streamsOpenedBy("b"))
    }

    @Test fun `a listener throwing an Error does not end the listeners' lane`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client(
            "a",
            listOf(HubNoticeListener { if (it.type == "orders.First") throw StackOverflowError("deep") }, HubNoticeListener { seen += it }),
        )
        conns.start()
        assertTrue(conns.awaitRegistered(wait))

        hub.inject("a", notice(type = "orders.First"))
        hub.inject("a", notice(type = "orders.Second"))
        eventually { seen.map { it.type } == listOf("orders.First", "orders.Second") }
        val failure = appender.list.single { it.level == Level.WARN && it.loggerName == HubConnections::class.java.name && "failed" in it.formattedMessage }
        assertTrue(HubNoticeTest::class.java.name in failure.formattedMessage, failure.formattedMessage) // the listener's class (a lambda in this test)
        assertEquals(StackOverflowError::class.java.name, failure.throwableProxy?.className, "the stack trace is kept")
    }

    @Test fun `a listener throwing a CancellationException does not end the listeners' lane`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        val conns = client(
            "a",
            listOf(HubNoticeListener { if (it.type == "orders.First") throw java.util.concurrent.CancellationException("gave up") }, HubNoticeListener { seen += it }),
        )
        conns.start()
        assertTrue(conns.awaitRegistered(wait))

        hub.inject("a", notice(type = "orders.First"))
        hub.inject("a", notice(type = "orders.Second"))
        eventually { seen.map { it.type } == listOf("orders.First", "orders.Second") }
        val failure = appender.list.single { it.level == Level.WARN && it.loggerName == HubConnections::class.java.name && "failed" in it.formattedMessage }
        assertEquals(java.util.concurrent.CancellationException::class.java.name, failure.throwableProxy?.className, "logged with its stack trace")
        hub.inject("a", notice(type = "orders.Third"))
        eventually { seen.size == 3 }
    }

    @Test fun `after stop a queued notice has completed or never runs`() = runBlocking {
        val started = AtomicInteger()
        val finished = AtomicInteger()
        val conns = client(
            "a",
            listOf(HubNoticeListener { started.incrementAndGet(); Thread.sleep(150); finished.incrementAndGet() }),
        )
        conns.start()
        assertTrue(conns.awaitRegistered(wait))
        repeat(10) { hub.inject("a", notice(type = "orders.N$it")) }
        eventually { (0 until 10).all { conns.noticesReceived("deprecated" to "orders.N$it") == 1.0 } }

        val log = LoggerFactory.getLogger(HubConnections::class.java) as Logger
        val level = log.level
        log.level = Level.DEBUG
        val began = System.nanoTime()
        try { conns.stop() } finally { log.level = level }
        val tookMs = (System.nanoTime() - began) / 1_000_000
        val atReturn = started.get()
        assertTrue(atReturn in 1 until 10, "$atReturn")
        assertTrue(tookMs < 3_000, "stop waits at most about 1 s for the notices: $tookMs ms")
        delay(800)
        assertEquals(atReturn, started.get(), "no listener call starts after stop")
        assertEquals(atReturn, finished.get(), "one already running completes")
        assertTrue(appender.list.any { it.level == Level.DEBUG && "dropped" in it.formattedMessage }, "the dropped notices are logged at debug")
    }

    @Test fun `stop waits for the queued notices within the bound`() = runBlocking {
        val finished = AtomicInteger()
        val conns = client("a", listOf(HubNoticeListener { Thread.sleep(20); finished.incrementAndGet() }))
        conns.start()
        assertTrue(conns.awaitRegistered(wait))
        repeat(5) { hub.inject("a", notice(type = "orders.N$it")) }
        eventually { (0 until 5).all { conns.noticesReceived("deprecated" to "orders.N$it") == 1.0 } }
        conns.stop()
        assertEquals(5, finished.get())
    }

    @Test fun `a notice before the RegisterAck is handled the same way`() = runBlocking {
        val seen = CopyOnWriteArrayList<HubNotice>()
        hub.ackDelay = Duration.ofMillis(500)
        val conns = client("a", listOf(HubNoticeListener { seen += it }))
        conns.start()
        eventually { hub.connectedInstances().contains("a") }
        hub.inject("a", notice()) // registered on the hub, the ack still held back
        eventually { seen.size == 1 }
        assertTrue(conns.awaitRegistered(wait))
        assertEquals(hub.name, seen.single().hubId)
        assertEquals(1, warnings().size)
    }
}
