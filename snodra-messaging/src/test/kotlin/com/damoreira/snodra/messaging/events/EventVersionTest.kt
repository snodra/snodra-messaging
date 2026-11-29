package com.damoreira.snodra.messaging.events

import com.damoreira.snodra.server.v1.ProcessorState
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.outboxEntries
import com.damoreira.snodra.messaging.sagas
import com.damoreira.snodra.messaging.api.Event
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.deadletter.DeadLetterFactory
import com.damoreira.snodra.messaging.eventstore.EventHeaders
import com.damoreira.snodra.messaging.eventstore.OutgoingEvent
import com.damoreira.snodra.messaging.eventstore.SubscriptionSpec
import com.damoreira.snodra.messaging.eventstore.memory.MemoryEventStore
import com.damoreira.snodra.messaging.external.ExternalEventIngress
import com.damoreira.snodra.messaging.handler.EventHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.handler.ProcessingGroup
import com.damoreira.snodra.messaging.metrics.MessagingMetrics
import com.damoreira.snodra.messaging.metrics.RecordingMessagingMetrics
import com.damoreira.snodra.messaging.saga.EndSaga
import com.damoreira.snodra.messaging.saga.Saga
import com.damoreira.snodra.messaging.saga.SagaEventHandler
import com.damoreira.snodra.messaging.saga.SagaModelScanner
import com.damoreira.snodra.messaging.saga.SagaRuntime
import com.damoreira.snodra.messaging.saga.StartSaga
import com.damoreira.snodra.messaging.store.memory.MemoryMessageStore
import com.damoreira.snodra.messaging.tracing.TraceHeaders
import kotlinx.coroutines.runBlocking
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.springframework.transaction.support.TransactionOperations
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@MessageType("ev.Shipped", version = 2)
data class EvShipped(val id: String) : Event

@MessageType("ev.Shipped", version = 3)
data class EvShippedNext(val id: String) : Event

@MessageType("ev.Billed")
data class EvBilled(val id: String) : Event

@MessageType("ev.Packed", version = 3)
data class EvPacked(val id: String) : Event

class EvShippedHandlers {
    val seen = CopyOnWriteArrayList<MessageContext>()
    @EventHandler fun on(event: EvShipped, ctx: MessageContext) { seen += ctx }
    @EventHandler fun on(event: EvBilled, ctx: MessageContext) { seen += ctx }
}

@ProcessingGroup("audit")
class EvAuditHandlers {
    val seen = CopyOnWriteArrayList<String>()
    @EventHandler fun on(event: EvShipped) { seen += event.id }
}

@Saga(name = "ev.Packing")
class EvPackingSaga {
    @StartSaga @EndSaga
    @SagaEventHandler(associationProperty = "id")
    fun on(event: EvPacked) = Unit
}

/** The version rules of an event consumer, over the in-memory stores: no container. */
class EventVersionTest {
    private val codec = JsonCodec()
    private val resolver = MessageTypeResolver("ev")
    private val events = MemoryEventStore()
    private val messages = MemoryMessageStore()
    private val metrics = RecordingMessagingMetrics()
    private val consumers = mutableListOf<EventConsumer>()
    private val source = "snodra.events"

    @AfterEach fun tearDown() = consumers.forEach { it.stop() }

    private val shipped = EvShippedHandlers()
    private val audit = EvAuditHandlers()

    private fun runtime() = SagaRuntime(
        types = SagaModelScanner(resolver, codec).scan(listOf(EvPackingSaga::class)), ports = messages.sagas,
        tx = TransactionOperations.withoutTransaction(), codec = codec, typeResolver = resolver, beans = { error("no beans") },
    )

    private fun dispatcher(vararg beans: Any, sagas: Boolean = false): LocalEventDispatcher {
        val registry = HandlerRegistry(resolver).also { r -> beans.forEach { r.register(it) } }
        return LocalEventDispatcher(registry, HandlerInvoker(registry, codec), messages, if (sagas) runtime() else com.damoreira.snodra.messaging.saga.SagaStage.NONE, metrics)
    }

    private fun consumer(dispatcher: LocalEventDispatcher, processor: String = "default", sink: DeadLetterSink? = null): EventConsumer {
        val letters = sink ?: DeadLetterSink.Collection(messages.deadLetters, DeadLetterFactory(Duration.ofDays(1)))
        return EventConsumer(
            events, SubscriptionSpec("ev.$processor", source), dispatcher, maxAttempts = 1, backOffMs = 20, codec = codec,
            processor = processor, deadLetters = letters, metrics = metrics,
        ).also { consumers += it; it.start() }
    }

    private fun publish(event: Event, version: String?, key: String = "k", id: String = UUID.randomUUID().toString()): String {
        val type = resolver.typeNameOf(event::class)
        val headers = linkedMapOf(
            EventHeaders.TYPE to type, EventHeaders.ID to id, EventHeaders.CORRELATION_ID to id, EventHeaders.SOURCE to "pub", EventHeaders.USER_ID to "",
        )
        if (version != null) headers[EventHeaders.SCHEMA_VERSION] = version
        runBlocking { events.publish(OutgoingEvent(source, id, type, key, headers, codec.encode(event))) }
        return id
    }

    private fun deadLetters() = runBlocking { messages.deadLetters.list(null, Int.MAX_VALUE) }

    private fun awaitCommitted(processor: String, count: Int) {
        await().atMost(Duration.ofSeconds(10)).untilAsserted {
            val outcomes = metrics.consumed.filter { it.processor == processor }
            assertEquals(count, outcomes.size, "outcomes: $outcomes")
        }
    }

    @Test fun `a record of another version is skipped, acknowledged, not handled and not dead-lettered`() {
        val c = consumer(dispatcher(shipped, audit))
        publish(EvShipped("newer"), "3")
        publish(EvShipped("older"), "1")
        publish(EvShipped("same"), "2")
        awaitCommitted("default", 3)

        assertEquals(1, shipped.seen.size, "only the record of the registered version ran")
        assertEquals("2", shipped.seen.single().headers[EventHeaders.SCHEMA_VERSION])
        assertEquals(
            listOf(MessagingMetrics.Consumed.SKIPPED, MessagingMetrics.Consumed.SKIPPED, MessagingMetrics.Consumed.HANDLED),
            metrics.consumed.filter { it.processor == "default" }.map { it.outcome },
            "counted as skipped, under the type",
        )
        assertEquals(setOf("ev.Shipped"), metrics.consumed.map { it.type }.toSet())
        assertEquals(emptyList(), deadLetters(), "never dead-lettered")
        assertEquals(ProcessorState.PROCESSOR_RUNNING, c.status().state, "not failing")
    }

    @Test fun `the position advances past a skipped record, so the record behind it is handled`() {
        consumer(dispatcher(shipped))
        publish(EvShipped("newer"), "9", key = "same-key")
        publish(EvShipped("current"), "2", key = "same-key")
        await().atMost(Duration.ofSeconds(10)).until { shipped.seen.size == 1 }
        assertEquals(emptyList(), deadLetters())
    }

    @Test fun `an absent header reads as version 1`() {
        consumer(dispatcher(shipped))
        publish(EvBilled("b-1"), null) // ev.Billed is version 1
        publish(EvShipped("s-1"), null) // ev.Shipped is version 2: an absent header is version 1, another version
        awaitCommitted("default", 2)
        assertEquals(listOf("ev.Billed"), shipped.seen.map { it.type }, "the version 1 type was handled")
        assertEquals(
            listOf(MessagingMetrics.Consumed.HANDLED, MessagingMetrics.Consumed.SKIPPED),
            metrics.consumed.map { it.outcome },
        )
        assertEquals(emptyList(), deadLetters())
    }

    @Test fun `a malformed header is an invalid record and goes down the invalid-record path`() {
        consumer(dispatcher(shipped))
        val bad = listOf("0", "-1", "01", "1.5", " 2", "2 ", "abc", "", "4294967296", "+2", "2e0")
        bad.forEachIndexed { index, value -> publish(EvShipped("bad-$index"), value) }
        await().atMost(Duration.ofSeconds(10)).untilAsserted { assertEquals(bad.size, deadLetters().size) }
        assertTrue(deadLetters().all { it.reason.name == "INVALID" }, "reasons: ${deadLetters().map { it.reason }}")
        assertEquals(emptyList(), shipped.seen)
    }

    @Test fun `the largest version an unsigned 32-bit integer holds is well formed, and skipped as another version`() {
        consumer(dispatcher(shipped))
        publish(EvShipped("max"), "4294967295")
        awaitCommitted("default", 1)
        assertEquals(MessagingMetrics.Consumed.SKIPPED, metrics.consumed.single().outcome)
        assertEquals(emptyList(), deadLetters())
    }

    @Test fun `a processor group applies the version of its own handlers`() {
        consumer(dispatcher(shipped, audit), processor = "audit")
        publish(EvShipped("a-1"), "5")
        publish(EvShipped("a-2"), "2")
        awaitCommitted("audit", 2)
        assertEquals(listOf("a-2"), audit.seen.toList())
    }

    @Test fun `a record of another version is skipped by the saga stage of default too`() {
        val dispatcher = dispatcher(sagas = true)
        consumer(dispatcher)
        publish(EvPacked("p-newer"), "4")
        publish(EvPacked("p-now"), "3")
        awaitCommitted("default", 2)
        assertEquals(
            listOf(MessagingMetrics.Consumed.SKIPPED, MessagingMetrics.Consumed.HANDLED),
            metrics.consumed.map { it.outcome },
        )
        assertEquals(emptyList(), deadLetters())
        assertEquals(1, messages.sagas().size, "only the record of the registered version started the saga")
    }

    @Test fun `a local dispatch of another version is skipped, and the registered one is handled`() {
        val dispatcher = dispatcher(shipped, audit)
        fun ctx(version: String?, id: String) = MessageContext(
            id, "ev.Shipped", id, null, emptySet(), null,
            mapOf(EventHeaders.ID to id, EventHeaders.TYPE to "ev.Shipped") + (version?.let { mapOf(EventHeaders.SCHEMA_VERSION to it) } ?: emptyMap()),
        )
        val payload = codec.encode(EvShipped("x"))
        assertEquals(LocalEventDispatcher.Outcome.SKIPPED, dispatcher.dispatch("d-1", "ev.Shipped", payload, ctx("3", "d-1")))
        assertEquals(LocalEventDispatcher.Outcome.SKIPPED, dispatcher.dispatch("d-2", "ev.Shipped", payload, ctx(null, "d-2")), "absent reads 1")
        assertEquals(LocalEventDispatcher.Outcome.HANDLED, dispatcher.dispatch("d-3", "ev.Shipped", payload, ctx("2", "d-3")))
        assertEquals(1, shipped.seen.size)
        assertEquals(1, audit.seen.size, "every processor of the version ran")
        assertEquals(LocalEventDispatcher.Outcome.NO_INTEREST, dispatcher.dispatch("d-4", "ev.Nobody", payload, ctx("2", "d-4")))
        org.junit.jupiter.api.assertThrows<com.damoreira.snodra.messaging.InvalidMessageException> {
            dispatcher.dispatch("d-5", "ev.Shipped", payload, ctx("zero", "d-5"))
        }
    }

    @Test fun `a webhook event carries the version of the type it is translated into, so it is handled`() {
        val dispatcher = dispatcher(shipped)
        val ingress = ExternalEventIngress(dispatcher, messages.processedEvents, codec, resolver)
        assertEquals(ExternalEventIngress.Result.ACCEPTED, ingress.accept("partner", "k-1", EvShipped("w-1")))
        assertEquals(1, shipped.seen.size, "the header names the event class's version, the one registered")
        assertEquals("2", shipped.seen.single().headers[EventHeaders.SCHEMA_VERSION])
        assertEquals("ev.Shipped", shipped.seen.single().headers[EventHeaders.TYPE])
    }

    @Test fun `a published event carries snodra-schema-version of its type`() = runBlocking {
        val outbox = messages.outbox
        val bus = OutboxEventBus(outbox, codec, resolver, TraceHeaders(null, null))
        bus.publish(EvShipped("p-1"))
        bus.publish(EvBilled("p-2"))
        bus.publishRaw("ev.Packed", null, codec.encode(EvPacked("p-3")), "corr", null, 3)
        assertEquals(
            setOf("ev.Shipped" to "2", "ev.Billed" to "1", "ev.Packed" to "3"),
            messages.outboxEntries().map { it.type to it.headers[EventHeaders.SCHEMA_VERSION] }.toSet(),
        )
    }
    @Test fun `a dead-letter retry follows the version rule, deleting a letter of another version without running the handlers`() {
        val dispatcher = dispatcher(shipped, audit)
        val admin = com.damoreira.snodra.messaging.deadletter.DeadLetters(
            com.damoreira.snodra.messaging.deadletter.DeadLetterMode.COLLECTION, messages.deadLetters, dispatcher,
        )
        val factory = DeadLetterFactory(Duration.ofDays(1))
        fun park(offset: Long, version: String?, processor: String = "default"): String {
            val id = "l-$offset"
            val headers = linkedMapOf(EventHeaders.TYPE to "ev.Shipped", EventHeaders.ID to id) +
                (version?.let { mapOf(EventHeaders.SCHEMA_VERSION to it) } ?: emptyMap())
            val letter = factory.letter(
                processor, source, com.damoreira.snodra.messaging.eventstore.Delivery("0", offset.toString(), null, headers, codec.encode(EvShipped(id)), 0L),
                com.damoreira.snodra.messaging.deadletter.DeadLetterReason.HANDLER_FAILED,
                com.damoreira.snodra.messaging.deadletter.DeadLetterError("IllegalStateException", "boom"), 3,
            )
            runBlocking { messages.deadLetters.park(letter) }
            return letter.id
        }
        val other = park(1, "1")
        val absent = park(2, null)
        val current = park(3, "2")
        val malformed = park(4, "two")

        assertEquals(com.damoreira.snodra.messaging.deadletter.RetryResult.Skipped(letterVersion = 1, consumedVersion = 2), admin.retry(other))
        assertEquals(emptyList(), shipped.seen, "the handlers did not run")
        assertEquals(null, runBlocking { messages.deadLetters.get(other) }, "the letter is deleted")
        assertEquals(com.damoreira.snodra.messaging.deadletter.RetryResult.NotFound, admin.retry(other), "and gone")
        assertEquals(com.damoreira.snodra.messaging.deadletter.RetryResult.NotRetriable, admin.retry(malformed), "a malformed header cannot be retried")
        assertEquals(com.damoreira.snodra.messaging.deadletter.RetryResult.Retried, admin.retry(current))
        assertEquals(1, shipped.seen.size)

        val result = admin.retryAll("default")
        assertEquals(com.damoreira.snodra.messaging.deadletter.RetryAllResult(retried = 0, failed = 0, blocked = 0, skipped = 2), result, "absent reads 1: skipped, malformed: not retriable")
        assertEquals(null, runBlocking { messages.deadLetters.get(absent) })
        assertEquals(1, shipped.seen.size)
    }
    private fun logsOf(logger: Class<*>): Pair<ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>, () -> Unit> {
        val log = org.slf4j.LoggerFactory.getLogger(logger) as ch.qos.logback.classic.Logger
        val appender = ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>().also { it.start() }
        log.addAppender(appender)
        return appender to { log.detachAppender(appender) }
    }

    @Test fun `the first skip of a version is logged once at info per processor, type and version`() {
        val (appender, detach) = logsOf(EventConsumer::class.java)
        try {
            consumer(dispatcher(shipped))
            publish(EvShipped("n-1"), "3")
            publish(EvShipped("n-2"), "3")
            publish(EvShipped("n-3"), "4")
            publish(EvShipped("ok"), "2")
            awaitCommitted("default", 4)
            val infos = appender.list.filter { it.level == ch.qos.logback.classic.Level.INFO && "skips the records of event type" in it.formattedMessage }
            assertEquals(2, infos.size, "version 3 once, version 4 once: ${infos.map { it.formattedMessage }}")
            assertTrue(infos.any { "version 3" in it.formattedMessage } && infos.any { "version 4" in it.formattedMessage })
            assertTrue(infos.all { "consumes version 2" in it.formattedMessage || "it consumes version 2" in it.formattedMessage })
        } finally {
            detach()
        }
    }

    @Test fun `a webhook of another version is skipped, logged at info once a minute per source, type and version`() {
        val clock = object : java.time.Clock() {
            @Volatile var now: java.time.Instant = java.time.Instant.parse("2026-11-29T10:00:00Z")
            override fun getZone() = java.time.ZoneOffset.UTC
            override fun withZone(zone: java.time.ZoneId?) = this
            override fun instant() = now
        }
        val ingress = ExternalEventIngress(dispatcher(shipped), messages.processedEvents, codec, resolver, clock)
        val (appender, detach) = logsOf(ExternalEventIngress::class.java)
        try {
            fun skippedLogs() = appender.list.filter { "another version of the type" in it.formattedMessage }
            repeat(3) { assertEquals(ExternalEventIngress.Result.ACCEPTED, ingress.accept("partner", "k-$it", EvShippedNext("w-$it"))) }
            assertEquals(emptyList(), shipped.seen, "never handled")
            assertEquals(1, skippedLogs().size, "three skips within the minute, one line")
            assertTrue(skippedLogs().single().level == ch.qos.logback.classic.Level.INFO)
            ingress.accept("other-partner", "k-9", EvShippedNext("w-9"))
            assertEquals(2, skippedLogs().size, "another source logs its own")
            clock.now = clock.now.plusSeconds(61)
            ingress.accept("partner", "k-10", EvShippedNext("w-10"))
            assertEquals(3, skippedLogs().size, "and again after the minute")
        } finally {
            detach()
        }
    }
    @Test fun `the skipped-version log holds at most 1024 keys, says so once, and keeps the held ones working`() {
        val (appender, detach) = logsOf(SkippedVersions::class.java)
        val log = org.slf4j.LoggerFactory.getLogger(SkippedVersions::class.java)
        try {
            val once = SkippedVersions()
            repeat(SkippedVersions.MAX_KEYS + 500) { once.logOnce(log, "p", "ev.Shipped", it.toLong() + 2, "first skip {}", it) }
            val firsts = appender.list.filter { it.formattedMessage.startsWith("first skip") }
            assertEquals(SkippedVersions.MAX_KEYS, firsts.size, "only the first 1024 distinct versions are reported")
            val notices = appender.list.filter { it.formattedMessage == "too many distinct skipped event versions; further first skips are not reported" }
            assertEquals(1, notices.size, "one line, not one per dropped key")
            assertTrue(notices.single().level == ch.qos.logback.classic.Level.INFO)
            assertEquals(false, once.first("p", "ev.Shipped", 2L), "a held key is known, still not reported twice")
            assertEquals(false, once.first("p", "ev.Shipped", 99_999L), "a new key after the cap is not added")

            val clock = object : java.time.Clock() {
                @Volatile var now: java.time.Instant = java.time.Instant.parse("2026-11-29T10:00:00Z")
                override fun getZone() = java.time.ZoneOffset.UTC
                override fun withZone(zone: java.time.ZoneId?) = this
                override fun instant() = now
            }
            val every = SkippedVersions(clock)
            repeat(SkippedVersions.MAX_KEYS + 10) { assertEquals(it < SkippedVersions.MAX_KEYS, every.due("src", "ev.Shipped", it.toLong() + 2)) }
            assertEquals(false, every.due("src", "ev.Shipped", 2L), "a held key is still rate limited")
            clock.now = clock.now.plusSeconds(61)
            assertEquals(true, every.due("src", "ev.Shipped", 2L), "and reports again after the minute")
            assertEquals(false, every.due("src", "ev.Shipped", 5_000L), "a new key stays dropped")
        } finally {
            detach()
        }
    }
}
