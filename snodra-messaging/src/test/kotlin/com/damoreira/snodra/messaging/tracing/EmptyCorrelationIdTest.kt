package com.damoreira.snodra.messaging.tracing

import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.deadletter.DeadLetterFactory
import com.damoreira.snodra.messaging.events.DeadLetterSink
import com.damoreira.snodra.messaging.events.EventConsumer
import com.damoreira.snodra.messaging.events.LocalEventDispatcher
import com.damoreira.snodra.messaging.eventstore.EventHeaders
import com.damoreira.snodra.messaging.eventstore.OutgoingEvent
import com.damoreira.snodra.messaging.eventstore.SubscriptionSpec
import com.damoreira.snodra.messaging.eventstore.memory.MemoryEventStore
import com.damoreira.snodra.messaging.fixtures.Happened
import com.damoreira.snodra.messaging.fixtures.Ping
import com.damoreira.snodra.messaging.fixtures.Pong
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.EventHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.hub.InboundRequestDispatcher
import com.damoreira.snodra.messaging.security.ForwardedIdentityResolver
import com.damoreira.snodra.messaging.store.memory.MemoryMessageStore
import com.damoreira.snodra.server.v1.Request
import com.damoreira.snodra.server.v1.RequestKind
import com.google.protobuf.ByteString
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.runBlocking
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.Test
import org.slf4j.MDC
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class CorrelationRecorder {
    val contexts = CopyOnWriteArrayList<MessageContext>()
    val resolved = CopyOnWriteArrayList<String>()

    @CommandHandler suspend fun handle(command: Ping, ctx: MessageContext): Pong {
        contexts += ctx
        resolved += CorrelationContext.resolve(currentCoroutineContext())
        return Pong(command.text, Instant.EPOCH)
    }

    @EventHandler fun on(event: Happened, ctx: MessageContext) {
        contexts += ctx
    }
}

/** A present but empty `correlationId` is no correlation id (messages.md, Correlation id): never carried on as an empty text. */
class EmptyCorrelationIdTest {
    private val codec = JsonCodec()
    private val resolver = MessageTypeResolver("test")

    @Test fun anEmptyCorrelationIdGetsANewOne() {
        // The library's own correlation context: an empty one is none, so a fresh UUID (or the MDC's) is used.
        val fresh = CorrelationContext.resolve(CorrelationContext(""))
        assertTrue(fresh.isNotEmpty(), "a new id, not the empty one")
        MDC.put(CorrelationContext.MDC_KEY, "from-mdc")
        try {
            assertEquals("from-mdc", CorrelationContext.resolve(CorrelationContext("")))
        } finally {
            MDC.remove(CorrelationContext.MDC_KEY)
        }
    }

    @Test fun aHandledRequestWithAnEmptyCorrelationIdUsesItsOwnId() = runBlocking {
        val recorder = CorrelationRecorder()
        val registry = HandlerRegistry(resolver).also { it.register(recorder) }
        val dispatcher = InboundRequestDispatcher(HandlerInvoker(registry, codec), ForwardedIdentityResolver(null), codec)
        val request = Request.newBuilder().setId("req-7").setKind(RequestKind.COMMAND).setType("test.Ping")
            .setPayload(ByteString.copyFrom(codec.encode(Ping("x")))).putHeaders("correlationId", "").build()

        val reply = dispatcher.dispatch(request)

        assertTrue(reply.hasPayload(), reply.error.message)
        assertEquals("req-7", recorder.contexts.single().correlationId)
        assertEquals("req-7", recorder.resolved.single(), "what the handler sends carries the request's id")
    }

    @Test fun aHandledEventWithAnEmptyCorrelationIdUsesItsOwnId() {
        val recorder = CorrelationRecorder()
        val registry = HandlerRegistry(resolver).also { it.register(recorder) }
        val messages = MemoryMessageStore()
        val events = MemoryEventStore()
        val consumer = EventConsumer(
            events, SubscriptionSpec("svc.default", "snodra.events"), LocalEventDispatcher(registry, HandlerInvoker(registry, codec), messages),
            maxAttempts = 1, backOffMs = 20, codec = codec,
            deadLetters = DeadLetterSink.Collection(messages.deadLetters, DeadLetterFactory(Duration.ofDays(1))),
        )
        consumer.start()
        try {
            val headers = mapOf(
                EventHeaders.TYPE to "test.Happened", EventHeaders.ID to "ev-9", EventHeaders.CORRELATION_ID to "",
                EventHeaders.SOURCE to "pub", EventHeaders.USER_ID to "",
            )
            runBlocking { events.publish(OutgoingEvent("snodra.events", "ev-9", "test.Happened", "k", headers, codec.encode(Happened("ev-9", Instant.EPOCH)))) }
            await().atMost(Duration.ofSeconds(10)).until { recorder.contexts.isNotEmpty() }
            val correlation = recorder.contexts.single().correlationId
            assertNotEquals("", correlation)
            assertEquals("ev-9", correlation)
        } finally {
            consumer.stop()
        }
    }
}
