package com.damoreira.snodra.messaging.control

import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.deadletter.DeadLetterFactory
import com.damoreira.snodra.messaging.deadletter.DeadLetterMode
import com.damoreira.snodra.messaging.deadletter.DeadLetters
import com.damoreira.snodra.messaging.events.DeadLetterSink
import com.damoreira.snodra.messaging.events.EventConsumer
import com.damoreira.snodra.messaging.events.EventProcessors
import com.damoreira.snodra.messaging.events.LocalEventDispatcher
import com.damoreira.snodra.messaging.eventstore.EventHeaders
import com.damoreira.snodra.messaging.eventstore.OutgoingEvent
import com.damoreira.snodra.messaging.eventstore.SubscriptionSpec
import com.damoreira.snodra.messaging.eventstore.memory.MemoryEventStore
import com.damoreira.snodra.messaging.fixtures.Happened
import com.damoreira.snodra.messaging.handler.EventHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.store.memory.MemoryMessageStore
import com.damoreira.snodra.server.v1.ControlRefusal
import com.damoreira.snodra.server.v1.ControlReply
import com.damoreira.snodra.server.v1.ControlRequest
import com.damoreira.snodra.server.v1.ProcessorState
import com.damoreira.snodra.server.v1.ResetPrepare
import kotlinx.coroutines.runBlocking
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** A handler that blocks on [release]; [ignoresInterrupt]: it keeps blocking when its thread is interrupted (cancelled). */
class BlockingHandler(private val ignoresInterrupt: Boolean) {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val interrupted = AtomicBoolean(false)
    val returned = AtomicBoolean(false)

    @EventHandler fun on(@Suppress("UNUSED_PARAMETER") event: Happened) {
        entered.countDown()
        try {
            while (true) {
                try {
                    if (release.await(60, TimeUnit.SECONDS)) break
                } catch (e: InterruptedException) {
                    interrupted.set(true)
                    if (!ignoresInterrupt) throw e
                }
            }
        } finally {
            returned.set(true)
        }
    }
}

/**
 * Review Focus 5: a reset prepare during a slow handler. Within the 8 s bound the prepare answers ok only when nothing is still
 * running (the reader stopped, the record in hand finished, a cancelled handler included once it returned); a handler still
 * running at 8 s gets CONTROL_REFUSAL_FAILED, the lock stays taken, and the reply is never ok.
 */
class ResetPrepareBoundTest {
    private val codec = JsonCodec()
    private val events = MemoryEventStore()
    private val store = MemoryMessageStore()
    private var processors: EventProcessors? = null

    @AfterEach fun tearDown() {
        processors?.let { runCatching { it.stop() } }
    }

    private fun start(handler: Any): ProcessorControl {
        val registry = HandlerRegistry(MessageTypeResolver("test")).also { it.register(handler) }
        val dispatcher = LocalEventDispatcher(registry, HandlerInvoker(registry, codec), store)
        val control = ProcessorControl(store.processorControl, registry, DeadLetters(DeadLetterMode.COLLECTION, store.deadLetters, dispatcher), events)
        processors = EventProcessors(
            dispatcher,
            consumerFor = { processor ->
                EventConsumer(
                    events, SubscriptionSpec("svc.$processor", "snodra.events"), dispatcher, maxAttempts = 1, backOffMs = 20, codec = codec,
                    processor = processor, deadLetters = DeadLetterSink.Collection(store.deadLetters, DeadLetterFactory(Duration.ofDays(1))),
                )
            },
            control = control,
        ).also { it.start() }
        return control
    }

    private fun publish(id: String) = runBlocking {
        val headers = mapOf(EventHeaders.TYPE to "test.Happened", EventHeaders.ID to id)
        events.publish(OutgoingEvent("snodra.events", id, "test.Happened", "k", headers, codec.encode(Happened(id, Instant.EPOCH))))
    }

    private fun prepare(control: ProcessorControl, op: String): Pair<ControlReply, Long> {
        val request = ControlRequest.newBuilder().setControlId(UUID.randomUUID().toString()).setProcessor("default")
            .setResetPrepare(ResetPrepare.newBuilder().setOperationId(op).setLeaseMs(30_000)).build()
        val answer = CompletableFuture<ControlReply>()
        val began = System.nanoTime()
        control.handle(request) { answer.complete(it) }
        val reply = answer.get(20, TimeUnit.SECONDS)
        return reply to (System.nanoTime() - began) / 1_000_000
    }

    @Test
    fun aResetPrepareRefusesWhileTheHandlerRuns() {
        val handler = BlockingHandler(ignoresInterrupt = true)
        val control = start(handler)
        publish("e-1")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")

        val (reply, tookMs) = prepare(control, "op-slow")
        try {
            assertFalse(reply.hasOk(), "never ok while the handler still runs: ${reply.ok.detail}")
            assertEquals(ControlRefusal.CONTROL_REFUSAL_FAILED, reply.refused.code)
            assertTrue(reply.refused.message.startsWith("the subscription did not stop within 8s: "), reply.refused.message)
            assertTrue(tookMs in 7_500..9_900, "answered at the 8 s bound, within the hub's 10 s: $tookMs ms")
            assertEquals("op-slow", runBlocking { store.processorControl.get("default") }?.operation?.id, "the lock is kept")
            assertFalse(handler.returned.get(), "the handler is still running")
            // A second operation is locked out while the lock is kept.
            val (second, _) = prepare(control, "op-other")
            assertEquals(ControlRefusal.CONTROL_REFUSAL_LOCKED, second.refused.code)
        } finally {
            handler.release.countDown()
        }
        // The handler returned; the consumer stays stopped while the lock is held.
        await().atMost(Duration.ofSeconds(10)).until { handler.returned.get() }
        Thread.sleep(500)
        assertEquals(ProcessorState.PROCESSOR_STOPPED, processors!!.processorStatuses().single().state)
    }

    @Test
    fun aCancelledHandlerThatReturnsWithinTheBoundLetsThePrepareAnswerOk() {
        val handler = BlockingHandler(ignoresInterrupt = false)
        val control = start(handler)
        publish("e-1")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")

        val (reply, tookMs) = prepare(control, "op-cancel")
        assertTrue(reply.hasOk(), "the cancelled handler returned within 8 s: ${reply.refused.message}")
        assertTrue(handler.interrupted.get() && handler.returned.get(), "the handler was cancelled and returned")
        assertTrue(tookMs < 8_000, "within the bound: $tookMs ms")
        assertEquals("op-cancel", runBlocking { store.processorControl.get("default") }?.operation?.id)
        assertTrue(runBlocking { store.processedEvents.exists("processor:default:e-1") }.not(), "its transaction rolled back: the record is not acknowledged as handled")
    }
}
