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
    val seen = java.util.concurrent.CopyOnWriteArrayList<String>()
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val interrupted = AtomicBoolean(false)
    val returned = AtomicBoolean(false)

    @EventHandler fun on(event: Happened) {
        seen += event.id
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
    private val events = MemoryEventStore(com.damoreira.snodra.messaging.eventstore.memory.MemoryEventStoreSettings(segments = 1))
    private val store = MemoryMessageStore()
    private var processors: EventProcessors? = null

    @AfterEach fun tearDown() {
        processors?.let { runCatching { it.stop() } }
    }

    private fun start(
        handler: Any,
        sagas: com.damoreira.snodra.messaging.saga.SagaStage = com.damoreira.snodra.messaging.saga.SagaStage.NONE,
        controlLetters: com.damoreira.snodra.messaging.store.DeadLetterStore = store.deadLetters,
        pollInterval: Duration = ProcessorControl.POLL_INTERVAL,
    ): ProcessorControl {
        val registry = HandlerRegistry(MessageTypeResolver("test")).also { it.register(handler) }
        val dispatcher = LocalEventDispatcher(registry, HandlerInvoker(registry, codec), store, sagas)
        val control = ProcessorControl(
            store.processorControl, registry, DeadLetters(DeadLetterMode.COLLECTION, controlLetters, dispatcher), events, pollInterval = pollInterval,
        )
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

    private fun finish(control: ProcessorControl, op: String): ControlReply {
        val request = ControlRequest.newBuilder().setControlId(UUID.randomUUID().toString()).setProcessor("default")
            .setResetFinish(com.damoreira.snodra.server.v1.ResetFinish.newBuilder().setOperationId(op)).build()
        val answer = CompletableFuture<ControlReply>()
        control.handle(request) { answer.complete(it) }
        return answer.get(20, TimeUnit.SECONDS)
    }

    /** A saga stage whose first run of each event blocks until it is cancelled; later runs return at once. */
    private class BlockingSagas : com.damoreira.snodra.messaging.saga.SagaStage {
        val runs = java.util.concurrent.CopyOnWriteArrayList<String>()
        val entered = CountDownLatch(1)
        override fun interested(type: String) = type == "test.Happened"
        override fun eventTypes() = setOf("test.Happened")
        override fun process(type: String, payload: ByteArray, ctx: com.damoreira.snodra.messaging.MessageContext): Boolean {
            runs += ctx.messageId
            if (runs.count { it == ctx.messageId } == 1) {
                entered.countDown()
                Thread.sleep(60_000) // interrupted by the prepare's cancellation
            }
            return true
        }
    }

    /** Important 1: a saga stage cancelled by a prepare, at max-attempts 1, is neither given up nor acknowledged. */
    @Test
    fun aCancelledSagaStageOfASequencedRecordIsNotAcknowledged() {
        val sagas = BlockingSagas()
        val projection = object { @EventHandler fun on(@Suppress("UNUSED_PARAMETER") event: Happened) = Unit }
        // The key's head letter is parked before the processor starts: e-1 at position 1 is SEQUENCED behind it.
        val head = DeadLetterFactory(Duration.ofDays(1)).letter(
            "default", "snodra.events",
            com.damoreira.snodra.messaging.eventstore.Delivery("0", "0", "k", mapOf(EventHeaders.TYPE to "test.Happened", EventHeaders.ID to "e-0"), "{}".toByteArray(), 0),
            com.damoreira.snodra.messaging.deadletter.DeadLetterReason.HANDLER_FAILED, com.damoreira.snodra.messaging.deadletter.DeadLetterError("Boom", "boom"), 1,
        )
        runBlocking { store.deadLetters.park(head) }
        publish("e-0")
        publish("e-1")
        val control = start(projection, sagas)
        assertTrue(sagas.entered.await(10, TimeUnit.SECONDS), "the saga stage of e-1 runs")

        val (reply, _) = prepare(control, "op-saga")
        assertTrue(reply.hasOk(), "the cancelled stage returned within 8 s: ${reply.refused.message}")
        val sequenced = com.damoreira.snodra.messaging.store.DeadLetterStore.id("default", "snodra.events", "0", "1")
        assertFalse(runBlocking { store.deadLetters.exists(sequenced) }, "not parked: the record stays unacknowledged")

        assertTrue(finish(control, "op-saga").hasOk())
        await().atMost(Duration.ofSeconds(10)).until { sagas.runs.count { it == "e-1" } >= 2 }
        await().atMost(Duration.ofSeconds(10)).until { runBlocking { store.deadLetters.exists(sequenced) } }
    }

    /** A dead-letter store whose list holds the control slot for [delayMs]. */
    private class SlowLetters(private val inner: com.damoreira.snodra.messaging.store.DeadLetterStore, private val delayMs: Long) :
        com.damoreira.snodra.messaging.store.DeadLetterStore by inner {
        override suspend fun list(processor: String?, limit: Int) = inner.list(processor, limit).also { Thread.sleep(delayMs) }
    }

    /** Important 2: the 8 s bound counts from the prepare's arrival, time queued behind another request included. */
    @Test
    fun thePrepareBoundCountsFromItsArrival() {
        val handler = BlockingHandler(ignoresInterrupt = true)
        val control = start(handler, controlLetters = SlowLetters(store.deadLetters, 3_000))
        publish("e-1")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")
        val list = ControlRequest.newBuilder().setControlId(UUID.randomUUID().toString()).setProcessor("default")
            .setDeadLetterList(com.damoreira.snodra.server.v1.DeadLetterList.newBuilder().setLimit(10)).build()
        control.handle(list) {}
        try {
            val (reply, tookMs) = prepare(control, "op-queued")
            assertEquals(ControlRefusal.CONTROL_REFUSAL_FAILED, reply.refused.code, reply.toString())
            assertTrue(tookMs < 8_900, "answered within 8 s of its own arrival, the 3 s queue included: $tookMs ms")
        } finally {
            handler.release.countDown()
        }
    }

    /** Minor 1: a reader that outlived its stop takes no buffered record after the ignored cancellation returns. */
    @Test
    fun aReaderThatOutlivedItsStopTakesNoMoreRecords() {
        val handler = BlockingHandler(ignoresInterrupt = true)
        val control = start(handler)
        publish("e-1")
        publish("e-2")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")
        val (reply, _) = prepare(control, "op-outlived")
        assertEquals(ControlRefusal.CONTROL_REFUSAL_FAILED, reply.refused.code)
        handler.release.countDown()
        await().atMost(Duration.ofSeconds(10)).until { handler.returned.get() }
        Thread.sleep(1_000)
        assertEquals(listOf("e-1"), handler.seen.toList(), "the buffered e-2 is not handled while the lock is held")
    }

    /**
     * B9: another instance's reset makes the poll stop this instance's consumer; a handler ignoring its cancellation must not
     * hold the processor's control requests behind that stop longer than the hub's 10 s.
     */
    @Test
    fun anotherInstancesResetNeverHoldsTheControlBehindAHandlerIgnoringItsCancellation() {
        val handler = BlockingHandler(ignoresInterrupt = true)
        val control = start(handler, pollInterval = Duration.ofSeconds(1))
        publish("e-1")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")

        // Another instance takes the lock: this one's next poll leaves the subscription, waiting on the handler in hand.
        assertEquals(
            com.damoreira.snodra.messaging.store.ProcessorControlStore.Lock.Taken,
            runBlocking { store.processorControl.lock("default", "op-elsewhere", Duration.ofSeconds(60)) },
        )
        await().atMost(Duration.ofSeconds(5)).until { processors!!.processorStatuses().single().state == ProcessorState.PROCESSOR_STOPPED }
        Thread.sleep(500) // the poll is inside the stop now

        val pause = ControlRequest.newBuilder().setControlId(UUID.randomUUID().toString()).setProcessor("default")
            .setPause(com.damoreira.snodra.server.v1.ProcessorPause.getDefaultInstance()).build()
        val answer = CompletableFuture<ControlReply>()
        val asked = System.nanoTime()
        control.handle(pause) { answer.complete(it) }
        val paused = try {
            answer.get(10, TimeUnit.SECONDS)
        } catch (e: java.util.concurrent.TimeoutException) {
            handler.release.countDown()
            throw AssertionError("the pause waited behind the stop of a handler ignoring its cancellation", e)
        }
        assertTrue(paused.hasOk(), paused.toString())
        assertTrue((System.nanoTime() - asked) / 1_000_000 < 10_000, "answered within the hub's 10 s")
        assertTrue(handler.interrupted.get(), "the handler was cancelled")
        assertFalse(handler.returned.get(), "the handler still runs")
        control.resume("default")

        // The handler returns and the other reset ends: a later poll starts the processor again (the reader left behind ended),
        // the record is handled, and the processor consumes what comes next.
        handler.release.countDown()
        assertTrue(runBlocking { store.processorControl.release("default", "op-elsewhere") })
        await().atMost(Duration.ofSeconds(20)).until { processors!!.processorStatuses().single().state != ProcessorState.PROCESSOR_STOPPED }
        await().atMost(Duration.ofSeconds(10)).until { runBlocking { store.processedEvents.exists("processor:default:e-1") } }
        publish("e-2")
        await().atMost(Duration.ofSeconds(10)).until { runBlocking { store.processedEvents.exists("processor:default:e-2") } }
    }

    /** The shutdown still waits (its stop timeout) for a reader a bounded stop left behind, never closing under its handler. */
    @Test
    fun theShutdownWaitsForAReaderABoundedStopLeftBehind() {
        val handler = BlockingHandler(ignoresInterrupt = true)
        val control = start(handler)
        publish("e-1")
        assertTrue(handler.entered.await(10, TimeUnit.SECONDS), "the handler is running")
        assertEquals(ControlRefusal.CONTROL_REFUSAL_FAILED, prepare(control, "op-left").first.refused.code)

        val stopped = CountDownLatch(1)
        Thread { processors!!.stop(); stopped.countDown() }.start()
        try {
            assertFalse(stopped.await(1, TimeUnit.SECONDS), "the shutdown waits for the handler still running")
        } finally {
            handler.release.countDown()
        }
        assertTrue(stopped.await(10, TimeUnit.SECONDS), "the shutdown ends once the handler returned")
        assertTrue(handler.returned.get())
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
