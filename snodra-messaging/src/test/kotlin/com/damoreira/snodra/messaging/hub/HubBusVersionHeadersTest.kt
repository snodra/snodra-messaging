package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.ScatterOptions
import com.damoreira.snodra.messaging.SendOptions
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.handler.QueryHandler
import com.damoreira.snodra.messaging.saga.LocalRawCommandSender
import com.damoreira.snodra.messaging.saga.RawOutcome
import com.damoreira.snodra.messaging.test.InMemoryBuses
import com.damoreira.snodra.messaging.tracing.TraceHeaders
import com.damoreira.snodra.server.v1.Reply
import com.damoreira.snodra.server.v1.ReplyEnd
import com.damoreira.snodra.server.v1.ReplyPart
import com.damoreira.snodra.server.v1.Request
import com.damoreira.snodra.server.v1.ServerMessage
import com.google.protobuf.ByteString
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@MessageType("vh.Place", version = 3)
data class VhPlace(val id: String) : Command<VhPlaced>

@MessageType("vh.Placed", version = 8)
data class VhPlaced(val id: String)

@MessageType("vh.PlainReply", version = 2)
data class VhPlainReply(val id: String) : Command<VhPlainResult>

data class VhPlainResult(val id: String)

@MessageType("vh.NoReply", version = 5)
data class VhNoReply(val id: String) : Command<Unit>

@MessageType("vh.Lookup", version = 2)
data class VhLookup(val id: String) : Query<VhFound>

@MessageType("vh.Found", version = 7)
data class VhFound(val id: String)

@MessageType("vh.Rows", version = 4)
data class VhRows(val count: Int) : StreamingQuery<VhRow>

@MessageType("vh.Row", version = 9)
data class VhRow(val n: Int)

@MessageType("vh.Watch", version = 6)
data class VhWatch(val topic: String) : SubscriptionQuery<VhInitial, VhUpdate>

@MessageType("vh.Initial", version = 11)
data class VhInitial(val n: Int)

@MessageType("vh.Update", version = 12)
data class VhUpdate(val n: Int)

class VhHandlers {
    val contexts = CopyOnWriteArrayList<MessageContext>()

    @CommandHandler fun place(command: VhPlace, ctx: MessageContext): VhPlaced { contexts += ctx; return VhPlaced(command.id) }
    @CommandHandler fun plain(command: VhPlainReply, ctx: MessageContext): VhPlainResult { contexts += ctx; return VhPlainResult(command.id) }
    @CommandHandler fun none(command: VhNoReply, ctx: MessageContext) { contexts += ctx }
    @QueryHandler fun lookup(query: VhLookup, ctx: MessageContext): VhFound { contexts += ctx; return VhFound(query.id) }
}

/** A transport that records the request of every mode and answers it the way a hub would with one reply. */
private class RecordingTransport : HubTransport {
    val requests = CopyOnWriteArrayList<Request>()
    private val codec = JsonCodec()

    override suspend fun send(request: Request): ServerMessage {
        requests += request
        val payload = when (request.type) {
            "vh.Place" -> codec.encode(VhPlaced("x"))
            "vh.PlainReply" -> codec.encode(VhPlainResult("x"))
            "vh.NoReply" -> "{}".toByteArray()
            else -> codec.encode(VhFound("x"))
        }
        return ServerMessage.newBuilder().setReply(Reply.newBuilder().setRequestId(request.id).setPayload(ByteString.copyFrom(payload))).build()
    }

    override fun hubTimeoutFor(type: String): Duration = Duration.ofSeconds(2)
    override fun hubDeadlineBound(type: String, timeoutMs: Int): Duration = Duration.ofSeconds(2)
    override fun callBound(type: String, timeoutMs: Int): Duration = Duration.ofSeconds(2)

    override suspend fun gather(request: Request, onPart: suspend (ReplyPart) -> Unit): ServerMessage {
        requests += request
        onPart(ReplyPart.newBuilder().setRequestId(request.id).setPayload(ByteString.copyFrom(codec.encode(VhFound("x")))).build())
        return ServerMessage.newBuilder().setEnd(ReplyEnd.newBuilder().setRequestId(request.id).setParts(1)).build()
    }

    override suspend fun stream(request: Request, onPart: suspend (ReplyPart) -> Unit): ServerMessage {
        requests += request
        onPart(ReplyPart.newBuilder().setRequestId(request.id).setPayload(ByteString.copyFrom(codec.encode(VhRow(1)))).setSeq(1).build())
        return ServerMessage.newBuilder().setEnd(ReplyEnd.newBuilder().setRequestId(request.id).setParts(1)).build()
    }

    override suspend fun subscribe(request: Request): SubscribeResult {
        requests += request
        val initial = ReplyPart.newBuilder().setRequestId(request.id).setPayload(ByteString.copyFrom(codec.encode(VhInitial(1)))).setSeq(1).build()
        return SubscribeResult.Open(object : HubSubscription {
            override val initial: ReplyPart = initial
            override suspend fun next(): ServerMessage? = null
            override fun cancel(reason: String) = Unit
        })
    }
}

class HubBusVersionHeadersTest {
    private val codec = JsonCodec()
    private val resolver = MessageTypeResolver("vh")
    private val transport = RecordingTransport()

    private fun bus(registry: HandlerRegistry = HandlerRegistry(resolver), always: Boolean = false) =
        HubBus(transport, registry, HandlerInvoker(registry, codec), codec, resolver, true, TraceHeaders(null, null), Duration.ofSeconds(2), alwaysThroughHub = always)

    private fun versions(request: Request) = request.headersMap["snodra-schema-version"] to request.headersMap["snodra-response-schema-version"]

    @Test fun `a command through the hub sends both headers, its own version and its reply type's`() = runBlocking {
        bus().send(VhPlace("a"))
        assertEquals("3" to "8", versions(transport.requests.single()))
    }

    @Test fun `a reply type without a message type name has version 1, and a Unit reply too`() = runBlocking {
        val bus = bus()
        bus.send(VhPlainReply("a"))
        bus.send(VhNoReply("a"))
        assertEquals(listOf("2" to "1", "5" to "1"), transport.requests.map(::versions), "always explicit, also for 1")
    }

    @Test fun `a unary query sends both headers`() = runBlocking {
        bus().send(VhLookup("a"))
        assertEquals("2" to "7", versions(transport.requests.single()))
    }

    @Test fun `scatter-gather sends both headers`() = runBlocking {
        bus().scatterGather(VhLookup("a"), ScatterOptions())
        assertEquals("2" to "7", versions(transport.requests.single()))
    }

    @Test fun `scatter-gather as a flow sends both headers`() = runBlocking {
        bus().scatterGatherFlow(VhLookup("a"), ScatterOptions()).toList()
        assertEquals("2" to "7", versions(transport.requests.single()))
    }

    @Test fun `a streaming query sends both headers, the response version being its item type's`() = runBlocking {
        bus().stream(VhRows(1)).toList()
        assertEquals("4" to "9", versions(transport.requests.single()))
    }

    @Test fun `a subscription query sends both headers, the response version being its initial type's`() = runBlocking {
        bus().subscribe(VhWatch("t"))
        assertEquals("6" to "11", versions(transport.requests.single()))
    }

    @Test fun `a raw command sent through the hub carries the versions it is given`() = runBlocking {
        val outcome = bus().sendRaw("vh.Place", codec.encode(VhPlace("a")), SendOptions(), com.damoreira.snodra.messaging.codec.RequestVersions(3, 8))
        assertEquals(RawOutcome.Success, outcome)
        assertEquals("3" to "8", versions(transport.requests.single()))
    }

    @Test fun `the local path hands both headers to the handler`() = runBlocking {
        val handlers = VhHandlers()
        val registry = HandlerRegistry(resolver).also { it.register(handlers) }
        val bus = bus(registry)
        bus.send(VhPlace("a"))
        bus.send(VhPlainReply("a"))
        bus.send(VhNoReply("a"))
        bus.send(VhLookup("a"))
        assertEquals(
            listOf("3" to "8", "2" to "1", "5" to "1", "2" to "7"),
            handlers.contexts.map { it.headers["snodra-schema-version"] to it.headers["snodra-response-schema-version"] },
        )
        assertTrue(transport.requests.isEmpty(), "answered in-process")
    }

    @Test fun `the local path of a raw saga command hands the recorded versions to the handler`() = runBlocking {
        val handlers = VhHandlers()
        val registry = HandlerRegistry(resolver).also { it.register(handlers) }
        val outcome = bus(registry).sendRaw("vh.Place", codec.encode(VhPlace("a")), SendOptions(), com.damoreira.snodra.messaging.codec.RequestVersions(3, 8))
        assertEquals(RawOutcome.Success, outcome)
        LocalRawCommandSender(HandlerInvoker(registry, codec)).sendRaw("vh.Place", codec.encode(VhPlace("b")), SendOptions(), com.damoreira.snodra.messaging.codec.RequestVersions(3, 8))
        assertEquals(listOf("3" to "8", "3" to "8"), handlers.contexts.map { it.headers["snodra-schema-version"] to it.headers["snodra-response-schema-version"] })
    }

    @Test fun `the in-memory buses send both headers too`() = runBlocking {
        val handlers = VhHandlers()
        val buses = InMemoryBuses("vh").register(handlers)
        buses.send(VhPlace("a"))
        buses.send(VhLookup("a"))
        assertEquals(
            listOf("3" to "8", "2" to "7"),
            handlers.contexts.map { it.headers["snodra-schema-version"] to it.headers["snodra-response-schema-version"] },
        )
    }

    @Test fun `a user header Snodra-Schema-Version is refused as reserved, in any letter case`() {
        for (name in listOf("snodra-schema-version", "Snodra-Schema-Version", "SNODRA-RESPONSE-SCHEMA-VERSION", "snodra-response-schema-version")) {
            val e = assertFailsWith<IllegalArgumentException>(name) { SendOptions(headers = mapOf(name to "9")) }
            assertTrue(name in e.message!!, e.message)
        }
        SendOptions(headers = mapOf("snodra-other" to "1"))
    }

    @Test fun `a version below one on a message type is refused before anything is sent`() {
        val e = assertFailsWith<InvalidContractException> { runBlocking { bus().send(VhBadVersion("a")) } }
        assertTrue("vh.Bad" in e.message!!, e.message)
        assertTrue(transport.requests.isEmpty())
    }
}

@MessageType("vh.Bad", version = 0)
data class VhBadVersion(val id: String) : Command<Unit>
