package com.damoreira.snodra.conformance

import com.damoreira.snodra.messaging.CommandBus
import com.damoreira.snodra.messaging.QueryBus
import com.damoreira.snodra.messaging.QueryUpdateEmitter
import com.damoreira.snodra.messaging.ScatterOptions
import com.damoreira.snodra.messaging.ScatterResult
import com.damoreira.snodra.messaging.StreamOptions
import com.damoreira.snodra.messaging.SubscriptionOptions
import com.damoreira.snodra.messaging.SubscriptionResult
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.messaging.hub.HubNotice
import com.damoreira.snodra.messaging.hub.HubNoticeKind
import com.damoreira.snodra.messaging.hub.HubSettings
import com.damoreira.snodra.messaging.hub.HubTargets
import com.damoreira.snodra.messaging.hub.SubscriptionRegistry
import com.damoreira.snodra.server.v1.Reply
import io.grpc.inprocess.InProcessChannelBuilder
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant
import kotlin.reflect.KClass
import kotlin.test.assertEquals

/** `conformance.View` lists the hub notices received: oldest first, at most 16, `kind` in lower case. */
class ConformanceViewTest {
    private val commands = object : CommandBus {
        override suspend fun <R> send(command: Command<R>, routingKey: String?): R = error("not used")
    }
    private val queries = object : QueryBus {
        override suspend fun <R> send(query: Query<R>): R = error("not used")
        override suspend fun <R> scatterGather(query: Query<R>, options: ScatterOptions): ScatterResult<R> = error("not used")
        override fun <R> stream(query: StreamingQuery<R>, options: StreamOptions): Flow<R> = error("not used")
        override suspend fun <I, U> subscribe(query: SubscriptionQuery<I, U>, options: SubscriptionOptions): SubscriptionResult<I, U> = error("not used")
    }
    private val emitter = object : QueryUpdateEmitter {
        override fun <Q : SubscriptionQuery<*, U>, U : Any> emit(queryType: KClass<Q>, filter: (Q) -> Boolean, update: U) = Unit
        override fun <Q : SubscriptionQuery<*, *>> complete(queryType: KClass<Q>, filter: (Q) -> Boolean) = Unit
        override fun <Q : SubscriptionQuery<*, *>> completeExceptionally(queryType: KClass<Q>, filter: (Q) -> Boolean, cause: Throwable) = Unit
    }
    private val env = ConformanceEnv.read(
        mapOf("CONFORMANCE_SERVICE_NAME" to "conformance-kotlin", "CONFORMANCE_INSTANCE_ID" to "i-1", "CONFORMANCE_HUBS" to "127.0.0.1:7000"),
    )
    private val connections = HubConnections(
        targets = HubTargets.Static(listOf("127.0.0.1:7000")),
        channelFactory = { InProcessChannelBuilder.forName(it).build() },
        serviceName = env.service,
        instanceId = env.instance,
        settings = HubSettings(Duration.ofSeconds(1), Duration.ofMillis(10), Duration.ofMillis(100)),
        inbound = { Reply.getDefaultInstance() },
        scope = CoroutineScope(Dispatchers.Default),
    )

    private fun notice(n: Int, kind: HubNoticeKind = HubNoticeKind.DEPRECATED) = HubNotice(
        kind = kind, type = "conformance.T$n", payloadVersion = n, responseVersion = if (n % 2 == 0) 0 else 1, event = n % 2 == 0,
        message = "notice $n", retireAt = Instant.EPOCH.plusSeconds(n.toLong()), hubId = "hub-1",
    )

    @Test
    fun view_lists_notices() {
        val notices = Notices()
        val handlers = Handlers(env, commands, emitter, Sender(commands, queries), connections, SubscriptionRegistry(), notices)
        assertEquals(0, handlers.handle(View(json.objectNode())).path("notices").size())

        notices.onNotice(notice(1))
        notices.onNotice(notice(2, HubNoticeKind.INCOMPATIBLE))
        notices.onNotice(notice(3, HubNoticeKind.UNKNOWN))
        val three = handlers.handle(View(json.objectNode())).path("notices")
        assertEquals(
            mapper.readTree(
                """[
                  {"kind":"deprecated","type":"conformance.T1","payloadVersion":1,"responseVersion":1,"event":false,"message":"notice 1"},
                  {"kind":"incompatible","type":"conformance.T2","payloadVersion":2,"responseVersion":0,"event":true,"message":"notice 2"},
                  {"kind":"unknown","type":"conformance.T3","payloadVersion":3,"responseVersion":1,"event":false,"message":"notice 3"}
                ]""",
            ),
            three,
        )

        for (n in 4..20) notices.onNotice(notice(n))
        val kept = handlers.handle(View(json.objectNode())).path("notices")
        assertEquals((5..20).map { "conformance.T$it" }, (0 until kept.size()).map { kept[it].path("type").asString() }, "the newest 16, oldest first")
    }
}
