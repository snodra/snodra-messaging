package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.CommandBus
import com.damoreira.snodra.messaging.HubUnavailableException
import com.damoreira.snodra.messaging.QueryBus
import com.damoreira.snodra.messaging.ScatterOptions
import com.damoreira.snodra.messaging.ScatterResult
import com.damoreira.snodra.messaging.SendOptions
import com.damoreira.snodra.messaging.StreamOptions
import com.damoreira.snodra.messaging.SubscriptionOptions
import com.damoreira.snodra.messaging.SubscriptionResult
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.server.v1.RequestKind
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow

/**
 * [CommandBus] and [QueryBus] of a service without a hub (`snodra.messaging.hub.enabled=false`): every command and point query
 * is answered by this service's own handler, in-process, exactly as [HubBus] answers a type it handles itself (the caller the hub
 * path would carry, with [forwardJwt]; the correlation id and trace floor; the guards and the mode answers; the errors the hub path
 * would give). A query of a type declared `shared` is answered here too: there are no other owners to spread it over. A type
 * without a handler here fails with [com.damoreira.snodra.messaging.NoHandlerException]. The routing key, priority, timeout and
 * retry of [SendOptions] do not apply; its headers reach the handler.
 *
 * A scatter-gather, a streaming query and a subscription query need a hub: they fail with [HubUnavailableException] (a flow when
 * it is collected), the handler never runs. The failure is permanent: [HubUnavailableException.withoutHub] is true and
 * [com.damoreira.snodra.messaging.RetryClassification] does not retry it.
 */
class LocalBus(
    invoker: HandlerInvoker,
    codec: JsonCodec,
    private val typeResolver: MessageTypeResolver,
    forwardJwt: Boolean,
) : CommandBus, QueryBus {
    private val inProcess = InProcessRequests(invoker, codec, typeResolver, forwardJwt)

    override suspend fun <R> send(command: Command<R>, routingKey: String?): R = send(command, SendOptions(routingKey = routingKey))

    @Suppress("UNCHECKED_CAST")
    override suspend fun <R> send(command: Command<R>, options: SendOptions): R = inProcess.invoke(command, RequestKind.COMMAND, options) as R

    override suspend fun <R> send(query: Query<R>): R = send(query, SendOptions())

    @Suppress("UNCHECKED_CAST")
    override suspend fun <R> send(query: Query<R>, options: SendOptions): R = inProcess.invoke(query, RequestKind.QUERY, options) as R

    override suspend fun <R> scatterGather(query: Query<R>, options: ScatterOptions): ScatterResult<R> = throw needsHub("A scatter-gather", query)

    override fun <R> stream(query: StreamingQuery<R>, options: StreamOptions): Flow<R> = flow { throw needsHub("A streaming query", query) }

    override suspend fun <I, U> subscribe(query: SubscriptionQuery<I, U>, options: SubscriptionOptions): SubscriptionResult<I, U> =
        throw needsHub("A subscription query", query)

    private fun needsHub(what: String, query: Any) = HubUnavailableException(
        "$what of ${typeResolver.typeNameOf(query::class)} needs a hub, and snodra.messaging.hub.enabled is false",
    ).apply { withoutHub = true }
}
