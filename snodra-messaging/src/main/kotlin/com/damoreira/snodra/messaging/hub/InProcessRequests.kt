package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.InvalidMessageException
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.SendOptions
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.ResponseTypes
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.InvocationResult
import com.damoreira.snodra.messaging.security.CallerContext
import com.damoreira.snodra.messaging.security.ForwardedToken
import com.damoreira.snodra.messaging.security.LocalIdentity
import com.damoreira.snodra.messaging.security.SecurityContextElement
import com.damoreira.snodra.messaging.tracing.CorrelationContext
import com.damoreira.snodra.server.v1.RequestKind
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import org.springframework.security.core.context.SecurityContextHolder
import java.util.UUID
import kotlin.reflect.KClass

/**
 * A command or point query answered by this instance's own handler, without the hub: what [HubBus] does for a type it handles
 * itself and what [LocalBus] does for every request. The handler sees the caller the hub path would carry: the caller's identity
 * and token with [forwardJwt], an anonymous caller without (no identity, no token, an empty security context while it runs).
 * It runs on the caller's thread and coroutine (a thread-bound transaction of the caller is joined) under the caller's correlation
 * id and trace floor; [SendOptions.headers] and the message's schema version headers reach its `MessageContext.headers`. The
 * invoker's answers (`NO_HANDLER` for a type without a handler, the guards, the mode answers) become the exceptions the hub path
 * would throw ([HubErrors]).
 */
internal class InProcessRequests(
    private val invoker: HandlerInvoker,
    private val codec: JsonCodec,
    private val typeResolver: MessageTypeResolver,
    private val forwardJwt: Boolean,
) {
    suspend fun invoke(message: Any, kind: RequestKind, options: SendOptions): Any {
        val type = typeResolver.typeNameOf(message::class)
        val correlationId = CorrelationContext.resolve(currentCoroutineContext())
        val token = if (forwardJwt) CallerContext.currentBearerToken() else null
        val identity = if (forwardJwt) LocalIdentity.current() else null
        val ctx = MessageContext(
            messageId = UUID.randomUUID().toString(),
            type = type,
            correlationId = correlationId,
            userId = identity?.userId,
            roles = identity?.roles ?: emptySet(),
            authorization = token?.let { "Bearer $it" },
            headers = options.headers + typeResolver.requestVersionsOf(message::class).headers() + ("correlationId" to correlationId),
        )
        val payload = codec.encode(message)
        // What the handler sends carries the caller's traceparent, as it would through the hub.
        val trace = CorrelationContext(correlationId, CorrelationContext.currentTraceparent(currentCoroutineContext()))
        val caller = if (forwardJwt) trace else trace + SecurityContextElement(SecurityContextHolder.createEmptyContext()) + ForwardedToken(null)
        val result = withContext(caller) {
            if (kind == RequestKind.COMMAND) invoker.invokeCommand(type, payload, ctx, identity) else invoker.invokeQuery(type, payload, ctx, identity)
        }
        return when (result) {
            is InvocationResult.Success -> decodeReply(codec, type, message::class, result.payload)
            is InvocationResult.Failure -> throw HubErrors.toException(type, result.code, result.message, result.details)
        }
    }
}

/** [payload] decoded as the response type of [messageClass]; [InvalidMessageException] naming [type] when it does not match. */
internal fun decodeReply(codec: JsonCodec, type: String, messageClass: KClass<*>, payload: ByteArray): Any {
    val responseType = ResponseTypes.responseTypeOf(messageClass)
    return try {
        codec.decode(payload, responseType)
    } catch (e: InvalidMessageException) {
        throw InvalidMessageException("Reply to $type did not match ${responseType.qualifiedName}", e)
    }
}
