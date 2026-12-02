package com.damoreira.snodra.messaging

/** Root of all exceptions raised by snodra-messaging. */
sealed class MessagingException(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/**
 * The hub has no connected handler for the message type (hub error code NO_HANDLER). [detail] is the hub's own text when it says more than
 * that: with the schema catalogue on, a request for a version nobody serves is answered with the versions that are live
 * (`no handler for orders.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)`), and the message then carries it.
 */
class NoHandlerException @JvmOverloads constructor(val type: String, val detail: String? = null) :
    MessagingException("No handler registered for '$type'" + (detail?.let { ": $it" } ?: ""))

/** The reply did not arrive within the configured timeout (hub error code TIMEOUT). */
class MessageTimeoutException(val type: String) : MessagingException("Timed out waiting for reply to '$type'")

/** The handling instance disconnected mid-flight (hub error code HANDLER_DISCONNECTED). */
class HandlerDisconnectedException(val type: String) : MessagingException("Handler for '$type' disconnected")

/**
 * The remote handler failed; [details] carries the serialized error payload. [code] is the hub's error code name:
 * `HANDLER_ERROR` for a handler exception, another code for a scatter-gather part that failed on the hub's side (for
 * example `HANDLER_DISCONNECTED`), or for a code this library does not map to its own exception.
 */
class RemoteHandlerException(
    val type: String,
    message: String,
    val details: ByteArray,
    val code: String = "HANDLER_ERROR",
) : MessagingException(message)

/** The hub rejected the caller's credentials. */
class UnauthenticatedException(message: String) : MessagingException(message)

/** A message could not be encoded, decoded or validated. */
class InvalidMessageException(message: String, cause: Throwable? = null) : MessagingException(message, cause)

/**
 * A message type's contract cannot be declared: its version is below 1, no JSON Schema can be generated for it, or its
 * schema (generated or checked in) breaks the hub's limits (a JSON object of at most 64 KiB, nested at most 100 levels).
 * Raised before any connection to the hub is made.
 */
class InvalidContractException(message: String) : MessagingException(message)

/** The caller is authenticated but the handler's `@RequiresAuthentication` expression denied it (hub code PERMISSION_DENIED). */
class AccessDeniedException(message: String) : MessagingException(message)

/**
 * The request was never written to a live hub stream: no stream came up in time, or the stream closed before the
 * request could be queued on it. The handler did not run; retrying is safe.
 *
 * In a service without a hub (`snodra.messaging.hub.enabled=false`) a scatter-gather, a streaming query or a subscription
 * query fails with it too, permanently: [withoutHub] is true, no retry can succeed, and [com.damoreira.snodra.messaging.RetryClassification]
 * does not retry it.
 */
class HubUnavailableException(message: String) : MessagingException(message) {
    /** True when the service has no hub at all (`snodra.messaging.hub.enabled=false`): a configuration state, not a transient one. */
    var withoutHub: Boolean = false
        internal set

    /**
     * The request was queued on a hub stream that broke before the request was written: one move to another hub, of the
     * at most [com.damoreira.snodra.messaging.hub.HubConnections.MAX_UNWRITTEN_MOVES] a request makes.
     *
     * Kept as a field on purpose: kotlinx.coroutines' stack-trace recovery (debug mode, `-ea`) copies an exception it rethrows
     * across a suspension only when the class declares no field of its own, so this mark survives `await()`/`receive()`. Do not
     * turn it into a constructor argument without a field.
     */
    internal var lostWhileQueued: Boolean = false
}

/**
 * The request was written to a hub stream (accepted by its outbound queue) and that stream broke before an answer
 * arrived. The outcome is unknown: the handler may or may not have run, as with a `TIMEOUT`.
 */
class HubConnectionLostException(message: String) : MessagingException(message)

/**
 * The handling instance's hub queue or its session buffer is full (hub error code RESOURCE_EXHAUSTED, flow control):
 * the request was rejected before any handler ran. Retrying later is safe. For a subscription query [detail] is the hub's
 * (or the handler instance's) own reason: the subscriber's buffer overflowed, or an instance's subscription limit was
 * reached.
 */
class HandlerBusyException(val type: String, detail: String? = null) :
    MessagingException("Handler for '$type' is busy: ${detail ?: "its hub queue or session buffer is full"}")

/** Two handlers (`Bean.method` strings) claim the same single-handler message type. */
class DuplicateHandlerException(val type: String, val existing: String, val duplicate: String) :
    MessagingException("Duplicate handler for '$type': $existing and $duplicate")

/** The hub refused this instance's handler registration. */
class HubRegistrationRejectedException(message: String) : MessagingException(message)

/**
 * The hub cancelled a streaming query (hub error code CANCELLED): it outlived `SNODRA_SERVER_MAX_STREAM_DURATION`. The
 * parts emitted before stay emitted; never retried.
 */
class StreamCancelledException(message: String) : MessagingException(message)
