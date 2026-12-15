package com.damoreira.snodra.messaging.tracing

import io.micrometer.tracing.Span
import io.micrometer.tracing.Tracer
import io.micrometer.tracing.propagation.Propagator
import kotlinx.coroutines.ThreadContextElement
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.cancellation.CancellationException

/**
 * The telemetry of a handled hub request: one server span named after the message type (`orders.PlaceOrder`), a child of
 * the request's valid `traceparent` (a root span without one), current while the handler runs, so the requests and events
 * it sends carry that span's context as their `traceparent`. Its instrumentation scope is `snodra` where the tracer has one
 * (OpenTelemetry, [snodraTracer]).
 */
interface RequestSpans {
    /** Runs [block] inside the request's span; [failure] names a failed outcome (the span is marked as an error), null for success. */
    suspend fun <T> serve(type: String, headers: Map<String, String>, failure: (T) -> String?, block: suspend () -> T): T

    companion object {
        /** Telemetry off: no span; the trace floor ([TraceHeaders]) still carries the handled message's `traceparent`. */
        val NONE: RequestSpans = object : RequestSpans {
            override suspend fun <T> serve(type: String, headers: Map<String, String>, failure: (T) -> String?, block: suspend () -> T): T = block()
        }

        /** The instrumentation scope of the library's tracer and meter. */
        const val SCOPE = "snodra"
    }
}

/** [RequestSpans] over Micrometer Tracing: [tracer] starts the spans, [propagator] reads the parent from the request's headers. */
class MicrometerRequestSpans(private val tracer: Tracer, private val propagator: Propagator) : RequestSpans {
    override suspend fun <T> serve(type: String, headers: Map<String, String>, failure: (T) -> String?, block: suspend () -> T): T {
        // Only a valid W3C traceparent is a parent; an invalid one is dropped (a root span), never passed on.
        val carrier = headers.filterKeys { it != TRACEPARENT && it != TRACESTATE }.toMutableMap()
        Traceparents.valid(headers[TRACEPARENT])?.let { valid ->
            carrier[TRACEPARENT] = valid
            headers[TRACESTATE]?.let { carrier[TRACESTATE] = it }
        }
        val builder = if (TRACEPARENT in carrier) propagator.extract(carrier) { c, key -> c[key] } else tracer.spanBuilder().setNoParent()
        val span = builder.name(type).kind(Span.Kind.SERVER).start()
        try {
            val result = withContext(SpanElement(tracer, span)) { block() }
            failure(result)?.let { span.error(RequestFailed(it)) }
            return result
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            span.error(e)
            throw e
        } finally {
            span.end()
        }
    }

    /** A failed outcome as the span's error: the `Error.message` the caller gets. */
    private class RequestFailed(message: String) : RuntimeException(message, null, false, false)

    /** Makes [span] current on every thread the handler's coroutine runs on, and restores what was there. */
    private class SpanElement(private val tracer: Tracer, private val span: Span) :
        ThreadContextElement<Tracer.SpanInScope>, AbstractCoroutineContextElement(Key) {
        companion object Key : CoroutineContext.Key<SpanElement>

        override fun updateThreadContext(context: CoroutineContext): Tracer.SpanInScope = tracer.withSpan(span)
        override fun restoreThreadContext(context: CoroutineContext, oldState: Tracer.SpanInScope) = oldState.close()
    }

    private companion object {
        const val TRACEPARENT = "traceparent"
        const val TRACESTATE = "tracestate"
    }
}
