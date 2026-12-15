package com.damoreira.snodra.messaging.tracing

import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.fixtures.Ping
import com.damoreira.snodra.messaging.fixtures.Pong
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.hub.InboundRequestDispatcher
import com.damoreira.snodra.messaging.security.ForwardedIdentityResolver
import com.damoreira.snodra.server.v1.Request
import com.damoreira.snodra.server.v1.RequestKind
import com.google.protobuf.ByteString
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext
import io.micrometer.tracing.otel.bridge.OtelPropagator
import io.micrometer.tracing.otel.bridge.OtelTracer
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.export.SpanExporter
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** Keeps every finished span. */
class KeptSpans : SpanExporter {
    val spans = CopyOnWriteArrayList<SpanData>()
    override fun export(spans: Collection<SpanData>): CompletableResultCode = CompletableResultCode.ofSuccess().also { this.spans += spans }
    override fun flush(): CompletableResultCode = CompletableResultCode.ofSuccess()
    override fun shutdown(): CompletableResultCode = CompletableResultCode.ofSuccess()
}

/** Writes the trace headers the application's own tracer would put on a message sent while handling, after a thread switch. */
class TraceRecorder(private val headers: TraceHeaders) {
    val sent = CopyOnWriteArrayList<Map<String, String>>()

    @CommandHandler suspend fun handle(command: Ping): Pong {
        withContext(Dispatchers.IO) { sent += mutableMapOf<String, String>().also { headers.inject(it) } }
        if (command.text == "fail") throw IllegalStateException("refused")
        return Pong(command.text, Instant.EPOCH)
    }
}

/** messages.md, Trace context, Telemetry: instrumentation scope `snodra`, one server span per handled request named after its type. */
class RequestSpanTest {
    private val exporter = KeptSpans()
    private val openTelemetry = OpenTelemetrySdk.builder()
        .setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build())
        .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
        .build()
    private val codec = JsonCodec()

    /** The application's tracer, as Boot's OpenTelemetry bridge builds it (another scope than the library's). */
    private val appTracer = openTelemetry.getTracer("application").let { otel ->
        TraceHeaders(OtelPropagator(openTelemetry.propagators, otel), OtelTracer(otel, OtelCurrentTraceContext()) { })
    }

    private fun dispatcher(recorder: TraceRecorder, spans: RequestSpans): InboundRequestDispatcher {
        val registry = HandlerRegistry(MessageTypeResolver("test")).also { it.register(recorder) }
        return InboundRequestDispatcher(HandlerInvoker(registry, codec), ForwardedIdentityResolver(null), codec, spans)
    }

    private fun request(id: String, text: String, traceparent: String? = null) = Request.newBuilder().setId(id).setKind(RequestKind.COMMAND)
        .setType("test.Ping").setPayload(ByteString.copyFrom(codec.encode(Ping(text))))
        .apply { if (traceparent != null) putHeaders("traceparent", traceparent) }.build()

    @Test fun eachHandledRequestHasOneServerSpan() = runBlocking {
        val recorder = TraceRecorder(appTracer)
        val dispatcher = dispatcher(recorder, OtelRequestSpans.of(openTelemetry, "test"))
        val parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

        dispatcher.dispatch(request("r-1", "x", parent))
        dispatcher.dispatch(request("r-2", "y"))
        dispatcher.dispatch(request("r-3", "z", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"))
        val failed = dispatcher.dispatch(request("r-4", "fail"))

        assertEquals(4, exporter.spans.size, exporter.spans.toString())
        for (span in exporter.spans) {
            assertEquals("test.Ping", span.name)
            assertEquals(SpanKind.SERVER, span.kind)
            assertEquals("snodra", span.instrumentationScopeInfo.name)
        }
        val (child, root, invalid, error) = exporter.spans
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", child.traceId, "a child of the request's traceparent")
        assertEquals("00f067aa0ba902b7", child.parentSpanId)
        assertFalse(root.parentSpanContext.isValid, "a request without traceparent gets a root span")
        assertFalse(invalid.parentSpanContext.isValid, "an invalid traceparent is no parent")
        assertEquals(io.opentelemetry.api.trace.StatusCode.ERROR, error.status.statusCode)
        assertEquals(true, failed.hasError())
        // What the handler sends carries the server span's context.
        assertEquals("00-${child.traceId}-${child.spanId}", recorder.sent[0]["traceparent"]!!.substringBeforeLast('-'))
        assertEquals("00-${root.traceId}-${root.spanId}", recorder.sent[1]["traceparent"]!!.substringBeforeLast('-'))
    }

    @Test fun theAutoConfigurationUsesTheSnodraScopeWithOpenTelemetry() {
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration::class.java))
            .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=test")
            .withBean(io.opentelemetry.api.OpenTelemetry::class.java, { openTelemetry })
            .run { context ->
                val spans = context.getBean(RequestSpans::class.java)
                runBlocking { spans.serve("orders.PlaceOrder", emptyMap(), { _: Unit -> null }) { } }
                assertEquals(listOf("snodra" to "orders.PlaceOrder"), exporter.spans.map { it.instrumentationScopeInfo.name to it.name })
            }
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration::class.java))
            .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=test")
            .run { context -> kotlin.test.assertSame(RequestSpans.NONE, context.getBean(RequestSpans::class.java), "no tracing: no span") }
    }
}
