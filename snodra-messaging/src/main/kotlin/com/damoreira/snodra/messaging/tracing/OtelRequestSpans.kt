package com.damoreira.snodra.messaging.tracing

import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext
import io.micrometer.tracing.otel.bridge.OtelPropagator
import io.micrometer.tracing.otel.bridge.OtelTracer
import io.opentelemetry.api.OpenTelemetry

/**
 * The library's request spans on OpenTelemetry, under the instrumentation scope `snodra` ([RequestSpans.SCOPE]). The span is
 * made current in OpenTelemetry's context, the one the application's own Micrometer tracer (Boot's OpenTelemetry bridge)
 * reads, so what the handler sends carries it.
 */
object OtelRequestSpans {
    fun of(openTelemetry: OpenTelemetry, version: String?): RequestSpans {
        val otel = openTelemetry.tracerBuilder(RequestSpans.SCOPE).apply { if (!version.isNullOrBlank()) setInstrumentationVersion(version) }.build()
        val tracer = OtelTracer(otel, OtelCurrentTraceContext()) { }
        return MicrometerRequestSpans(tracer, OtelPropagator(openTelemetry.propagators, otel))
    }
}
