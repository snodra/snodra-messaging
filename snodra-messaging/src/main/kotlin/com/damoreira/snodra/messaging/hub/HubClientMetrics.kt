package com.damoreira.snodra.messaging.hub

import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.MeterBinder

/**
 * The meters of the hub connections, bound to a Micrometer registry when there is one (Boot binds every [MeterBinder] bean).
 * As Prometheus shows them:
 *
 * - `snodra_hub_client_connected_hubs`: the live hubs (acknowledged stream, not rolling over);
 * - `snodra_hub_client_handlers_in_flight`: incoming hub requests being handled or waiting for a handler permit, over all hubs;
 * - the credential counters: `snodra_hub_client_token_fetches_total{result}` (`ok`, `http_error`, `oauth_error`,
 *   `io_error`, `bad_response`; only with `hub.oauth2`), `snodra_hub_client_certificate_rotations_total` (only with a client
 *   certificate) and `snodra_hub_client_credentials_refreshes_sent_total`;
 * - `snodra_hub_client_notices_total{kind,type}`: the hub notices received (`kind`: `deprecated`, `incompatible`, `unknown`; `type`: the
 *   contract's message type), one series per pair from its first notice on.
 *
 * Every value is read from memory when observed. Labels are fixed strings, but for the notices' `type`: the contracts this instance uses.
 */
class HubClientMetrics(private val connections: HubConnections) : MeterBinder {
    override fun bindTo(registry: MeterRegistry) {
        Gauge.builder("snodra.hub.client.connected.hubs", connections) { it.liveHubIds().size.toDouble() }
            .description("Hubs with an acknowledged stream")
            .register(registry)
        Gauge.builder("snodra.hub.client.handlers.in.flight", connections) { it.inFlightHandlers.value.toDouble() }
            .description("Incoming hub requests being handled or waiting for a handler permit")
            .register(registry)
        if (connections.authStatus().kind == HubAuthKind.JWT) {
            for (result in TokenFetchResult.entries) {
                FunctionCounter.builder("snodra.hub.client.token.fetches", connections) { it.authStatus().tokenFetches[result.label]?.toDouble() ?: 0.0 }
                    .tag("result", result.label)
                    .description("Access token fetches by result")
                    .register(registry)
            }
        }
        if (connections.authStatus().kind == HubAuthKind.CERTIFICATE) {
            FunctionCounter.builder("snodra.hub.client.certificate.rotations", connections) { it.authStatus().certificateRotations.toDouble() }
                .description("Client certificate pairs adopted from the files")
                .register(registry)
        }
        FunctionCounter.builder("snodra.hub.client.credentials.refreshes.sent", connections) { it.credentialsRefreshesSent() }
            .description("ClientMessage.credentials written to the hubs")
            .register(registry)
        // The hook first: a pair counted while the existing ones are registered is registered twice, which Micrometer ignores.
        val notices = { key: Pair<String, String> ->
            FunctionCounter.builder("snodra.hub.client.notices", connections) { it.noticesReceived(key) }
                .tag("kind", key.first)
                .tag("type", key.second)
                .description("Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, unknown) and type")
                .register(registry)
            Unit
        }
        // One hook per bindTo, kept for the registry's lifetime (the client never removes it): a pair first seen later still gets its counter.
        connections.onNewNoticeKey += notices
        connections.noticeKeys().forEach(notices)
    }
}
