package com.damoreira.snodra.messaging.security

import com.damoreira.snodra.messaging.DurationText
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.KeySourceException
import com.nimbusds.jose.jwk.JWK
import com.nimbusds.jose.jwk.JWKSelector
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.source.JWKSource
import com.nimbusds.jose.proc.JWSVerificationKeySelector
import com.nimbusds.jose.proc.SecurityContext
import org.slf4j.LoggerFactory
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator
import org.springframework.security.oauth2.core.OAuth2TokenValidator
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * The issuer's keys that verify forwarded tokens, fetched as every official library fetches them (protocol.md, The JWKS that
 * verifies forwarded tokens):
 *
 * - one fetch is bounded at [fetchTimeout] (5 s) and follows no redirect;
 * - the keys are kept once loaded; a token whose `kid` the kept keys do not hold fetches again, at most once per
 *   [refreshInterval] (30 s): a token arriving sooner is checked against the keys there are, and fails;
 * - a first load that fails is tried again on the reconnect backoff ([retryMin] doubling up to [retryMax]: 500 ms to 5 s);
 *   until a load succeeds every token fails verification.
 *
 * Made [discovering] an issuer, it first reads `jwks_uri` from the issuer's metadata (OpenID Connect Discovery, then RFC
 * 8414, at Spring Security's locations), with the same bound, no redirect and the same backoff after a failure (a discovery
 * that failed is a first load that failed); the metadata's `issuer` must be present and the configured one.
 */
class ForwardedJwks private constructor(
    @Volatile private var uri: URI?,
    private val issuer: String?,
    private val fetchTimeout: Duration = Duration.ofSeconds(5),
    private val refreshInterval: Duration = Duration.ofSeconds(30),
    private val retryMin: Duration = Duration.ofMillis(500),
    private val retryMax: Duration = Duration.ofSeconds(5),
    private val nanoTime: () -> Long = System::nanoTime,
) : JWKSource<SecurityContext> {
    constructor(
        uri: URI,
        fetchTimeout: Duration = Duration.ofSeconds(5),
        refreshInterval: Duration = Duration.ofSeconds(30),
        retryMin: Duration = Duration.ofMillis(500),
        retryMax: Duration = Duration.ofSeconds(5),
        nanoTime: () -> Long = System::nanoTime,
    ) : this(uri, null, fetchTimeout, refreshInterval, retryMin, retryMax, nanoTime)

    /** What is fetched, for the logs: the JWKS address, or the issuer whose JWKS is still to be discovered. */
    private val where: String get() = uri?.toString() ?: "the issuer $issuer"

    private val log = LoggerFactory.getLogger(ForwardedJwks::class.java)
    private val client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(fetchTimeout).build()

    private val lock = Any()
    @Volatile private var keys: JWKSet? = null
    private var lastFetch: Long? = null // nanoTime of the last first-load attempt
    private var lastRefresh: Long? = null // nanoTime of the last refresh (a fetch for an unknown kid once keys were loaded)
    private var failures = 0 // first loads failed in a row

    /** How many fetches were started; for tests and diagnostics. */
    @Volatile var fetches = 0
        private set

    override fun get(selector: JWKSelector, context: SecurityContext?): List<JWK> {
        val held = keys
        if (held != null) {
            val found = selector.select(held)
            if (found.isNotEmpty()) return found
        }
        val fresh = synchronized(lock) {
            val current = keys
            if (current !== held && current != null) return@synchronized current // another call loaded meanwhile
            if (!due(current == null)) return current?.let(selector::select) ?: throw KeySourceException("the JWKS of $where is not loaded yet")
            load()
        }
        return selector.select(fresh)
    }

    /** Whether a fetch may start now: a first load waits out the backoff after a failure, a refresh one [refreshInterval]. */
    private fun due(firstLoad: Boolean): Boolean {
        val last = (if (firstLoad) lastFetch else lastRefresh) ?: return true
        val wait = if (firstLoad) backoff() else refreshInterval
        return nanoTime() - last >= wait.toNanos()
    }

    private fun backoff(): Duration {
        var wait = retryMin
        repeat((failures - 1).coerceAtLeast(0)) { wait = minOf(wait.multipliedBy(2), retryMax) }
        return minOf(wait, retryMax)
    }

    /** Fetches the JWKS (under [lock]); keeps the old keys when a refresh fails. */
    private fun load(): JWKSet {
        if (keys == null) lastFetch = nanoTime() else lastRefresh = nanoTime()
        fetches++
        try {
            val target = uri ?: discover().also { uri = it }
            val loaded = JWKSet.parse(fetch(target))
            keys = loaded
            failures = 0
            return loaded
        } catch (e: Exception) {
            val held = keys
            if (held == null) {
                failures++
                log.warn("The JWKS of {} could not be fetched: forwarded tokens are refused, trying again in {} ({})", where, DurationText.of(backoff()), e.toString())
                throw KeySourceException("the JWKS of $where could not be fetched: ${e.message}", e)
            }
            log.warn("The JWKS of {} could not be refreshed: keeping the keys loaded before ({})", where, e.toString())
            return held
        }
    }

    /**
     * The `jwks_uri` of [issuer]'s metadata, tried at the locations Spring Security tries, in its order: OpenID Connect
     * Discovery (`<issuer>/.well-known/openid-configuration`), the same inserted into the issuer's path (RFC 8414 style), then
     * RFC 8414 (`/.well-known/oauth-authorization-server<issuer path>`). Each fetch has the same bound and follows no redirect;
     * a location that answers anything but HTTP 200 passes to the next. The metadata must name the configured issuer.
     */
    private fun discover(): URI {
        val configured = issuer!!
        val failures = mutableListOf<String>()
        for (location in metadataLocations(URI.create(configured))) {
            val text = try {
                fetch(location, "metadata")
            } catch (e: NotFound) {
                failures += "$location: HTTP ${e.status}"
                continue
            }
            val document = com.nimbusds.jose.util.JSONObjectUtils.parse(text)
            val named = document["issuer"] as? String
            check(named == configured) { "the metadata at $location names the issuer '$named', not '$configured'" }
            val jwks = document["jwks_uri"] as? String ?: throw IllegalStateException("the metadata at $location has no jwks_uri")
            return URI.create(jwks)
        }
        throw IllegalStateException("no metadata for the issuer $configured (${failures.joinToString("; ")}; a redirect is not followed)")
    }

    /** The answer was not HTTP 200: try the next metadata location. */
    private class NotFound(val status: Int) : RuntimeException(null, null, false, false)

    private fun metadataLocations(issuer: URI): List<URI> {
        val path = issuer.rawPath.orEmpty().trimEnd('/')
        fun at(newPath: String) = URI(issuer.scheme, issuer.rawAuthority, newPath, null, null)
        return listOf(
            at("$path/.well-known/openid-configuration"),
            at("/.well-known/openid-configuration$path"),
            at("/.well-known/oauth-authorization-server$path"),
        )
    }

    private fun fetch(target: URI, what: String = "JWKS"): String {
        val request = HttpRequest.newBuilder(target).timeout(fetchTimeout).header("Accept", "application/json, application/jwk-set+json").GET().build()
        val response = try {
            client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).get(fetchTimeout.toMillis(), TimeUnit.MILLISECONDS)
        } catch (e: TimeoutException) {
            throw IllegalStateException("no whole answer within ${DurationText.of(fetchTimeout)}", e)
        } catch (e: ExecutionException) {
            throw IllegalStateException(e.cause?.toString() ?: e.toString(), e.cause)
        }
        if (response.statusCode() != 200) {
            if (what == "metadata") throw NotFound(response.statusCode())
            throw IllegalStateException("the $what endpoint answered HTTP ${response.statusCode()} (a redirect is not followed)")
        }
        return response.body()
    }

    companion object {
        /** The keys of [issuer], their address discovered from its OpenID configuration on the first load. */
        fun discovering(
            issuer: String,
            fetchTimeout: Duration = Duration.ofSeconds(5),
            refreshInterval: Duration = Duration.ofSeconds(30),
            retryMin: Duration = Duration.ofMillis(500),
            retryMax: Duration = Duration.ofSeconds(5),
            nanoTime: () -> Long = System::nanoTime,
        ): ForwardedJwks = ForwardedJwks(null, issuer, fetchTimeout, refreshInterval, retryMin, retryMax, nanoTime)

        /**
         * A [JwtDecoder] verifying with the keys of [jwkSetUri] fetched by [ForwardedJwks]: [algorithms] (RS256 by default), the
         * expiry, and the issuer when [issuer] is given.
         */
        fun decoder(jwkSetUri: String, issuer: String? = null, algorithms: Set<String> = setOf("RS256"), audiences: List<String> = emptyList()): JwtDecoder =
            decoder(ForwardedJwks(URI.create(jwkSetUri)), issuer, algorithms, audiences)

        fun decoder(source: ForwardedJwks, issuer: String? = null, algorithms: Set<String> = setOf("RS256"), audiences: List<String> = emptyList()): JwtDecoder {
            val decoder = NimbusJwtDecoder.withJwkSource(source)
                .jwtProcessorCustomizer { processor ->
                    processor.jwsKeySelector = JWSVerificationKeySelector(algorithms.map(JWSAlgorithm::parse).toSet(), source)
                }
                .build()
            val validators = mutableListOf<OAuth2TokenValidator<Jwt>>()
            validators += if (issuer.isNullOrBlank()) JwtValidators.createDefault() else JwtValidators.createDefaultWithIssuer(issuer)
            if (audiences.isNotEmpty()) {
                validators += OAuth2TokenValidator { jwt ->
                    if (jwt.audience.orEmpty().any { it in audiences }) org.springframework.security.oauth2.core.OAuth2TokenValidatorResult.success()
                    else org.springframework.security.oauth2.core.OAuth2TokenValidatorResult.failure(
                        org.springframework.security.oauth2.core.OAuth2Error("invalid_token", "the token's audience is not accepted", null),
                    )
                }
            }
            decoder.setJwtValidator(DelegatingOAuth2TokenValidator(validators))
            return decoder
        }
    }
}
