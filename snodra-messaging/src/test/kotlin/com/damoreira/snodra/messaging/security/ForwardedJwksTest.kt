package com.damoreira.snodra.messaging.security

import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.jwt.JwtException
import java.net.InetSocketAddress
import java.security.KeyPairGenerator
import java.security.interfaces.RSAPrivateKey
import java.security.interfaces.RSAPublicKey
import java.time.Duration
import java.util.Date
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** protocol.md, The JWKS that verifies forwarded tokens: 5 s per fetch, no redirect, one refresh per 30 s, a failed first load retried on the backoff. */
class ForwardedJwksTest {
    private class Key(val kid: String) {
        val pair = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
        val jwk: RSAKey = RSAKey.Builder(pair.public as RSAPublicKey).keyID(kid).build()
        fun token(issuer: String? = null): String = SignedJWT(
            JWSHeader.Builder(JWSAlgorithm.RS256).keyID(kid).build(),
            JWTClaimsSet.Builder().subject("u-1").issuer(issuer).issueTime(Date()).expirationTime(Date(System.currentTimeMillis() + 300_000)).build(),
        ).apply { sign(RSASSASigner(pair.private as RSAPrivateKey)) }.serialize()
    }

    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val published = AtomicReference<List<Key>>(emptyList())
    private val status = AtomicInteger(200)
    private val delayMs = AtomicLong(0)
    private val hits = AtomicInteger()
    private val redirectHits = AtomicInteger()
    private val now = AtomicLong(0)
    private val discoveryHits = AtomicInteger()
    private val discoveryStatus = AtomicInteger(200)
    private val discoveryDelayMs = AtomicLong(0)
    private val rfc8414Hits = AtomicInteger()
    private val notFound = java.util.concurrent.CopyOnWriteArrayList<String>()
    private fun issuer() = "http://127.0.0.1:${server.address.port}/realm"

    init {
        server.createContext("/jwks") { exchange ->
            hits.incrementAndGet()
            Thread.sleep(delayMs.get())
            val body = JWKSet(published.get().map { it.jwk }).toString().toByteArray()
            exchange.sendResponseHeaders(status.get(), if (status.get() == 200) body.size.toLong() else -1)
            if (status.get() == 200) exchange.responseBody.use { it.write(body) } else exchange.close()
        }
        server.createContext("/moved") { exchange ->
            exchange.responseHeaders.add("Location", "http://127.0.0.1:${server.address.port}/jwks")
            exchange.sendResponseHeaders(302, -1)
            exchange.close()
        }
        server.createContext("/redirected") { exchange ->
            redirectHits.incrementAndGet()
            exchange.sendResponseHeaders(500, -1)
            exchange.close()
        }
        server.createContext("/realm/.well-known/openid-configuration") { exchange ->
            discoveryHits.incrementAndGet()
            Thread.sleep(discoveryDelayMs.get())
            val body = """{"issuer":"${issuer()}","jwks_uri":"http://127.0.0.1:${server.address.port}/jwks"}""".toByteArray()
            exchange.sendResponseHeaders(discoveryStatus.get(), if (discoveryStatus.get() == 200) body.size.toLong() else -1)
            if (discoveryStatus.get() == 200) exchange.responseBody.use { it.write(body) } else exchange.close()
        }
        // An issuer whose metadata omits `issuer`, and one that publishes RFC 8414 metadata only.
        server.createContext("/anonymous/.well-known/openid-configuration") { exchange ->
            discoveryHits.incrementAndGet()
            val body = """{"jwks_uri":"http://127.0.0.1:${server.address.port}/jwks"}""".toByteArray()
            exchange.sendResponseHeaders(200, body.size.toLong()); exchange.responseBody.use { it.write(body) }
        }
        server.createContext("/.well-known/oauth-authorization-server/as") { exchange ->
            rfc8414Hits.incrementAndGet()
            val body = """{"issuer":"http://127.0.0.1:${server.address.port}/as","jwks_uri":"http://127.0.0.1:${server.address.port}/jwks"}""".toByteArray()
            exchange.sendResponseHeaders(200, body.size.toLong()); exchange.responseBody.use { it.write(body) }
        }
        server.createContext("/") { exchange -> notFound.add(exchange.requestURI.path); exchange.sendResponseHeaders(404, -1); exchange.close() }
        server.createContext("/movedrealm/.well-known/openid-configuration") { exchange ->
            exchange.responseHeaders.add("Location", "${issuer()}/.well-known/openid-configuration")
            exchange.sendResponseHeaders(302, -1)
            exchange.close()
        }
        server.start()
    }

    @AfterEach fun stop() = server.stop(0)

    private fun url(path: String) = java.net.URI.create("http://127.0.0.1:${server.address.port}$path")
    private fun advance(d: Duration) = now.addAndGet(d.toNanos())
    private fun source(path: String = "/jwks", timeout: Duration = Duration.ofSeconds(5)) =
        ForwardedJwks(url(path), fetchTimeout = timeout, nanoTime = { now.get() })

    @Test fun jwksFetchIsBoundedAndThrottled() {
        val k1 = Key("k1")
        val k2 = Key("k2")
        published.set(listOf(k1))
        val jwks = source()
        val decoder = ForwardedJwks.decoder(jwks)

        assertEquals("u-1", decoder.decode(k1.token()).subject)
        assertEquals("u-1", decoder.decode(k1.token()).subject)
        assertEquals(1, hits.get(), "the keys are kept once loaded")

        // An unknown kid fetches again, at most once per 30 s.
        assertFailsWith<JwtException> { decoder.decode(k2.token()) }
        assertEquals(2, hits.get())
        published.set(listOf(k1, k2))
        advance(Duration.ofSeconds(29))
        assertFailsWith<JwtException> { decoder.decode(k2.token()) }
        assertEquals(2, hits.get(), "a token sooner than 30 s is checked against the keys there are")
        advance(Duration.ofSeconds(1))
        assertEquals("u-1", decoder.decode(k2.token()).subject)
        assertEquals(3, hits.get())
    }

    @Test fun aFetchFollowsNoRedirect() {
        val decoder = ForwardedJwks.decoder(source("/moved"))
        assertFailsWith<JwtException> { decoder.decode(Key("k1").token()) }
        assertEquals(0, hits.get(), "the redirect's target is never fetched")
    }

    @Test fun aSlowAnswerIsCutAtTheBound() {
        published.set(listOf(Key("k1")))
        delayMs.set(3_000)
        val decoder = ForwardedJwks.decoder(source(timeout = Duration.ofMillis(500)))
        val started = System.nanoTime()
        assertFailsWith<JwtException> { decoder.decode(published.get().single().token()) }
        assertTrue(System.nanoTime() - started < 2_000_000_000L, "cut at the fetch bound")
    }

    @Test fun aFailedFirstLoadIsRetriedOnTheReconnectBackoff() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        status.set(503)
        val jwks = source()
        val decoder = ForwardedJwks.decoder(jwks)

        assertFailsWith<JwtException> { decoder.decode(k1.token()) }
        assertEquals(1, hits.get())
        advance(Duration.ofMillis(499))
        assertFailsWith<JwtException> { decoder.decode(k1.token()) }
        assertEquals(1, hits.get(), "no new fetch before 500 ms")
        advance(Duration.ofMillis(1))
        assertFailsWith<JwtException> { decoder.decode(k1.token()) }
        assertEquals(2, hits.get())
        advance(Duration.ofMillis(999))
        assertFailsWith<JwtException> { decoder.decode(k1.token()) }
        assertEquals(2, hits.get(), "then 1 s")
        advance(Duration.ofMillis(1))
        assertFailsWith<JwtException> { decoder.decode(k1.token()) }
        assertEquals(3, hits.get())
        repeat(5) { advance(Duration.ofSeconds(5)); assertFailsWith<JwtException> { decoder.decode(k1.token()) } }
        assertEquals(8, hits.get(), "capped at 5 s")
        status.set(200)
        advance(Duration.ofSeconds(5))
        assertEquals("u-1", decoder.decode(k1.token()).subject)
    }

    @Test fun theJwksUrlGivesTheBoundedDecoder() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.ForwardedJwksAutoConfiguration::class.java))
            .withPropertyValues("spring.security.oauth2.resourceserver.jwt.jwk-set-uri=${url("/moved")}")
            .run { context ->
                val decoder = context.getBean(org.springframework.security.oauth2.jwt.JwtDecoder::class.java)
                assertFailsWith<JwtException> { decoder.decode(k1.token()) }
                assertEquals(0, hits.get(), "no redirect followed")
            }
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.ForwardedJwksAutoConfiguration::class.java))
            .withPropertyValues("spring.security.oauth2.resourceserver.jwt.jwk-set-uri=${url("/jwks")}")
            .run { context -> assertEquals("u-1", context.getBean(org.springframework.security.oauth2.jwt.JwtDecoder::class.java).decode(k1.token()).subject) }
    }

    private fun discovering(issuer: String = issuer(), timeout: Duration = Duration.ofSeconds(5)) =
        ForwardedJwks.discovering(issuer, fetchTimeout = timeout, nanoTime = { now.get() })

    @Test fun anIssuerAloneDiscoversTheJwks() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        val decoder = ForwardedJwks.decoder(discovering(), issuer = issuer())
        assertEquals("u-1", decoder.decode(k1.token(issuer())).subject)
        assertEquals("u-1", decoder.decode(k1.token(issuer())).subject)
        assertEquals(1, discoveryHits.get(), "discovered once")
        assertEquals(1, hits.get())
        assertFailsWith<JwtException>("the issuer is still checked") { decoder.decode(k1.token("https://elsewhere.test")) }
    }

    @Test fun aFailedDiscoveryIsRetriedOnTheReconnectBackoff() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        discoveryStatus.set(503)
        val decoder = ForwardedJwks.decoder(discovering(), issuer = issuer())
        assertFailsWith<JwtException> { decoder.decode(k1.token(issuer())) }
        advance(Duration.ofMillis(499))
        assertFailsWith<JwtException> { decoder.decode(k1.token(issuer())) }
        assertEquals(1, discoveryHits.get(), "no new discovery before 500 ms")
        advance(Duration.ofMillis(1))
        assertFailsWith<JwtException> { decoder.decode(k1.token(issuer())) }
        assertEquals(2, discoveryHits.get())
        advance(Duration.ofMillis(999))
        assertFailsWith<JwtException> { decoder.decode(k1.token(issuer())) }
        assertEquals(2, discoveryHits.get(), "then 1 s")
        discoveryStatus.set(200)
        advance(Duration.ofMillis(1))
        assertEquals("u-1", decoder.decode(k1.token(issuer())).subject)
        assertEquals(0, hits.get() - 1, "the keys fetched once discovery worked")
    }

    @Test fun discoveryFollowsNoRedirectAndIsBounded() {
        val moved = "http://127.0.0.1:${server.address.port}/movedrealm"
        assertFailsWith<JwtException> { ForwardedJwks.decoder(discovering(moved)).decode(Key("k1").token(moved)) }
        assertEquals(0, discoveryHits.get(), "the redirect is not followed")
        discoveryDelayMs.set(3_000)
        val started = System.nanoTime()
        assertFailsWith<JwtException> { ForwardedJwks.decoder(discovering(timeout = Duration.ofMillis(500))).decode(Key("k1").token(issuer())) }
        assertTrue(System.nanoTime() - started < 2_000_000_000L, "cut at the bound")
    }

    @Test fun theIssuerAloneGivesTheBoundedDecoder() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.ForwardedJwksAutoConfiguration::class.java))
            .withPropertyValues("spring.security.oauth2.resourceserver.jwt.issuer-uri=${issuer()}")
            .run { context ->
                assertEquals(0, discoveryHits.get(), "nothing is fetched at startup: a JWKS that is down does not stop the service")
                val decoder = context.getBean(org.springframework.security.oauth2.jwt.JwtDecoder::class.java)
                assertEquals("u-1", decoder.decode(k1.token(issuer())).subject)
                assertFailsWith<JwtException> { decoder.decode(k1.token("https://elsewhere.test")) }
                assertEquals(1, discoveryHits.get())
            }
    }

    @Test fun discoveryRefusesMetadataWithoutItsIssuer() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        val anonymous = "http://127.0.0.1:${server.address.port}/anonymous"
        assertFailsWith<JwtException> { ForwardedJwks.decoder(discovering(anonymous), issuer = anonymous).decode(k1.token(anonymous)) }
        assertEquals(1, discoveryHits.get())
        assertEquals(0, hits.get(), "no keys are fetched from metadata that does not name its issuer")
    }

    @Test fun discoveryFallsBackToRfc8414Metadata() {
        val k1 = Key("k1")
        published.set(listOf(k1))
        val issuer = "http://127.0.0.1:${server.address.port}/as"
        val decoder = ForwardedJwks.decoder(discovering(issuer), issuer = issuer)
        assertEquals("u-1", decoder.decode(k1.token(issuer)).subject)
        assertEquals(1, rfc8414Hits.get())
        assertEquals(listOf("/as/.well-known/openid-configuration", "/.well-known/openid-configuration/as"), notFound.toList(), "Spring's order")
    }

    @Test fun aPublicKeyLocationKeepsTheOfflineDecoder() {
        val pem = java.nio.file.Files.createTempFile("issuer", ".pem")
        val key = KeyPairGenerator.getInstance("RSA").apply { initialize(2048) }.generateKeyPair()
        java.nio.file.Files.writeString(pem, "-----BEGIN PUBLIC KEY-----\n" + java.util.Base64.getMimeEncoder(64, "\n".toByteArray()).encodeToString(key.public.encoded) + "\n-----END PUBLIC KEY-----\n")
        org.springframework.boot.test.context.runner.ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(com.damoreira.snodra.messaging.config.ForwardedJwksAutoConfiguration::class.java))
            .withPropertyValues("spring.security.oauth2.resourceserver.jwt.issuer-uri=${issuer()}", "spring.security.oauth2.resourceserver.jwt.public-key-location=file:$pem")
            .run { context ->
                assertTrue(context.getBeansOfType(org.springframework.security.oauth2.jwt.JwtDecoder::class.java).isEmpty(), "the library leaves a local key to Spring Boot")
            }
    }
}
