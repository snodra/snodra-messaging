package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.security.ForwardedJwks
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Condition
import org.springframework.context.annotation.ConditionContext
import org.springframework.context.annotation.Conditional
import org.springframework.core.type.AnnotatedTypeMetadata
import org.springframework.core.env.Environment
import org.springframework.security.oauth2.jwt.JwtDecoder

/**
 * The `JwtDecoder` that verifies forwarded tokens when `spring.security.oauth2.resourceserver.jwt.jwk-set-uri`
 * (`SNODRA_JWKS_URL`) or only `issuer-uri` (`SNODRA_ISSUER`, whose OpenID configuration names the JWKS) is set and the
 * application declares none: its keys are fetched as every official library fetches
 * them ([ForwardedJwks]: 5 s per fetch, no redirect, one refresh per 30 s, a failed first load retried on the reconnect
 * backoff). It runs before Spring Boot's resource-server auto-configuration, so the application's REST endpoints verify
 * with the same decoder. `jws-algorithms` (RS256 by default), `issuer-uri` and `audiences` apply as in Spring Boot.
 */
@AutoConfiguration(
    beforeName = [
        "org.springframework.boot.security.oauth2.server.resource.autoconfigure.OAuth2ResourceServerAutoConfiguration",
        "org.springframework.boot.security.oauth2.server.resource.autoconfigure.web.OAuth2ResourceServerWebSecurityAutoConfiguration",
    ],
)
@Conditional(ForwardedJwksAutoConfiguration.JwksOrIssuer::class)
class ForwardedJwksAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean(JwtDecoder::class)
    fun jwtDecoder(environment: Environment): JwtDecoder {
        val binder = Binder.get(environment)
        fun list(name: String): List<String> = binder.bind("$PREFIX.$name", Array<String>::class.java).map { it.toList() }.orElse(emptyList())!!
        val uri = environment.getProperty("$PREFIX.jwk-set-uri")?.takeIf { it.isNotBlank() }
        val issuer = environment.getProperty("$PREFIX.issuer-uri")?.takeIf { it.isNotBlank() }
        val algorithms = list("jws-algorithms").ifEmpty { listOf("RS256") }.toSet()
        // Only the issuer: its JWKS address is discovered on the first load, never at startup.
        val source = if (uri != null) ForwardedJwks(java.net.URI.create(uri)) else ForwardedJwks.discovering(issuer!!)
        return ForwardedJwks.decoder(source, issuer, algorithms, list("audiences"))
    }

    /**
     * `jwk-set-uri` is set, or `issuer-uri` without `public-key-location` (a local key verifies offline: Spring Boot's
     * decoder, nothing fetched).
     */
    class JwksOrIssuer : Condition {
        override fun matches(context: ConditionContext, metadata: AnnotatedTypeMetadata): Boolean {
            fun set(name: String) = !context.environment.getProperty("$PREFIX.$name").isNullOrBlank()
            return set("jwk-set-uri") || (set("issuer-uri") && !set("public-key-location"))
        }
    }

    companion object {
        const val PREFIX = "spring.security.oauth2.resourceserver.jwt"
    }
}
