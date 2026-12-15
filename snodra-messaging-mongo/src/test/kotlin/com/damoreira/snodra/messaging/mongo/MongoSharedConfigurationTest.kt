package com.damoreira.snodra.messaging.mongo

import com.damoreira.snodra.messaging.config.SharedEnvironment
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.SpringApplication
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource

/** The MongoDB store's shared variables, read onto Spring Boot 4's `spring.mongodb.uri` and `spring.mongodb.database`. */
class MongoSharedConfigurationTest {
    private fun applied(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()): ConfigurableEnvironment =
        StandardEnvironment().apply {
            propertySources.addFirst(SystemEnvironmentPropertySource("variables", mapOf<String, Any>(*vars)))
            if (properties.isNotEmpty()) propertySources.addFirst(MapPropertySource("application", properties))
            SharedEnvironment().postProcessEnvironment(this, SpringApplication())
        }

    @Test
    fun `the URI and the database set Boot's MongoDB properties`() {
        val env = applied("SNODRA_STORE_MONGO_URI" to "mongodb://mongo:27017/orders", "SNODRA_STORE_MONGO_DATABASE" to "orders-v2")
        assertEquals("mongodb://mongo:27017/orders", env.getProperty("spring.mongodb.uri"))
        assertEquals("orders-v2", env.getProperty("spring.mongodb.database"))
        assertNull(applied("SNODRA_STORE_MONGO_DATABASE" to "").getProperty("spring.mongodb.database"))
    }

    @Test
    fun aRetentionAboveTheTtlBoundNamesTheVariable() {
        val env = StandardEnvironment().apply {
            propertySources.replace(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, mapOf<String, Any>("SNODRA_OUTBOX_RETENTION" to "24856d")),
            )
        }
        val failure = runCatching {
            org.springframework.boot.builder.SpringApplicationBuilder(Probe::class.java).environment(env).web(org.springframework.boot.WebApplicationType.NONE)
                .properties("spring.main.banner-mode=off", "snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=test", "snodra.messaging.hub.enabled=false")
                .run().close()
        }.exceptionOrNull()
        val messages = generateSequence(failure) { it.cause }.joinToString(" | ") { it.message.orEmpty() }
        assertTrue("snodra.messaging.outbox.retention (environment variable SNODRA_OUTBOX_RETENTION) must be at most 2147483647s" in messages, messages)
    }

    @org.springframework.context.annotation.Configuration(proxyBeanMethods = false)
    @org.springframework.boot.autoconfigure.ImportAutoConfiguration(
        com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration::class, MongoMessageStoreAutoConfiguration::class,
    )
    class Probe {
        @org.springframework.context.annotation.Bean
        fun mongoTemplate(): org.springframework.data.mongodb.core.MongoTemplate = io.mockk.mockk(relaxed = true)

        @org.springframework.context.annotation.Bean
        fun mongoDatabaseFactory(): org.springframework.data.mongodb.MongoDatabaseFactory = io.mockk.mockk(relaxed = true)
    }

    @Test
    fun `a URI that disagrees with spring mongodb uri fails without showing either`() {
        val message = assertThrows(IllegalStateException::class.java) {
            applied("SNODRA_STORE_MONGO_URI" to "mongodb://u:one@a/x", properties = mapOf("spring.mongodb.uri" to "mongodb://u:two@b/y"))
        }.message!!
        assertTrue("SNODRA_STORE_MONGO_URI" in message && "spring.mongodb.uri" in message, message)
        assertFalse("one" in message || "two" in message, message)
    }
}
