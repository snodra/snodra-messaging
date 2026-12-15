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
    fun `a URI that disagrees with spring mongodb uri fails without showing either`() {
        val message = assertThrows(IllegalStateException::class.java) {
            applied("SNODRA_STORE_MONGO_URI" to "mongodb://u:one@a/x", properties = mapOf("spring.mongodb.uri" to "mongodb://u:two@b/y"))
        }.message!!
        assertTrue("SNODRA_STORE_MONGO_URI" in message && "spring.mongodb.uri" in message, message)
        assertFalse("one" in message || "two" in message, message)
    }
}
