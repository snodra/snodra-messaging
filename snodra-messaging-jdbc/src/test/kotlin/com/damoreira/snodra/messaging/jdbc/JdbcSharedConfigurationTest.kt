package com.damoreira.snodra.messaging.jdbc

import com.damoreira.snodra.messaging.config.SharedEnvironment
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.SpringApplication
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import java.time.Duration

/** The SQL store's shared variables, `SNODRA_STORE_SQL_*`, read onto `spring.datasource.url` and `snodra.messaging.store.jdbc.*`. */
class JdbcSharedConfigurationTest {
    private fun applied(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()): ConfigurableEnvironment =
        StandardEnvironment().apply {
            propertySources.addFirst(SystemEnvironmentPropertySource("variables", mapOf<String, Any>(*vars)))
            if (properties.isNotEmpty()) propertySources.addFirst(MapPropertySource("application", properties))
            SharedEnvironment().postProcessEnvironment(this, SpringApplication())
        }

    private fun refusal(vararg vars: Pair<String, String>, properties: Map<String, Any> = emptyMap()): String =
        assertThrows(IllegalStateException::class.java) { applied(*vars, properties = properties) }.message!!

    @Test
    fun `every SQL variable sets its property`() {
        val env = applied(
            "SNODRA_STORE_SQL_URL" to "jdbc:postgresql://db:5432/orders",
            "SNODRA_STORE_SQL_DIALECT" to "MySQL",
            "SNODRA_STORE_SQL_NOTIFY" to "off",
            "SNODRA_STORE_SQL_PURGE_INTERVAL" to "5m",
        )
        assertEquals("jdbc:postgresql://db:5432/orders", env.getProperty("spring.datasource.url"))
        val jdbc = Binder.get(env).bind("snodra.messaging.store.jdbc", JdbcStoreProperties::class.java).get()
        assertEquals("mysql", jdbc.dialect)
        assertEquals(false, jdbc.notify)
        assertEquals(Duration.ofMinutes(5), jdbc.purgeInterval)
        assertEquals(Duration.ZERO, Binder.get(applied("SNODRA_STORE_SQL_PURGE_INTERVAL_MS" to "0")).bind("snodra.messaging.store.jdbc", JdbcStoreProperties::class.java).get().purgeInterval)
    }

    @Test
    fun `postgres and the old driver variable are refused, a blank variable is unset`() {
        val postgres = refusal("SNODRA_STORE_SQL_DIALECT" to "postgres")
        assertTrue("SNODRA_STORE_SQL_DIALECT" in postgres && "postgresql" in postgres, postgres)
        val driver = refusal("SNODRA_STORE_SQL_DRIVER" to "postgresql")
        assertTrue("SNODRA_STORE_SQL_DRIVER" in driver && "SNODRA_STORE_SQL_DIALECT" in driver, driver)
        assertNull(applied("SNODRA_STORE_SQL_DIALECT" to " ").getProperty("snodra.messaging.store.jdbc.dialect"))
    }

    @Test
    fun `the connection string never appears when it disagrees with spring datasource url`() {
        val message = refusal("SNODRA_STORE_SQL_URL" to "jdbc:postgresql://a/x?password=one", properties = mapOf("spring.datasource.url" to "jdbc:postgresql://b/y?password=two"))
        assertTrue("SNODRA_STORE_SQL_URL" in message && "spring.datasource.url" in message, message)
        assertFalse("one" in message || "two" in message, message)
    }
}
