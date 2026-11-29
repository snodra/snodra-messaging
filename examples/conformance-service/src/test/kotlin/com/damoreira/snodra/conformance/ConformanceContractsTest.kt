package com.damoreira.snodra.conformance

import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.SchemaGenerator
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** The service's any-JSON message classes declare the any-JSON document, so a catalogue-on hub takes them. */
class ConformanceContractsTest {
    private val resolver = MessageTypeResolver("conformance")
    private val contracts = MessageContracts(resolver, SchemaGenerator(resolver), ConformanceContractsTest::class.java.classLoader)

    @Test
    fun `an any-JSON class generates the any-JSON document and a typed one an object`() {
        val schema = "https://json-schema.org/draft/2020-12/schema"
        for ((klass, title) in listOf(Echo::class to "conformance.Echo", EchoQuery::class to "conformance.EchoQuery", Relay::class to "conformance.Relay")) {
            val document = contracts.payload(klass)
            assertEquals(MessageContracts.canonical("""{"${'$'}schema":"$schema","title":"$title"}"""), document.schema, title)
            assertFalse(document.override, title)
        }
        val strict = contracts.payload(Strict::class).schema
        assertEquals(
            MessageContracts.canonical(
                """{"${'$'}schema":"$schema","title":"conformance.Strict","type":"object","properties":{"count":{"type":"integer"}},"required":["count"]}""",
            ),
            strict,
        )
    }
}
