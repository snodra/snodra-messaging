package com.damoreira.snodra.conformance

import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.SchemaGenerator
import org.junit.jupiter.api.Test
import java.io.File
import kotlin.reflect.KClass
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Every contract the service declares is an override and equals, byte for byte, a shared schema file of snodra-conformance
 * (`contract/overrides/`, copied under `src/main/resources/snodra/schemas/`). With `SNODRA_CONFORMANCE_DIR` naming a
 * snodra-conformance checkout, the copies are also compared with its files, so a drift fails here.
 */
class ConformanceContractsTest {
    private val resolver = MessageTypeResolver("conformance")
    private val loader = ConformanceContractsTest::class.java.classLoader
    private val contracts = MessageContracts(resolver, SchemaGenerator(resolver), loader)

    private val served: List<KClass<*>> = listOf(
        Echo::class, EchoQuery::class, Done::class, Versioned::class, Sleep::class, SleepQuery::class, Fail::class, Strict::class,
        Guarded::class, Relay::class, SharedQuery::class, Stream::class, Watch::class, Emit::class, Send::class, Outcome::class, View::class,
    )

    private fun resource(name: String): ByteArray =
        loader.getResourceAsStream("snodra/schemas/$name")?.use { it.readBytes() } ?: error("no resource snodra/schemas/$name")

    @Test
    fun `every contract is a shared schema override, as written`() {
        val used = mutableSetOf<String>()
        for (klass in served) {
            val type = resolver.typeNameOf(klass)
            val payload = contracts.payload(klass)
            val payloadFile = "$type.v${payload.version}.schema.json"
            assertTrue(payload.override, "the payload of $type is an override")
            assertEquals(String(resource(payloadFile)), payload.schema, payloadFile)
            used += payloadFile

            val response = contracts.response(klass)
            val responseType = if (klass == Versioned::class) "conformance.VersionedAnswer" else "$type.Response"
            val responseFile = "$responseType.v${response.version}.schema.json"
            assertTrue(response.override, "the response of $type is an override")
            assertEquals(String(resource(responseFile)), response.schema, responseFile)
            used += responseFile
        }
        assertEquals(2, contracts.payload(Versioned::class).version)
        assertEquals(3, contracts.response(Versioned::class).version)
        val shipped = File(loader.getResource("snodra/schemas")!!.toURI()).list()!!.toSet()
        assertEquals(shipped, used, "every shared schema file the service ships is a contract it declares, and the other way round")
    }

    @Test
    fun `the copies equal the files of a snodra-conformance checkout`() {
        val dir = System.getenv("SNODRA_CONFORMANCE_DIR")?.let { File(it, "contract/overrides") } ?: return
        val mine = File(loader.getResource("snodra/schemas")!!.toURI()).list()!!
        for (name in mine) {
            assertTrue(resource(name).contentEquals(File(dir, name).readBytes()), "$name differs from $dir")
        }
    }
}
