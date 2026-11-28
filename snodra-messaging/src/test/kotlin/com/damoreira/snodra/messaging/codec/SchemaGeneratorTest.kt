package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.fasterxml.jackson.annotation.JsonProperty
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import tools.jackson.databind.JsonNode
import java.io.File
import java.net.URLClassLoader
import java.time.Instant
import java.util.UUID
import kotlin.reflect.full.createType
import kotlin.reflect.typeOf
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

data class SchemaAddress(val street: String, val city: String, val zip: String?)

@MessageType("fixtures.PlaceOrder", version = 2)
data class SchemaPlaceOrder(
    val orderId: String,
    val quantity: Int,
    val price: Double,
    val express: Boolean = false,
    val note: String?,
    val tags: List<String>,
    val attributes: Map<String, String>,
    val placedAt: Instant,
    val address: SchemaAddress,
    val extra: JsonNode,
) : Command<SchemaOrderPlaced>

@MessageType("fixtures.OrderPlaced")
data class SchemaOrderPlaced(val orderId: String)

@MessageType("fixtures.Cancel")
data class SchemaCancel(val orderId: String) : Command<Unit>

@MessageType("fixtures.GetSummary")
data class SchemaGetSummary(val orderId: String) : Query<SchemaSummary>

data class SchemaSummary(val total: Int)

@MessageType("fixtures.Orders")
data class SchemaOrders(val customer: String) : Query<List<SchemaOrderPlaced>>

@MessageType("fixtures.Export", version = 3)
data class SchemaExport(val limit: Int) : StreamingQuery<SchemaVersionedRow>

@MessageType("fixtures.Row", version = 4)
data class SchemaVersionedRow(val n: Int)

@MessageType("fixtures.Watch")
data class SchemaWatch(val account: Int) : SubscriptionQuery<SchemaVersionedRow, SchemaChange>

data class SchemaChange(val account: Int, val delta: Int)

@MessageType("fixtures.Node")
data class SchemaNode(val label: String, val next: SchemaNode?) : Command<Unit>

@MessageType("fixtures.Tree")
data class SchemaTree(val children: List<SchemaLeaf>) : Command<Unit>

data class SchemaLeaf(val parent: SchemaTree?)

@MessageType("fixtures.Timed")
data class SchemaTimed(val every: java.time.Duration) : Command<Unit>

enum class SchemaColour { RED, GREEN, BLUE }

@MessageType("fixtures.Paint")
data class SchemaPaint(val colour: SchemaColour, val shades: Set<String>, val seed: UUID, val raw: ByteArray) : Command<Unit>

@MessageType("fixtures.Renamed")
data class SchemaRenamed(@JsonProperty("order_id") val orderId: String, val kept: Int = 1) : Command<Unit>

data class SchemaPage<T>(val items: List<T>, val first: T?)

@MessageType("fixtures.Paged")
data class SchemaPaged(val page: SchemaPage<SchemaOrderPlaced>) : Command<Unit>

@MessageType("fixtures.Anything")
data class SchemaAnything(val value: JsonNode) : Command<Unit>

@MessageType("fixtures.Free")
class SchemaFree : Command<Unit>

@MessageType("fixtures.Zero", version = 0)
data class SchemaZero(val a: Int) : Command<Unit>

@MessageType("fixtures.Negative", version = -3)
data class SchemaNegative(val a: Int) : Command<Unit>

@MessageType("fixtures.Flags")
data class SchemaFlags(
    val isActive: Boolean,
    val url: String,
    @get:com.fasterxml.jackson.annotation.JsonIgnore val secret: String = "s",
    val optionalCount: Int? = null,
) : Command<Unit>

class SchemaGeneratorTest {
    private val resolver = MessageTypeResolver("svc")
    private val generator = SchemaGenerator(resolver)
    private val contracts = MessageContracts(resolver, generator, SchemaGeneratorTest::class.java.classLoader)

    private fun canon(json: String) = MessageContracts.canonical(json)

    private fun contractsWith(dir: File, vararg resources: Pair<String, String>): MessageContracts {
        resources.forEach { (name, text) -> File(dir, name).also { it.parentFile.mkdirs() }.writeText(text) }
        val loader = URLClassLoader(arrayOf(dir.toURI().toURL()), SchemaGeneratorTest::class.java.classLoader)
        return MessageContracts(resolver, generator, loader)
    }

    private val schema = "\"\$schema\":\"https://json-schema.org/draft/2020-12/schema\""

    @Test fun `the golden fixture generates the golden document`() {
        val golden = """
            {"${'$'}schema":"https://json-schema.org/draft/2020-12/schema","title":"fixtures.PlaceOrder","type":"object",
             "properties":{"orderId":{"type":"string"},"quantity":{"type":"integer"},"price":{"type":"number"},
              "express":{"type":"boolean"},"note":{"anyOf":[{"type":"string"},{"type":"null"}]},
              "tags":{"type":"array","items":{"type":"string"}},
              "attributes":{"type":"object","additionalProperties":{"type":"string"}},
              "placedAt":{"type":"string","format":"date-time"},
              "address":{"type":"object","properties":{"street":{"type":"string"},"city":{"type":"string"},
               "zip":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["city","street"]},
              "extra":{}},
             "required":["address","attributes","extra","orderId","placedAt","price","quantity","tags"]}
        """.trimIndent()
        val document = contracts.payload(SchemaPlaceOrder::class)
        assertEquals(2, document.version)
        assertFalse(document.override)
        assertEquals(canon(golden), document.schema)
        assertEquals(canon(golden), generator.schemaOf(typeOf<SchemaPlaceOrder>(), "fixtures.PlaceOrder"))
    }

    @Test fun `the reply document`() {
        val document = contracts.response(SchemaPlaceOrder::class)
        assertEquals(1, document.version)
        assertFalse(document.override)
        assertEquals(
            canon("""{$schema,"title":"fixtures.OrderPlaced","type":"object","properties":{"orderId":{"type":"string"}},"required":["orderId"]}"""),
            document.schema,
        )
    }

    @Test fun `Unit reply is an empty object titled with dot Response`() {
        val document = contracts.response(SchemaCancel::class)
        assertEquals(1, document.version)
        assertEquals(canon("""{$schema,"title":"fixtures.Cancel.Response","type":"object"}"""), document.schema)
    }

    @Test fun `a reply without a message type name takes the request title and version 1`() {
        val document = contracts.response(SchemaGetSummary::class)
        assertEquals(1, document.version)
        assertEquals(
            canon("""{$schema,"title":"fixtures.GetSummary.Response","type":"object","properties":{"total":{"type":"integer"}},"required":["total"]}"""),
            document.schema,
        )
    }

    @Test fun `a list reply keeps its element type`() {
        assertEquals(
            canon(
                """{$schema,"title":"fixtures.Orders.Response","type":"array","items":{"type":"object",""" +
                    """"properties":{"orderId":{"type":"string"}},"required":["orderId"]}}""",
            ),
            contracts.response(SchemaOrders::class).schema,
        )
    }

    @Test fun `a streaming response is the item type with its own name and version`() {
        val document = contracts.response(SchemaExport::class)
        assertEquals(4, document.version)
        assertEquals(
            canon("""{$schema,"title":"fixtures.Row","type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}"""),
            document.schema,
        )
        assertEquals(3, contracts.payload(SchemaExport::class).version)
    }

    @Test fun `a subscription response holds initial and update under defs`() {
        val document = contracts.response(SchemaWatch::class)
        assertEquals(4, document.version)
        assertEquals(
            canon(
                """{$schema,"title":"fixtures.Watch.Response","type":"object","${'$'}defs":{""" +
                    """"initial":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]},""" +
                    """"update":{"type":"object","properties":{"account":{"type":"integer"},"delta":{"type":"integer"}},""" +
                    """"required":["account","delta"]}}}""",
            ),
            document.schema,
        )
    }

    @Test fun `a set adds uniqueItems and an enum lists its constants in declaration order`() {
        val schema = contracts.payload(SchemaPaint::class).schema
        assertContains(schema, """"shades":{"items":{"type":"string"},"type":"array","uniqueItems":true}""")
        assertContains(schema, """"colour":{"enum":["RED","GREEN","BLUE"],"type":"string"}""")
        assertContains(schema, """"seed":{"format":"uuid","type":"string"}""")
        assertContains(schema, """"raw":{"contentEncoding":"base64","type":"string"}""")
    }

    @Test fun `a top level any JSON payload has only the schema and the title`() {
        assertEquals(
            canon("""{$schema,"title":"fixtures.Whatever"}"""),
            generator.schemaOf(typeOf<JsonNode>(), "fixtures.Whatever"),
        )
        assertContains(contracts.payload(SchemaAnything::class).schema, """"value":{}""")
    }

    @Test fun `a message without fields is an object without properties`() {
        assertEquals(canon("""{$schema,"title":"fixtures.Free","type":"object"}"""), contracts.payload(SchemaFree::class).schema)
    }

    @Test fun `property names follow the JsonProperty annotation`() {
        val schema = contracts.payload(SchemaRenamed::class).schema
        assertContains(schema, """"order_id":{"type":"string"}""")
        assertContains(schema, """"required":["order_id"]""")
        assertFalse("orderId" in schema)
    }

    @Test fun `the generated property names are the names the default codec writes`() {
        val written = JsonCodec().decodeTree(JsonCodec().encode(SchemaFlags(isActive = true, url = "u", optionalCount = 1)))
        val schema = JsonCodec().decodeTree(contracts.payload(SchemaFlags::class).schema.toByteArray())
        assertEquals(written.propertyNames().toSet(), schema.get("properties").propertyNames().toSet())
        assertFalse("secret" in schema.get("properties").propertyNames())
        val required: List<String> = schema.get("required").values().map { it.stringValue("") }
        assertEquals(listOf("isActive", "url"), required)
    }

    @Test fun `a generic class binds its type parameters`() {
        val schema = contracts.payload(SchemaPaged::class).schema
        val item = """{"properties":{"orderId":{"type":"string"}},"required":["orderId"],"type":"object"}"""
        assertContains(schema, """"items":{"items":$item,"type":"array"}""")
        assertContains(schema, """"first":{"anyOf":[$item,{"type":"null"}]}""")
        assertContains(schema, """"required":["items"]""")
    }

    @Test fun `a recursive type fails naming the type the field and the override`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaNode::class) }
        assertContains(e.message!!, "fixtures.Node")
        assertContains(e.message!!, "field 'next'")
        assertContains(e.message!!, "recursive")
        assertContains(e.message!!, "snodra/schemas/fixtures.Node.v1.schema.json")
    }

    @Test fun `recursion through a list names the whole field path`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaTree::class) }
        assertContains(e.message!!, "field 'children.parent'")
        assertContains(e.message!!, "snodra/schemas/fixtures.Tree.v1.schema.json")
    }

    @Test fun `an unsupported field type fails naming the field and the override`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaTimed::class) }
        assertContains(e.message!!, "fixtures.Timed")
        assertContains(e.message!!, "field 'every'")
        assertContains(e.message!!, "unsupported type java.time.Duration")
        assertContains(e.message!!, "snodra/schemas/fixtures.Timed.v1.schema.json")
    }

    @Test fun `a map with non string keys is unsupported`() {
        val e = assertThrows<InvalidContractException> {
            generator.schemaOf(Map::class.createType(listOf(
                kotlin.reflect.KTypeProjection.invariant(Int::class.createType()),
                kotlin.reflect.KTypeProjection.invariant(String::class.createType()),
            )), "fixtures.M")
        }
        assertContains(e.message!!, "fixtures.M")
        assertContains(e.message!!, "string keys")
    }

    @Test fun `a classpath override wins is canonicalised and flagged`(@TempDir dir: File) {
        val withOverride = contractsWith(
            dir,
            "snodra/schemas/fixtures.PlaceOrder.v2.schema.json" to """ { "title" : "mine", "type": "object" } """,
            "snodra/schemas/fixtures.OrderPlaced.v1.schema.json" to """{"type":"object","title":"reply"}""",
        )
        val payload = withOverride.payload(SchemaPlaceOrder::class)
        assertEquals(2, payload.version)
        assertTrue(payload.override)
        assertEquals("""{"title":"mine","type":"object"}""", payload.schema)
        val response = withOverride.response(SchemaPlaceOrder::class)
        assertTrue(response.override)
        assertEquals("""{"title":"reply","type":"object"}""", response.schema)
        assertFalse(withOverride.payload(SchemaFree::class).override)
    }

    @Test fun `an override is found for a reply without a name under the request response title`(@TempDir dir: File) {
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.GetSummary.Response.v1.schema.json" to """{"type":"object"}""")
        val response = withOverride.response(SchemaGetSummary::class)
        assertTrue(response.override)
        assertEquals("""{"type":"object"}""", response.schema)
    }

    @Test fun `an override for another version is not used`(@TempDir dir: File) {
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.PlaceOrder.v1.schema.json" to """{"type":"object"}""")
        assertFalse(withOverride.payload(SchemaPlaceOrder::class).override)
    }

    @Test fun `a 65 KiB override fails before connecting naming the type`(@TempDir dir: File) {
        val big = """{"type":"object","description":"${"x".repeat(65 * 1024)}"}"""
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.PlaceOrder.v2.schema.json" to big)
        val e = assertThrows<InvalidContractException> { withOverride.payload(SchemaPlaceOrder::class) }
        assertContains(e.message!!, "fixtures.PlaceOrder")
        assertContains(e.message!!, "65536")
    }

    @Test fun `an override nested too deep or not an object fails`(@TempDir dir: File) {
        val deep = "{\"a\":" + "[".repeat(100) + "]".repeat(100) + "}"
        val ok = contractsWith(dir, "snodra/schemas/fixtures.Free.v1.schema.json" to "{\"a\":" + "[".repeat(99) + "]".repeat(99) + "}")
        ok.payload(SchemaFree::class)
        val tooDeep = contractsWith(File(dir, "deep"), "snodra/schemas/fixtures.Free.v1.schema.json" to deep)
        assertContains(assertThrows<InvalidContractException> { tooDeep.payload(SchemaFree::class) }.message!!, "fixtures.Free")
        val array = contractsWith(File(dir, "array"), "snodra/schemas/fixtures.Free.v1.schema.json" to "[]")
        assertContains(assertThrows<InvalidContractException> { array.payload(SchemaFree::class) }.message!!, "JSON object")
        val broken = contractsWith(File(dir, "broken"), "snodra/schemas/fixtures.Free.v1.schema.json" to "{")
        assertContains(assertThrows<InvalidContractException> { broken.payload(SchemaFree::class) }.message!!, "fixtures.Free")
    }

    @Test fun `checkLimits accepts 64 KiB and depth 100 and rejects a bigger or deeper document`() {
        val padding = "x".repeat(64 * 1024 - """{"d":""}""".length)
        MessageContracts.checkLimits("t", """{"d":"$padding"}""")
        assertThrows<InvalidContractException> { MessageContracts.checkLimits("t", """{"d":"${padding}x"}""") }
        MessageContracts.checkLimits("t", "{\"a\":" + "[".repeat(99) + "]".repeat(99) + "}")
        assertThrows<InvalidContractException> { MessageContracts.checkLimits("t", "{\"a\":" + "[".repeat(100) + "]".repeat(100) + "}") }
        assertThrows<InvalidContractException> { MessageContracts.checkLimits("t", "[1]") }
    }

    @Test fun `brackets inside strings do not count as depth`() {
        MessageContracts.checkLimits("t", "{\"a\":\"" + "[".repeat(500) + "\\\"" + "\"}")
    }

    @Test fun `canonical sorts object keys and drops whitespace`() {
        assertEquals(
            """{"a":{"c":" x ","d":[{"y":2,"z":1}]},"b":1}""",
            canon("""{ "b": 1, "a": { "d": [ {"z":1, "y":2} ], "c": " x " } }"""),
        )
    }

    @Test fun `a message type declares its version and defaults to 1`() {
        assertEquals(2, resolver.versionOf(SchemaPlaceOrder::class))
        assertEquals(1, resolver.versionOf(SchemaOrderPlaced::class))
        assertEquals(1, resolver.versionOf(SchemaLeaf::class))
    }

    @Test fun `version 0 fails naming the type`() {
        val e = assertThrows<InvalidContractException> { resolver.versionOf(SchemaZero::class) }
        assertContains(e.message!!, "fixtures.Zero")
        assertThrows<InvalidContractException> { contracts.payload(SchemaZero::class) }
        assertThrows<InvalidContractException> { resolver.versionOf(SchemaNegative::class) }
    }
}
