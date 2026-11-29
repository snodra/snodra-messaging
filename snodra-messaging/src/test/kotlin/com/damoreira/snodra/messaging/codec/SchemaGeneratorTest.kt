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
import kotlin.test.assertContentEquals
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

abstract class SchemaAnyJson(@get:com.fasterxml.jackson.annotation.JsonValue val json: JsonNode)

@MessageType("fixtures.AnyDocument")
class SchemaAnyDocument @com.fasterxml.jackson.annotation.JsonCreator(mode = com.fasterxml.jackson.annotation.JsonCreator.Mode.DELEGATING) constructor(json: JsonNode) :
    SchemaAnyJson(json), Command<JsonNode>

@MessageType("fixtures.NotAValue")
data class SchemaNotAValue(@get:com.fasterxml.jackson.annotation.JsonValue(false) val a: String, val b: Int) : Command<Unit>

@MessageType("fixtures.SelfValue")
class SchemaSelfValue(@get:com.fasterxml.jackson.annotation.JsonValue val inner: SchemaSelfValue?) : Command<Unit>

@MessageType("fixtures.TextDocument")
class SchemaTextDocument @com.fasterxml.jackson.annotation.JsonCreator(mode = com.fasterxml.jackson.annotation.JsonCreator.Mode.DELEGATING) constructor(
    @get:com.fasterxml.jackson.annotation.JsonValue val text: String,
) : Command<Unit>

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

@JvmInline value class SchemaOrderId(val value: String)

@JvmInline value class SchemaQty(val n: Int)

@MessageType("fixtures.Wrapped")
data class SchemaWrapped(val id: SchemaOrderId, val qty: SchemaQty, val maybe: SchemaOrderId?) : Command<Unit>

@MessageType("fixtures.Numbers")
data class SchemaNumbers(val any: Number, val big: java.math.BigInteger, val u: UInt, val dec: java.math.BigDecimal, val letter: Char, val letters: CharArray) :
    Command<Unit>

sealed interface SchemaShape

data class SchemaCircle(val r: Int) : SchemaShape

abstract class SchemaAbstractBase(val a: Int)

@MessageType("fixtures.Sealed")
data class SchemaHoldsSealed(val shape: SchemaShape) : Command<Unit>

@MessageType("fixtures.Abstract")
data class SchemaHoldsAbstract(val base: SchemaAbstractBase) : Command<Unit>

@MessageType("fixtures.Interface")
data class SchemaHoldsInterface(val comparable: Comparable<String>) : Command<Unit>

@MessageType("fixtures.JavaClass")
data class SchemaHoldsJava(val at: java.util.Date) : Command<Unit>

@MessageType("fixtures.JavaOptional")
data class SchemaHoldsOptional(val maybe: java.util.Optional<String>) : Command<Unit>

@MessageType("fixtures.Local")
data class SchemaHoldsLocal(val day: java.time.LocalDate) : Command<Unit>

@MessageType("fixtures.KotlinDuration")
data class SchemaHoldsKotlinDuration(val wait: kotlin.time.Duration) : Command<Unit>

@MessageType("fixtures.IntKeys")
data class SchemaIntKeys(val byId: Map<Int, String>) : Command<Unit>

@MessageType("fixtures.EnumKeys")
data class SchemaEnumKeys(val byColour: Map<SchemaColour, String>) : Command<Unit>

@MessageType("fixtures.Singleton")
object SchemaSingleton : Command<Unit>

enum class SchemaIndexed { FIRST, SECOND }

enum class SchemaNamed(@get:com.fasterxml.jackson.annotation.JsonValue val wire: String) { A("alpha"), B("beta") }

enum class SchemaNumberValued(@get:com.fasterxml.jackson.annotation.JsonValue val wire: Int) { ONE(1), TWO(2) }

@MessageType("fixtures.Enums")
data class SchemaEnums(val named: SchemaNamed) : Command<Unit>

@MessageType("fixtures.NumberEnum")
data class SchemaNumberEnum(val numbered: SchemaNumberValued) : Command<Unit>

@MessageType("fixtures.Inclusion")
data class SchemaInclusion(
    val always: String,
    @param:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY) val nonEmpty: List<String>,
    @param:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT) val nonDefault: Int,
    @param:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_ABSENT) val nonAbsent: String,
    @param:com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL) val nonNull: String,
) : Command<Unit>

@com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
@MessageType("fixtures.ClassInclusion")
data class SchemaClassInclusion(val a: String, val b: List<String>) : Command<Unit>

@MessageType("fixtures.Computed")
data class SchemaComputed(val width: Int, val height: Int) : Command<Unit> {
    val area: Int get() = width * height
}

data class SchemaExpand<T>(val value: T, val next: SchemaExpand<List<T>>?)

@MessageType("fixtures.Expand")
data class SchemaHoldsExpand(val e: SchemaExpand<String>) : Command<Unit>

data class SchemaD0(val a: String)
data class SchemaD1(val a: SchemaD0, val b: SchemaD0, val c: SchemaD0, val d: SchemaD0)
data class SchemaD2(val a: SchemaD1, val b: SchemaD1, val c: SchemaD1, val d: SchemaD1)
data class SchemaD3(val a: SchemaD2, val b: SchemaD2, val c: SchemaD2, val d: SchemaD2)
data class SchemaD4(val a: SchemaD3, val b: SchemaD3, val c: SchemaD3, val d: SchemaD3)
data class SchemaD5(val a: SchemaD4, val b: SchemaD4, val c: SchemaD4, val d: SchemaD4)
data class SchemaD6(val a: SchemaD5, val b: SchemaD5, val c: SchemaD5, val d: SchemaD5)

@MessageType("fixtures.Huge")
data class SchemaHuge(val tree: SchemaD6) : Command<Unit>

data class SchemaC0(val a: String)
data class SchemaC1(val next: List<SchemaC0>)
data class SchemaC2(val next: List<SchemaC1>)
data class SchemaC3(val next: List<SchemaC2>)
data class SchemaC4(val next: List<SchemaC3>)
data class SchemaC5(val next: List<SchemaC4>)
data class SchemaC6(val next: List<SchemaC5>)
data class SchemaC7(val next: List<SchemaC6>)
data class SchemaC8(val next: List<SchemaC7>)
data class SchemaC9(val next: List<SchemaC8>)
data class SchemaC10(val next: List<SchemaC9>)
data class SchemaC11(val next: List<SchemaC10>)
data class SchemaC12(val next: List<SchemaC11>)
data class SchemaC13(val next: List<SchemaC12>)
data class SchemaC14(val next: List<SchemaC13>)
data class SchemaC15(val next: List<SchemaC14>)
data class SchemaC16(val next: List<SchemaC15>)
data class SchemaC17(val next: List<SchemaC16>)
data class SchemaC18(val next: List<SchemaC17>)
data class SchemaC19(val next: List<SchemaC18>)
data class SchemaC20(val next: List<SchemaC19>)
data class SchemaC21(val next: List<SchemaC20>)
data class SchemaC22(val next: List<SchemaC21>)
data class SchemaC23(val next: List<SchemaC22>)
data class SchemaC24(val next: List<SchemaC23>)
data class SchemaC25(val next: List<SchemaC24>)
data class SchemaC26(val next: List<SchemaC25>)
data class SchemaC27(val next: List<SchemaC26>)
data class SchemaC28(val next: List<SchemaC27>)
data class SchemaC29(val next: List<SchemaC28>)
data class SchemaC30(val next: List<SchemaC29>)
data class SchemaC31(val next: List<SchemaC30>)
data class SchemaC32(val next: List<SchemaC31>)
data class SchemaC33(val next: List<SchemaC32>)
data class SchemaC34(val next: List<SchemaC33>)
data class SchemaC35(val next: List<SchemaC34>)
data class SchemaC36(val next: List<SchemaC35>)
data class SchemaC37(val next: List<SchemaC36>)
data class SchemaC38(val next: List<SchemaC37>)
data class SchemaC39(val next: List<SchemaC38>)
data class SchemaC40(val next: List<SchemaC39>)

@MessageType("fixtures.Deep")
data class SchemaDeep(val chain: SchemaC40) : Command<Unit>

@MessageType("fixtures.Shallow")
data class SchemaShallow(val chain: SchemaC20) : Command<Unit>

@MessageType("fixtures.Weekdays")
data class SchemaWeekdays(val day: java.time.DayOfWeek) : Command<Unit>

@MessageType("fixtures.Months")
data class SchemaMonths(val month: java.time.Month) : Command<Unit>

@MessageType("fixtures.KotlinInstant")
data class SchemaHoldsKotlinInstant(val at: kotlin.time.Instant) : Command<Unit>

@MessageType("fixtures.Zoned")
data class SchemaZoned(val a: java.time.OffsetDateTime, val b: java.time.ZonedDateTime, val c: Instant) : Command<Unit>

@MessageType("fixtures.Offset")
data class SchemaHoldsZoneId(val zone: java.time.ZoneId) : Command<Unit>

@MessageType("fixtures.HoldsResult")
data class SchemaHoldsResult(val outcome: Result<String>) : Command<Unit>

@MessageType("fixtures.NullableWatch")
data class SchemaNullableWatch(val account: Int) : SubscriptionQuery<SchemaVersionedRow?, SchemaChange?>

data class SchemaW0(val a: String)
data class SchemaW1(val f0: SchemaW0, val f1: SchemaW0, val f2: SchemaW0, val f3: SchemaW0, val f4: SchemaW0, val f5: SchemaW0, val f6: SchemaW0, val f7: SchemaW0, val f8: SchemaW0, val f9: SchemaW0)
data class SchemaW2(val f0: SchemaW1, val f1: SchemaW1, val f2: SchemaW1, val f3: SchemaW1, val f4: SchemaW1, val f5: SchemaW1, val f6: SchemaW1, val f7: SchemaW1, val f8: SchemaW1, val f9: SchemaW1)
data class SchemaW3(val f0: SchemaW2, val f1: SchemaW2, val f2: SchemaW2, val f3: SchemaW2, val f4: SchemaW2, val f5: SchemaW2, val f6: SchemaW2, val f7: SchemaW2, val f8: SchemaW2, val f9: SchemaW2)
data class SchemaW4(val f0: SchemaW3, val f1: SchemaW3, val f2: SchemaW3, val f3: SchemaW3, val f4: SchemaW3, val f5: SchemaW3, val f6: SchemaW3, val f7: SchemaW3, val f8: SchemaW3, val f9: SchemaW3)
data class SchemaW5(val f0: SchemaW4, val f1: SchemaW4, val f2: SchemaW4, val f3: SchemaW4, val f4: SchemaW4, val f5: SchemaW4, val f6: SchemaW4, val f7: SchemaW4, val f8: SchemaW4, val f9: SchemaW4)
data class SchemaW6(val f0: SchemaW5, val f1: SchemaW5, val f2: SchemaW5, val f3: SchemaW5, val f4: SchemaW5, val f5: SchemaW5, val f6: SchemaW5, val f7: SchemaW5, val f8: SchemaW5, val f9: SchemaW5)
data class SchemaW7(val f0: SchemaW6, val f1: SchemaW6, val f2: SchemaW6, val f3: SchemaW6, val f4: SchemaW6, val f5: SchemaW6, val f6: SchemaW6, val f7: SchemaW6, val f8: SchemaW6, val f9: SchemaW6)
data class SchemaW8(val f0: SchemaW7, val f1: SchemaW7, val f2: SchemaW7, val f3: SchemaW7, val f4: SchemaW7, val f5: SchemaW7, val f6: SchemaW7, val f7: SchemaW7, val f8: SchemaW7, val f9: SchemaW7)

@MessageType("fixtures.Wide")
data class SchemaWide(val tree: SchemaW8) : Command<Unit>

enum class SchemaTwice(@get:com.fasterxml.jackson.annotation.JsonValue val wire: String) { FIRST("same"), SECOND("same") }

@MessageType("fixtures.Twice")
data class SchemaHoldsTwice(val twice: SchemaTwice) : Command<Unit>

@MessageType("fixtures.Quote")
data class SchemaQuote(val sku: String) : Command<SchemaQuoted>

@MessageType("fixtures.Quoted", version = 2)
data class SchemaQuoted(val price: Int)

@MessageType("fixtures.Holder")
data class SchemaHolder(val quoted: SchemaQuoted, val rows: List<SchemaVersionedRow>) : Command<Unit>

@MessageType("fixtures.ParityNamed", version = 7)
data class ParityNamed(val a: String)

data class ParityPlain(val a: String)

@MessageType("fixtures.ParityNamedReply") data class ParityNamedRequest(val a: String) : Command<ParityNamed>
@MessageType("fixtures.ParityPlainReply") data class ParityPlainRequest(val a: String) : Command<ParityPlain>
@MessageType("fixtures.ParityUnitReply") data class ParityUnitRequest(val a: String) : Command<Unit>
@MessageType("fixtures.ParityListReply") data class ParityListRequest(val a: String) : Query<List<ParityNamed>>
@MessageType("fixtures.ParityNullableReply") data class ParityNullableRequest(val a: String) : Query<ParityNamed?>
@MessageType("fixtures.ParityStream", version = 2) data class ParityStreamRequest(val a: String) : StreamingQuery<ParityNamed>
@MessageType("fixtures.ParityWatch", version = 3) data class ParityWatchRequest(val a: String) : SubscriptionQuery<ParityNamed, ParityPlain>
@MessageType("fixtures.ParityWatchPlain") data class ParityWatchPlainRequest(val a: String) : SubscriptionQuery<ParityPlain, ParityNamed>
@MessageType("fixtures.ParityBoundGeneric") data class ParityBoundGenericRequest(val a: String) : ParityGenericBase<ParityNamed>()
@MessageType("fixtures.ParityAnyReply") data class ParityAnyRequest(val a: String) : Query<JsonNode>

abstract class ParityGenericBase<T> : Query<T>

class SchemaGeneratorTest {
    @Test fun `the version a request sends as its response version is the version of its response document`() {
        val classes = listOf(
            ParityNamedRequest::class to 7, ParityPlainRequest::class to 1, ParityUnitRequest::class to 1, ParityListRequest::class to 1,
            ParityNullableRequest::class to 7, ParityStreamRequest::class to 7, ParityWatchRequest::class to 7, ParityWatchPlainRequest::class to 1,
            ParityBoundGenericRequest::class to 7, ParityAnyRequest::class to 1,
        )
        for ((klass, expected) in classes) {
            assertEquals(expected, resolver.requestVersionsOf(klass).response, "response header of ${klass.simpleName}")
            assertEquals(contracts.response(klass).version, resolver.requestVersionsOf(klass).response, "parity for ${klass.simpleName}")
        }
        assertEquals(1, resolver.requestVersionsOf(ParityGenericBase::class).response, "an unbound type parameter is a plain type: version 1")
    }

    private val resolver = MessageTypeResolver("svc")
    private val generator = SchemaGenerator(resolver)
    private val contracts = MessageContracts(resolver, generator, SchemaGeneratorTest::class.java.classLoader)

    private fun canon(json: String) = MessageContracts.canonical(json)

    private fun contractsWith(dir: File, vararg resources: Pair<String, String>): MessageContracts =
        contractsBytes(dir, *resources.map { (name, text) -> name to text.toByteArray(Charsets.UTF_8) }.toTypedArray())

    private fun contractsBytes(dir: File, vararg resources: Pair<String, ByteArray>): MessageContracts {
        resources.forEach { (name, bytes) -> File(dir, name).also { it.parentFile.mkdirs() }.writeBytes(bytes) }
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

    @Test fun `a class written as any JSON document is the any JSON document, not an object`() {
        val document = contracts.payload(SchemaAnyDocument::class)
        assertEquals(canon("""{$schema,"title":"fixtures.AnyDocument"}"""), document.schema)
        assertFalse(document.override)
        assertEquals(canon("""{$schema,"title":"fixtures.AnyDocument.Response"}"""), contracts.response(SchemaAnyDocument::class).schema)
    }

    @Test fun `JsonValue false marks nothing, the class is an object`() {
        val schema = contracts.payload(SchemaNotAValue::class).schema
        assertContains(schema, """"type":"object"""")
        assertContains(schema, """"properties":{"a":{"type":"string"},"b":{"type":"integer"}}""")
    }

    @Test fun `a JsonValue member that leads back to its own type is refused naming the type`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaSelfValue::class) }
        assertContains(e.message!!, "fixtures.SelfValue")
        assertContains(e.message!!, "SchemaSelfValue")
    }

    @Test fun `a class written as a string is a string document`() {
        assertEquals(canon("""{$schema,"title":"fixtures.TextDocument","type":"string"}"""), contracts.payload(SchemaTextDocument::class).schema)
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
        assertContains(e.message!!, "time type java.time.Duration")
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

    @Test fun `a classpath override wins is sent as written and flagged`(@TempDir dir: File) {
        val written = """ { "title" : "mine", "type": "object" } """
        val withOverride = contractsWith(
            dir,
            "snodra/schemas/fixtures.PlaceOrder.v2.schema.json" to written,
            "snodra/schemas/fixtures.OrderPlaced.v1.schema.json" to """{"type":"object","title":"reply"}""",
        )
        val payload = withOverride.payload(SchemaPlaceOrder::class)
        assertEquals(2, payload.version)
        assertTrue(payload.override)
        assertEquals(written, payload.schema)
        val response = withOverride.response(SchemaPlaceOrder::class)
        assertTrue(response.override)
        assertEquals("""{"type":"object","title":"reply"}""", response.schema)
        assertFalse(withOverride.payload(SchemaFree::class).override)
    }

    @Test fun `an override is sent byte for byte with its numbers and key order untouched`(@TempDir dir: File) {
        val bytes = "{\"z\":1e2,\"n\":-0.0,\"p\":1.50,\"title\":\"caf\u00e9 \u20ac\",\n  \"a\":[1E+2, 0.10]}\n".toByteArray(Charsets.UTF_8)
        val withOverride = contractsBytes(dir, "snodra/schemas/fixtures.PlaceOrder.v2.schema.json" to bytes)
        val document = withOverride.payload(SchemaPlaceOrder::class)
        assertTrue(document.override)
        assertContentEquals(bytes, document.schema.toByteArray(Charsets.UTF_8))
    }

    @Test fun `an override starting with a byte order mark is refused`(@TempDir dir: File) {
        val bytes = byteArrayOf(0xEF.toByte(), 0xBB.toByte(), 0xBF.toByte()) + "{}".toByteArray()
        val e = assertThrows<InvalidContractException> {
            contractsBytes(dir, "snodra/schemas/fixtures.Free.v1.schema.json" to bytes).payload(SchemaFree::class)
        }
        assertContains(e.message!!, "fixtures.Free")
        assertContains(e.message!!, "starts with a byte order mark")
    }

    @Test fun `an override that is not valid UTF-8 is refused`(@TempDir dir: File) {
        val bytes = "{\"a\":\"".toByteArray() + byteArrayOf(0xC3.toByte(), 0x28) + "\"}".toByteArray()
        val e = assertThrows<InvalidContractException> {
            contractsBytes(dir, "snodra/schemas/fixtures.Free.v1.schema.json" to bytes).payload(SchemaFree::class)
        }
        assertContains(e.message!!, "fixtures.Free")
        assertContains(e.message!!, "UTF-8")
    }

    @Test fun `an override with duplicate keys or trailing content is refused`(@TempDir dir: File) {
        val duplicate = contractsBytes(File(dir, "dup"), "snodra/schemas/fixtures.Free.v1.schema.json" to """{"a":1,"a":2}""".toByteArray())
        assertContains(assertThrows<InvalidContractException> { duplicate.payload(SchemaFree::class) }.message!!, "fixtures.Free")
        val trailing = contractsBytes(File(dir, "trail"), "snodra/schemas/fixtures.Free.v1.schema.json" to """{"a":1} {"b":2}""".toByteArray())
        assertContains(assertThrows<InvalidContractException> { trailing.payload(SchemaFree::class) }.message!!, "fixtures.Free")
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

    @Test fun `canonical keeps number text as written`() {
        assertEquals("""{"a":[1e2,-0.0,1.50,1E+2],"b":0.10}""", canon("""{ "b": 0.10, "a": [1e2, -0.0, 1.50, 1E+2] }"""))
    }

    @Test fun `canonical rejects content that is not one JSON value`() {
        assertThrows<IllegalArgumentException> { canon("""{"a":1} {"b":2}""") }
        assertThrows<IllegalArgumentException> { canon("{") }
        assertThrows<IllegalArgumentException> { canon("""{"a":1,"a":2}""") }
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

    @Test fun `Number is a number and every numeric width is accepted`() {
        val schema = contracts.payload(SchemaNumbers::class).schema
        assertContains(schema, """"any":{"type":"number"}""")
        assertContains(schema, """"big":{"type":"integer"}""")
        assertContains(schema, """"u":{"type":"integer"}""")
        assertContains(schema, """"dec":{"type":"number"}""")
        assertContains(schema, """"letter":{"type":"string"}""")
        assertContains(schema, """"letters":{"type":"string"}""")
    }

    @Test fun `char and char array are one string on the wire`() {
        val codec = JsonCodec()
        val written = codec.decodeTree(
            codec.encode(SchemaNumbers(1, java.math.BigInteger.ONE, 2u, java.math.BigDecimal.TEN, 'x', charArrayOf('a', 'b'))),
        )
        assertTrue(written.get("letter").isString)
        assertTrue(written.get("letters").isString)
        assertEquals(written.propertyNames().toSet(), codec.decodeTree(contracts.payload(SchemaNumbers::class).schema.toByteArray()).get("properties").propertyNames().toSet())
    }

    @Test fun `a sealed type is polymorphic and refused`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsSealed::class) }
        assertContains(e.message!!, "fixtures.Sealed")
        assertContains(e.message!!, "field 'shape'")
        assertContains(e.message!!, "is polymorphic")
        assertContains(e.message!!, "snodra/schemas/fixtures.Sealed.v1.schema.json")
    }

    @Test fun `an abstract class and an interface are polymorphic and refused`() {
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsAbstract::class) }.message!!, "is polymorphic")
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsInterface::class) }.message!!, "is polymorphic")
    }

    @Test fun `a Java class outside the field table is refused`() {
        for (type in listOf(SchemaHoldsJava::class, SchemaHoldsOptional::class)) {
            val e = assertThrows<InvalidContractException> { contracts.payload(type) }
            assertContains(e.message!!, "Java class")
            assertContains(e.message!!, "snodra/schemas/")
        }
    }

    @Test fun `durations and local dates and times are refused`() {
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsLocal::class) }.message!!, "java.time.LocalDate")
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsKotlinDuration::class) }.message!!, "kotlin.time.Duration")
    }

    @Test fun `maps keyed by integers or enums are refused`() {
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaIntKeys::class) }.message!!, "string keys")
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaEnumKeys::class) }.message!!, "string keys")
    }

    @Test fun `a value class takes the schema of the wrapped property and matches the codec`() {
        val schema = JsonCodec().decodeTree(contracts.payload(SchemaWrapped::class).schema.toByteArray())
        val properties = schema.get("properties")
        assertEquals("string", properties.get("id").get("type").stringValue(""))
        assertEquals("integer", properties.get("qty").get("type").stringValue(""))
        assertTrue(properties.get("maybe").has("anyOf"))
        assertEquals(listOf("id", "qty"), schema.get("required").values().map { it.stringValue("") })
        val written = JsonCodec().decodeTree(JsonCodec().encode(SchemaWrapped(SchemaOrderId("o-1"), SchemaQty(3), null)))
        assertEquals("""{"id":"o-1","qty":3,"maybe":null}""", written.toString())
    }

    @Test fun `a message that is a Kotlin object is an empty object and encodes`() {
        assertEquals(canon("""{$schema,"title":"fixtures.Singleton","type":"object"}"""), contracts.payload(SchemaSingleton::class).schema)
        assertEquals("{}", String(JsonCodec().encode(SchemaSingleton)))
        assertEquals("{}", String(JsonCodec().encode(SchemaFree())))
    }

    @Test fun `enum values are the strings the codec writes`() {
        assertContains(contracts.payload(SchemaEnums::class).schema, """"named":{"enum":["alpha","beta"],"type":"string"}""")
        assertEquals("\"alpha\"", String(JsonCodec().mapper.writeValueAsBytes(SchemaNamed.A)))
    }

    @Test fun `an enum that encodes to a non string is refused naming the constant`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaNumberEnum::class) }
        assertContains(e.message!!, "fixtures.NumberEnum")
        assertContains(e.message!!, "field 'numbered'")
        assertContains(e.message!!, "SchemaNumberValued")
        assertContains(e.message!!, "ONE")
    }

    @Test fun `a field with a JsonInclude that can omit it is optional`() {
        val schema = JsonCodec().decodeTree(contracts.payload(SchemaInclusion::class).schema.toByteArray())
        val required: List<String> = schema.get("required").values().map { it.stringValue("") }
        assertEquals(listOf("always"), required)
        assertEquals(5, schema.get("properties").propertyNames().size)
    }

    @Test fun `a class level JsonInclude makes every field optional`() {
        val schema = JsonCodec().decodeTree(contracts.payload(SchemaClassInclusion::class).schema.toByteArray())
        assertFalse(schema.has("required"))
    }

    @Test fun `computed getters are not described`() {
        val schema = JsonCodec().decodeTree(contracts.payload(SchemaComputed::class).schema.toByteArray())
        assertEquals(setOf("width", "height"), schema.get("properties").propertyNames().toSet())
        assertTrue("area" in JsonCodec().decodeTree(JsonCodec().encode(SchemaComputed(2, 3))).propertyNames())
    }

    @Test fun `a type that expands without end is refused as nested too deeply`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsExpand::class) }
        assertContains(e.message!!, "fixtures.Expand")
        assertContains(e.message!!, "nested too deeply or expands without end")
        assertContains(e.message!!, "snodra/schemas/fixtures.Expand.v1.schema.json")
    }

    @Test fun `a generated document over 64 KiB fails naming the type before connecting`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHuge::class) }
        assertContains(e.message!!, "fixtures.Huge")
        assertContains(e.message!!, "bytes")
        assertContains(e.message!!, "65536")
    }

    @Test fun `a generated document nested over 100 levels fails naming the type`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaDeep::class) }
        assertContains(e.message!!, "fixtures.Deep")
        assertContains(e.message!!, "levels deep")
        contracts.payload(SchemaShallow::class)
    }

    @Test fun `a platform enum such as day of week is an enum`() {
        assertContains(
            contracts.payload(SchemaWeekdays::class).schema,
            """"day":{"enum":["MONDAY","TUESDAY","WEDNESDAY","THURSDAY","FRIDAY","SATURDAY","SUNDAY"],"type":"string"}""",
        )
    }

    @Test fun `a platform enum the codec writes as a number is refused naming the constant`() {
        assertEquals("1", String(JsonCodec().mapper.writeValueAsBytes(java.time.Month.JANUARY)))
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaMonths::class) }
        assertContains(e.message!!, "field 'month'")
        assertContains(e.message!!, "JANUARY")
        assertContains(e.message!!, "not as a string")
    }

    @Test fun `every timestamp type is date-time`() {
        val schema = contracts.payload(SchemaZoned::class).schema
        for (field in listOf("a", "b", "c")) assertContains(schema, """"$field":{"format":"date-time","type":"string"}""")
    }

    @Test fun `a kotlin time Instant is refused because the codec writes an object`() {
        val written = JsonCodec().decodeTree(JsonCodec().encode(SchemaHoldsKotlinInstant(kotlin.time.Instant.fromEpochSeconds(1_700_000_000))))
        assertTrue(written.get("at").isObject)
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsKotlinInstant::class) }
        assertContains(e.message!!, "field 'at'")
        assertContains(e.message!!, "kotlin.time.Instant")
        assertContains(e.message!!, "writes as an object")
        assertContains(e.message!!, "snodra/schemas/fixtures.KotlinInstant.v1.schema.json")
    }

    @Test fun `other zone and offset types are refused`() {
        assertContains(assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsZoneId::class) }.message!!, "java.time.ZoneId")
    }

    @Test fun `a Result is refused as a result wrapper`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsResult::class) }
        assertContains(e.message!!, "field 'outcome'")
        assertContains(e.message!!, "is a result wrapper")
        assertContains(e.message!!, "snodra/schemas/fixtures.HoldsResult.v1.schema.json")
    }

    @Test fun `initial and update describe the value and are never null`() {
        val document = contracts.response(SchemaNullableWatch::class)
        assertEquals(
            canon(
                """{$schema,"title":"fixtures.NullableWatch.Response","type":"object","${'$'}defs":{""" +
                    """"initial":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]},""" +
                    """"update":{"type":"object","properties":{"account":{"type":"integer"},"delta":{"type":"integer"}},""" +
                    """"required":["account","delta"]}}}""",
            ),
            document.schema,
        )
        assertEquals(4, document.version)
    }

    @Test fun `a wide non recursive graph fails fast on the running size budget`() {
        val started = System.nanoTime()
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaWide::class) }
        val millis = (System.nanoTime() - started) / 1_000_000
        assertContains(e.message!!, "fixtures.Wide")
        assertContains(e.message!!, "nested too deeply or expands without end")
        assertTrue(millis < 1_000, "failed in $millis ms")
    }

    @Test fun `an enum with two constants written as one string is refused naming both`() {
        val e = assertThrows<InvalidContractException> { contracts.payload(SchemaHoldsTwice::class) }
        assertContains(e.message!!, "fixtures.Twice")
        assertContains(e.message!!, "field 'twice'")
        assertContains(e.message!!, "FIRST")
        assertContains(e.message!!, "SECOND")
        assertContains(e.message!!, "\"same\"")
    }

    @Test fun `a whole response override for a subscription query is used and flagged`(@TempDir dir: File) {
        val written = """{"type":"object","title":"whole"}"""
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.Watch.Response.v4.schema.json" to written)
        val document = withOverride.response(SchemaWatch::class)
        assertEquals(4, document.version)
        assertTrue(document.override)
        assertEquals(written, document.schema)
    }

    @Test fun `a whole response override for a Unit reply is used and flagged`(@TempDir dir: File) {
        val written = """{"type":"object","title":"nothing"}"""
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.Cancel.Response.v1.schema.json" to written)
        val document = withOverride.response(SchemaCancel::class)
        assertEquals(1, document.version)
        assertTrue(document.override)
        assertEquals(written, document.schema)
        assertFalse(withOverride.payload(SchemaCancel::class).override)
    }

    @Test fun `an override for the initial type of a subscription is refused pointing at the whole response resource`(@TempDir dir: File) {
        val withOverride = contractsWith(dir, "snodra/schemas/fixtures.Row.v4.schema.json" to """{"type":"object"}""")
        val e = assertThrows<InvalidContractException> { withOverride.response(SchemaWatch::class) }
        assertContains(e.message!!, "snodra/schemas/fixtures.Row.v4.schema.json")
        assertContains(e.message!!, "snodra/schemas/fixtures.Watch.Response.v4.schema.json")
        assertContains(e.message!!, "fixtures.Watch")
    }

    @Test fun `an override for the update type of a subscription is refused`(@TempDir dir: File) {
        val withOverride = contractsWith(dir, "snodra/schemas/svc.SchemaChange.v1.schema.json" to """{"type":"object"}""")
        val e = assertThrows<InvalidContractException> { withOverride.response(SchemaWatch::class) }
        assertContains(e.message!!, "snodra/schemas/svc.SchemaChange.v1.schema.json")
        assertContains(e.message!!, "snodra/schemas/fixtures.Watch.Response.v4.schema.json")
    }

    @Test fun `a subscription with a whole response resource and a nested one is refused naming both`(@TempDir dir: File) {
        val withOverride = contractsWith(
            dir,
            "snodra/schemas/fixtures.Watch.Response.v4.schema.json" to """{"type":"object"}""",
            "snodra/schemas/fixtures.Row.v4.schema.json" to """{"type":"object"}""",
        )
        val e = assertThrows<InvalidContractException> { withOverride.response(SchemaWatch::class) }
        assertContains(e.message!!, "snodra/schemas/fixtures.Watch.Response.v4.schema.json")
        assertContains(e.message!!, "snodra/schemas/fixtures.Row.v4.schema.json")
        assertContains(e.message!!, "Two schema overrides")
    }

    @Test fun `a reply with a message type name and a request response resource is refused naming both`(@TempDir dir: File) {
        val withOverride = contractsWith(
            dir,
            "snodra/schemas/fixtures.Quote.Response.v2.schema.json" to """{"type":"object"}""",
        )
        val e = assertThrows<InvalidContractException> { withOverride.response(SchemaQuote::class) }
        assertContains(e.message!!, "snodra/schemas/fixtures.Quote.Response.v2.schema.json")
        assertContains(e.message!!, "snodra/schemas/fixtures.Quoted.v2.schema.json")
        // The reply's own resource alone is the way, and a resource at another version is not this response's.
        val own = contractsWith(File(dir, "own"), "snodra/schemas/fixtures.Quoted.v2.schema.json" to """{"type":"object"}""")
        assertTrue(own.response(SchemaQuote::class).override)
        val otherVersion = contractsWith(File(dir, "other"), "snodra/schemas/fixtures.Quote.Response.v1.schema.json" to """{"type":"object"}""")
        assertFalse(otherVersion.response(SchemaQuote::class).override)
    }

    @Test fun `the override of a message type class nested in another type does not apply`(@TempDir dir: File) {
        val withOverride = contractsWith(
            dir,
            "snodra/schemas/fixtures.Quoted.v2.schema.json" to """{"type":"object","title":"override"}""",
            "snodra/schemas/fixtures.Row.v4.schema.json" to """{"type":"object","title":"override"}""",
        )
        val document = withOverride.payload(SchemaHolder::class)
        assertFalse(document.override)
        assertContains(document.schema, """"price":{"type":"integer"}""")
        assertContains(document.schema, """"n":{"type":"integer"}""")
    }
}
