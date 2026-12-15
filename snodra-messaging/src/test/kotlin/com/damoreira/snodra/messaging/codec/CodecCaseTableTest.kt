package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidMessageException
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Instant
import java.time.OffsetDateTime
import kotlin.reflect.KClass
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.fail

data class LongField(val n: Long)
data class OptionalLongField(val n: Long? = null)
data class IntField(val n: Int)
data class StringField(val s: String)
data class BooleanField(val b: Boolean)
data class InstantField(val at: Instant)
data class OffsetField(val at: OffsetDateTime)
enum class Colour { RED, GREEN }
data class EnumField(val c: Colour)
data class SetField(val s: Set<Int>)
data class DoubleField(val x: Double)
data class FloatField(val x: Float)
data class BytesField(val b: ByteArray)
data class NullableDoubleField(val x: Double?)
data class IntListField(val ns: List<Int>)
class LongArrayField(val a: LongArray)
class IntArrayField(val a: IntArray)
class ShortArrayField(val a: ShortArray)
class DoubleArrayField(val a: DoubleArray)
class FloatArrayField(val a: FloatArray)
class BooleanArrayField(val a: BooleanArray)
data class ULongField(val n: ULong)
data class UIntField(val n: UInt)
@JvmInline value class OrderNumber(val value: Long)
data class WrappedLongField(val n: OrderNumber)

/**
 * The default codec decodes every payload by the library authors' case table (messages.md, Decoding a field): nothing is
 * coerced, and anything the table refuses is a decoding failure, never a truncated or converted value.
 */
class CodecCaseTableTest {
    private val codec = JsonCodec()

    private fun <T : Any> decodes(json: String, type: KClass<T>): T = codec.decode(json.toByteArray(), type)

    private fun refuses(json: String, type: KClass<*>) {
        val e = runCatching { decodes(json, type) }
        if (e.isSuccess) fail("$json decoded as ${type.simpleName}: ${e.getOrNull()}; the case table refuses it")
        assertEquals(InvalidMessageException::class, e.exceptionOrNull()!!::class, "$json: ${e.exceptionOrNull()}")
    }

    @Test fun anIntegerFieldRefusesAFraction() {
        refuses("""{"n":1.5}""", LongField::class)
        refuses("""{"n":1.5e0}""", LongField::class)
        refuses("""{"n":1.5}""", IntField::class)
        refuses("""{"ns":[1,2.5]}""", IntListField::class)
    }

    @Test fun integerFieldsFollowTheCaseTable() {
        assertEquals(1L, decodes("""{"n":1}""", LongField::class).n)
        assertEquals(1L, decodes("""{"n":1.0}""", LongField::class).n)
        assertEquals(100L, decodes("""{"n":1e2}""", LongField::class).n)
        assertEquals(12L, decodes("""{"n":1.20e1}""", LongField::class).n)
        refuses("""{"n":"3"}""", LongField::class)
        refuses("""{"n":true}""", LongField::class)
        refuses("""{"n":null}""", LongField::class)
        assertEquals(null, decodes("""{"n":null}""", OptionalLongField::class).n)
        refuses("""{"n":9223372036854775808}""", LongField::class)
        refuses("""{"n":-9223372036854775809}""", LongField::class)
        refuses("""{"n":1e20}""", LongField::class)
        assertEquals(Long.MAX_VALUE, decodes("""{"n":9223372036854775807}""", LongField::class).n)
        assertEquals(Long.MIN_VALUE, decodes("""{"n":-9223372036854775808}""", LongField::class).n)
        refuses("""{"n":2147483648}""", IntField::class)
        refuses("""{"n":2.147483648e9}""", IntField::class)
        assertEquals(7, decodes("""{"n":7.0}""", IntField::class).n)
        refuses("""{}""", LongField::class)
        assertEquals(null, decodes("""{}""", OptionalLongField::class).n)
        assertEquals("""{"n":100}""", String(codec.encode(LongField(100))))
    }

    @Test fun aStringFieldRefusesANumber() {
        refuses("""{"s":3}""", StringField::class)
        refuses("""{"s":true}""", StringField::class)
        assertEquals("3", decodes("""{"s":"3"}""", StringField::class).s)
        assertEquals(1, decodes("""{"s":"3","other":1}""", StringField::class).s.length) // an undeclared field is ignored
        refuses("null", StringField::class)
    }

    @Test fun aBooleanFieldTakesOnlyTrueOrFalse() {
        assertEquals(true, decodes("""{"b":true}""", BooleanField::class).b)
        refuses("""{"b":"true"}""", BooleanField::class)
        refuses("""{"b":1}""", BooleanField::class)
    }

    @Test fun aTimestampIsAStringWithAZoneOrOffset() {
        assertEquals(Instant.parse("2026-10-28T12:03:22Z"), decodes("""{"at":"2026-10-28T14:03:22+02:00"}""", InstantField::class).at)
        assertEquals(Instant.parse("2026-10-28T14:03:22.123456789Z"), decodes("""{"at":"2026-10-28T14:03:22.123456789Z"}""", InstantField::class).at)
        refuses("""{"at":"2026-10-28T14:03:22.1234567891Z"}""", InstantField::class)
        refuses("""{"at":"2026-10-28T14:03:22"}""", InstantField::class)
        refuses("""{"at":1761660202}""", InstantField::class)
        refuses("""{"at":1761660202.5}""", InstantField::class)
        refuses("""{"at":1761660202}""", OffsetField::class)
        assertEquals("""{"at":"2026-10-28T14:03:22.120Z"}""", String(codec.encode(InstantField(Instant.parse("2026-10-28T14:03:22.12Z")))))
        assertEquals("""{"at":"2026-10-28T14:03:22.000001Z"}""", String(codec.encode(InstantField(Instant.parse("2026-10-28T14:03:22.000001Z")))))
    }

    @Test fun anEnumIsItsNameExactly() {
        assertEquals(Colour.RED, decodes("""{"c":"RED"}""", EnumField::class).c)
        refuses("""{"c":"red"}""", EnumField::class)
        refuses("""{"c":0}""", EnumField::class)
        refuses("""{"c":"0"}""", EnumField::class)
    }

    @Test fun aSetRefusesARepeatedItem() {
        assertEquals(setOf(2, 1), decodes("""{"s":[2,1]}""", SetField::class).s)
        refuses("""{"s":[1,2,1]}""", SetField::class)
        refuses("""{"s":[1,1.0]}""", SetField::class)
    }

    @Test fun aFloatIsAJsonNumberAndNeverNaN() {
        assertEquals(1.5, decodes("""{"x":1.5}""", DoubleField::class).x)
        assertEquals(2.0, decodes("""{"x":2}""", DoubleField::class).x)
        assertEquals(1.5f, decodes("""{"x":1.5}""", FloatField::class).x)
        for (text in listOf("\"NaN\"", "\"Infinity\"", "\"-Infinity\"", "NaN", "Infinity", "\"1.5\"")) {
            refuses("""{"x":$text}""", DoubleField::class)
            refuses("""{"x":$text}""", FloatField::class)
        }
        assertEquals("""{"x":1.5}""", String(codec.encode(DoubleField(1.5))))
        for (value in listOf(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            assertThrows<InvalidMessageException> { codec.encode(DoubleField(value)) }
            assertThrows<InvalidMessageException> { codec.encode(NullableDoubleField(value)) }
            assertThrows<InvalidMessageException> { codec.encode(FloatField(value.toFloat())) }
            assertThrows<InvalidMessageException> { codec.encode(listOf(value)) }
        }
    }

    @Test fun bytesAreStandardBase64WithPadding() {
        assertContentEquals(byteArrayOf(1, 2, 3, 4), decodes("""{"b":"AQIDBA=="}""", BytesField::class).b)
        assertEquals("""{"b":"AQIDBA=="}""", String(codec.encode(BytesField(byteArrayOf(1, 2, 3, 4)))))
        refuses("""{"b":"AQIDBA"}""", BytesField::class)
        refuses("""{"b":"AQID BA=="}""", BytesField::class)
        refuses("""{"b":"-_-_"}""", BytesField::class)
        refuses("""{"b":[1,2,3,4]}""", BytesField::class)
    }

    @Test fun theWholePayloadNullIsRefused() {
        assertFailsWith<InvalidMessageException> { decodes("null", LongField::class) }
    }

    @Test fun primitiveArraysFollowTheCaseTable() {
        assertContentEquals(longArrayOf(1, 100, 12), decodes("""{"a":[1.0,1e2,1.20e1]}""", LongArrayField::class).a)
        assertContentEquals(intArrayOf(1, 100), decodes("""{"a":[1.0,1e2]}""", IntArrayField::class).a)
        assertContentEquals(shortArrayOf(7), decodes("""{"a":[7.0]}""", ShortArrayField::class).a)
        for (bad in listOf("[1.5]", "[\"3\"]", "[true]", "[null]", "[9223372036854775808]", "[1e20]", "3", "\"1\"")) {
            refuses("""{"a":$bad}""", LongArrayField::class)
            refuses("""{"a":$bad}""", IntArrayField::class)
        }
        refuses("""{"a":[2147483648]}""", IntArrayField::class)
        refuses("""{"a":[32768]}""", ShortArrayField::class)
        assertContentEquals(doubleArrayOf(1.5, 2.0), decodes("""{"a":[1.5,2]}""", DoubleArrayField::class).a)
        assertContentEquals(floatArrayOf(1.5f), decodes("""{"a":[1.5]}""", FloatArrayField::class).a)
        for (bad in listOf("[\"NaN\"]", "[\"Infinity\"]", "[\"1.5\"]", "[null]", "[true]")) {
            refuses("""{"a":$bad}""", DoubleArrayField::class)
            refuses("""{"a":$bad}""", FloatArrayField::class)
        }
        assertContentEquals(booleanArrayOf(true, false), decodes("""{"a":[true,false]}""", BooleanArrayField::class).a)
        for (bad in listOf("[1]", "[\"true\"]", "[null]")) refuses("""{"a":$bad}""", BooleanArrayField::class)
        assertEquals("""{"a":[1.5]}""", String(codec.encode(DoubleArrayField(doubleArrayOf(1.5)))))
        assertEquals("""{"a":[1,2]}""", String(codec.encode(LongArrayField(longArrayOf(1, 2)))))
        for (value in listOf(Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY)) {
            assertThrows<InvalidMessageException> { codec.encode(DoubleArrayField(doubleArrayOf(1.0, value))) }
            assertThrows<InvalidMessageException> { codec.encode(FloatArrayField(floatArrayOf(value.toFloat()))) }
        }
    }

    @Test fun unsignedAndWrappedIntegersFollowTheIntegerRows() {
        assertEquals(100uL, decodes("""{"n":1e2}""", ULongField::class).n)
        assertEquals(ULong.MAX_VALUE, decodes("""{"n":18446744073709551615}""", ULongField::class).n)
        assertEquals(7u, decodes("""{"n":7.0}""", UIntField::class).n)
        for (bad in listOf("1.5", "\"3\"", "true", "null", "-1", "18446744073709551616")) refuses("""{"n":$bad}""", ULongField::class)
        for (bad in listOf("1.5", "\"3\"", "-1", "4294967296")) refuses("""{"n":$bad}""", UIntField::class)
        assertEquals("{\"n\":18446744073709551615}", String(codec.encode(ULongField(ULong.MAX_VALUE))))
        assertEquals(OrderNumber(100), decodes("""{"n":1e2}""", WrappedLongField::class).n)
        for (bad in listOf("1.5", "\"3\"", "true", "null", "9223372036854775808")) refuses("""{"n":$bad}""", WrappedLongField::class)
        assertEquals("{\"n\":12}", String(codec.encode(WrappedLongField(OrderNumber(12)))))
    }
}
