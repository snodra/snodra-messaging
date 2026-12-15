package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidMessageException
import tools.jackson.core.JacksonException
import tools.jackson.core.JsonGenerator
import tools.jackson.core.JsonParser
import tools.jackson.core.JsonToken
import tools.jackson.databind.BeanDescription
import tools.jackson.databind.DeserializationConfig
import tools.jackson.databind.DeserializationContext
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.MapperFeature
import tools.jackson.databind.SerializationContext
import tools.jackson.databind.ValueDeserializer
import tools.jackson.databind.cfg.EnumFeature
import tools.jackson.databind.deser.ValueDeserializerModifier
import tools.jackson.databind.deser.std.DelegatingDeserializer
import tools.jackson.databind.deser.std.StdDeserializer
import tools.jackson.databind.ext.javatime.deser.InstantDeserializer
import tools.jackson.databind.json.JsonMapper
import tools.jackson.databind.module.SimpleModule
import tools.jackson.databind.ser.std.StdSerializer
import tools.jackson.databind.type.CollectionType
import tools.jackson.module.kotlin.KotlinModule
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZonedDateTime
import java.util.Base64
import kotlin.reflect.KClass

/**
 * JSON (Jackson 3) encoding of message payloads. [Unit] is carried as the empty object `{}`.
 *
 * The [defaultMapper] decodes by the library authors' case table (messages.md, Decoding a field): nothing is coerced. An
 * integer field takes only a JSON number whose value is whole and in range (`1.0` and `1e2` are whole, `1.5` is refused,
 * never truncated), a string field only a string, a boolean only `true` or `false`, a floating-point field only a number
 * (never `"NaN"`), a timestamp only a string with a zone or offset, an enum only its name, a set no repeated item, and
 * bytes only padded standard base64. A NaN or an infinity is an encoding failure, never written.
 */
class JsonCodec(val mapper: JsonMapper = defaultMapper()) {

    /** @throws InvalidMessageException when [value] cannot be written (a NaN or an infinity, for one) */
    fun encode(value: Any): ByteArray {
        if (value === Unit) return EMPTY_OBJECT
        try {
            return mapper.writeValueAsBytes(value)
        } catch (e: JacksonException) {
            // A NaN or an infinity is the codec's own refusal; anything else (a getter that throws) propagates as it is.
            val notANumber = generateSequence<Throwable>(e) { it.cause }.filterIsInstance<NonFiniteNumber>().firstOrNull() ?: throw e
            throw InvalidMessageException("Cannot encode ${value::class.qualifiedName}: ${notANumber.message}", e)
        }
    }

    fun <T : Any> decode(bytes: ByteArray, type: KClass<T>): T {
        try {
            if (type == Unit::class) {
                if (bytes.isNotEmpty() && !mapper.readTree(bytes).isObject) {
                    throw InvalidMessageException("Cannot decode payload as ${type.qualifiedName}")
                }
                @Suppress("UNCHECKED_CAST")
                return Unit as T
            }
            // The JSON literal `null` decodes to null, which no message or response type admits.
            return mapper.readValue(bytes, type.java)
                ?: throw InvalidMessageException("Cannot decode payload as ${type.qualifiedName}: null")
        } catch (e: JacksonException) {
            throw InvalidMessageException("Cannot decode payload as ${type.qualifiedName}", e)
        }
    }

    fun decodeTree(bytes: ByteArray): JsonNode = mapper.readTree(bytes)

    companion object {
        private val EMPTY_OBJECT = "{}".toByteArray()

        fun defaultMapper(): JsonMapper = JsonMapper.builder()
            .addModule(KotlinModule.Builder().build())
            .addModule(strictModule())
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .build()

        @Suppress("UNCHECKED_CAST")
        private fun <T : Any> SimpleModule.textOnly(type: Class<T>, delegate: ValueDeserializer<T>) =
            addDeserializer(type, TextOnly(delegate) as ValueDeserializer<T>)

        private fun strictModule(): SimpleModule = SimpleModule("snodra-strict-codec").apply {
            fun <T : Any> integer(type: Class<T>, min: Long, max: Long, of: (BigInteger) -> T) =
                addDeserializer(type, StrictInteger(type, BigInteger.valueOf(min), BigInteger.valueOf(max), of))
            for (type in listOf(Long::class.javaPrimitiveType!!, Long::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                integer(type as Class<Long>, Long.MIN_VALUE, Long.MAX_VALUE) { it.toLong() }
            }
            for (type in listOf(Int::class.javaPrimitiveType!!, Int::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                integer(type as Class<Int>, Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()) { it.toInt() }
            }
            for (type in listOf(Short::class.javaPrimitiveType!!, Short::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                integer(type as Class<Short>, Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()) { it.toShort() }
            }
            for (type in listOf(Byte::class.javaPrimitiveType!!, Byte::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                integer(type as Class<Byte>, Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong()) { it.toByte() }
            }
            addDeserializer(BigInteger::class.java, StrictBigInteger)
            for (type in listOf(Double::class.javaPrimitiveType!!, Double::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                addDeserializer(type as Class<Double>, StrictFloating(type) { it })
                @Suppress("UNCHECKED_CAST")
                addSerializer(type as Class<Double>, FiniteDouble(type))
            }
            for (type in listOf(Float::class.javaPrimitiveType!!, Float::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                addDeserializer(type as Class<Float>, StrictFloating(type) { it.toFloat() })
                @Suppress("UNCHECKED_CAST")
                addSerializer(type as Class<Float>, FiniteFloat(type))
            }
            for (type in listOf(Boolean::class.javaPrimitiveType!!, Boolean::class.javaObjectType)) {
                @Suppress("UNCHECKED_CAST")
                addDeserializer(type as Class<Boolean>, StrictBoolean(type))
            }
            addDeserializer(ULong::class.java, StrictInteger(ULong::class.java, BigInteger.ZERO, BigInteger.ONE.shiftLeft(64) - BigInteger.ONE) { it.toLong().toULong() })
            addDeserializer(UInt::class.java, StrictInteger(UInt::class.java, BigInteger.ZERO, BigInteger.valueOf(UInt.MAX_VALUE.toLong())) { it.toLong().toUInt() })
            addDeserializer(UShort::class.java, StrictInteger(UShort::class.java, BigInteger.ZERO, BigInteger.valueOf(UShort.MAX_VALUE.toLong())) { it.toInt().toUShort() })
            addDeserializer(UByte::class.java, StrictInteger(UByte::class.java, BigInteger.ZERO, BigInteger.valueOf(UByte.MAX_VALUE.toLong())) { it.toInt().toUByte() })
            addDeserializer(LongArray::class.java, StrictArray(LongArray::class.java, ::LongArray) { p, c -> strictLong(p, c, Long.MIN_VALUE, Long.MAX_VALUE) }.of { it.toLongArray() })
            addDeserializer(IntArray::class.java, StrictArray(IntArray::class.java, ::IntArray) { p, c -> strictLong(p, c, Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()).toInt() }.of { it.toIntArray() })
            addDeserializer(ShortArray::class.java, StrictArray(ShortArray::class.java, ::ShortArray) { p, c -> strictLong(p, c, Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()).toShort() }.of { it.toShortArray() })
            addDeserializer(DoubleArray::class.java, StrictArray(DoubleArray::class.java, ::DoubleArray) { p, c -> strictDouble(p, c, Double::class.java) }.of { it.toDoubleArray() })
            addDeserializer(FloatArray::class.java, StrictArray(FloatArray::class.java, ::FloatArray) { p, c -> strictDouble(p, c, Float::class.java).toFloat().also { f -> if (!f.isFinite()) c.reportInputMismatch<Unit>(Float::class.java, "%s is outside the range of Float", p.string) } }.of { it.toFloatArray() })
            addDeserializer(BooleanArray::class.java, StrictArray(BooleanArray::class.java, ::BooleanArray) { p, c -> strictBoolean(p, c) }.of { it.toBooleanArray() })
            addSerializer(DoubleArray::class.java, FiniteDoubles)
            addSerializer(FloatArray::class.java, FiniteFloats)
            addDeserializer(String::class.java, StrictString)
            addDeserializer(ByteArray::class.java, StrictBytes)
            textOnly(Instant::class.java, InstantDeserializer.INSTANT)
            textOnly(OffsetDateTime::class.java, InstantDeserializer.OFFSET_DATE_TIME)
            textOnly(ZonedDateTime::class.java, InstantDeserializer.ZONED_DATE_TIME)
            setDeserializerModifier(UniqueSets)
        }
    }
}

/** A whole JSON number in `[min, max]`: an integer token, or a float token whose value is whole (`1.0`, `1e2`). */
private class StrictInteger<T : Any>(
    type: Class<T>,
    private val min: BigInteger,
    private val max: BigInteger,
    private val of: (BigInteger) -> T,
) : StdDeserializer<T>(type) {
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): T {
        val value = wholeNumber(p, ctxt, handledType())
        if (value < min || value > max) {
            return ctxt.reportInputMismatch(handledType(), "%s is outside the range of %s", value, handledType().simpleName)
        }
        return of(value)
    }

    @Suppress("UNCHECKED_CAST")
    override fun getNullValue(ctxt: DeserializationContext): T? =
        if (handledType().isPrimitive) ctxt.reportInputMismatch(handledType(), "null is not a number") else null
}

private object StrictBigInteger : StdDeserializer<BigInteger>(BigInteger::class.java) {
    private fun readResolve(): Any = StrictBigInteger
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): BigInteger = wholeNumber(p, ctxt, handledType())
}

/** The JSON number at [p] when its value is whole, else a decoding failure (a fraction is never truncated). */
private fun wholeNumber(p: JsonParser, ctxt: DeserializationContext, type: Class<*>): BigInteger = when (p.currentToken()) {
    JsonToken.VALUE_NUMBER_INT -> p.bigIntegerValue
    JsonToken.VALUE_NUMBER_FLOAT -> {
        val decimal: BigDecimal = p.decimalValue.stripTrailingZeros()
        // A whole value has no digits after the point; one beyond 2^64 in size is refused before it is expanded.
        if (decimal.scale() > 0 || decimal.precision() - decimal.scale() > 40) {
            ctxt.reportInputMismatch(type, "%s is not a whole number in range", p.string)
        } else {
            decimal.toBigIntegerExact()
        }
    }
    else -> ctxt.handleUnexpectedToken(type, p) as BigInteger
}

/** A whole JSON number in `[min, max]` as a Long; anything else (a fraction, a string, null) is a decoding failure. */
private fun strictLong(p: JsonParser, ctxt: DeserializationContext, min: Long, max: Long): Long {
    val value = wholeNumber(p, ctxt, Long::class.java)
    if (value < BigInteger.valueOf(min) || value > BigInteger.valueOf(max)) ctxt.reportInputMismatch<Unit>(Long::class.java, "%s is out of range", value)
    return value.toLong()
}

/** A finite JSON number (an integer one included); never a string, never null. */
private fun strictDouble(p: JsonParser, ctxt: DeserializationContext, type: Class<*>): Double {
    if (p.currentToken() != JsonToken.VALUE_NUMBER_INT && p.currentToken() != JsonToken.VALUE_NUMBER_FLOAT) return ctxt.handleUnexpectedToken(type, p) as Double
    val value = p.doubleValue
    if (!value.isFinite()) ctxt.reportInputMismatch<Unit>(type, "%s is outside the range of %s", p.string, type.simpleName)
    return value
}

private fun strictBoolean(p: JsonParser, ctxt: DeserializationContext): Boolean = when (p.currentToken()) {
    JsonToken.VALUE_TRUE -> true
    JsonToken.VALUE_FALSE -> false
    else -> ctxt.handleUnexpectedToken(Boolean::class.java, p) as Boolean
}

/** A JSON array whose every item [item] reads strictly (no null item, no single value taken as an array). */
private class StrictArray<T : Any, E>(type: Class<T>, @Suppress("unused") private val empty: (Int) -> T, private val item: (JsonParser, DeserializationContext) -> E) :
    StdDeserializer<T>(type) {
    private var build: (List<E>) -> T = { error("no builder") }

    fun of(build: (List<E>) -> T): StrictArray<T, E> = apply { this.build = build }

    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): T {
        if (p.currentToken() != JsonToken.START_ARRAY) {
            @Suppress("UNCHECKED_CAST")
            return ctxt.handleUnexpectedToken(handledType(), p) as T
        }
        val items = ArrayList<E>()
        while (p.nextToken() != JsonToken.END_ARRAY) items += item(p, ctxt)
        return build(items)
    }
}

private object FiniteDoubles : StdSerializer<DoubleArray>(DoubleArray::class.java) {
    private fun readResolve(): Any = FiniteDoubles
    override fun serialize(value: DoubleArray, gen: JsonGenerator, provider: SerializationContext) {
        value.firstOrNull { !it.isFinite() }?.let { throw NonFiniteNumber(it) }
        gen.writeArray(value, 0, value.size)
    }
}

private object FiniteFloats : StdSerializer<FloatArray>(FloatArray::class.java) {
    private fun readResolve(): Any = FiniteFloats
    override fun serialize(value: FloatArray, gen: JsonGenerator, provider: SerializationContext) {
        value.firstOrNull { !it.isFinite() }?.let { throw NonFiniteNumber(it) }
        gen.writeStartArray(value, value.size)
        for (f in value) gen.writeNumber(f)
        gen.writeEndArray()
    }
}

/** A JSON number (an integer one included) that the type holds as a finite value; never a string. */
private class StrictFloating<T : Any>(type: Class<T>, private val of: (Double) -> T) : StdDeserializer<T>(type) {
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): T {
        if (p.currentToken() != JsonToken.VALUE_NUMBER_INT && p.currentToken() != JsonToken.VALUE_NUMBER_FLOAT) {
            @Suppress("UNCHECKED_CAST")
            return ctxt.handleUnexpectedToken(handledType(), p) as T
        }
        val value = of(p.doubleValue)
        val finite = when (value) {
            is Float -> value.isFinite()
            is Double -> value.isFinite()
            else -> true
        }
        if (!finite) return ctxt.reportInputMismatch(handledType(), "%s is outside the range of %s", p.string, handledType().simpleName)
        return value
    }

    override fun getNullValue(ctxt: DeserializationContext): T? =
        if (handledType().isPrimitive) ctxt.reportInputMismatch(handledType(), "null is not a number") else null
}

private class StrictBoolean(type: Class<Boolean>) : StdDeserializer<Boolean>(type) {
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): Boolean = when (p.currentToken()) {
        JsonToken.VALUE_TRUE -> true
        JsonToken.VALUE_FALSE -> false
        else -> ctxt.handleUnexpectedToken(handledType(), p) as Boolean
    }

    override fun getNullValue(ctxt: DeserializationContext): Boolean? =
        if (handledType().isPrimitive) ctxt.reportInputMismatch(handledType(), "null is not a boolean") else null
}

private object StrictString : StdDeserializer<String>(String::class.java) {
    private fun readResolve(): Any = StrictString
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): String =
        if (p.currentToken() == JsonToken.VALUE_STRING) p.string else ctxt.handleUnexpectedToken(String::class.java, p) as String
}

/** Standard base64 with its padding, nothing else: not an array of numbers, not the URL-safe alphabet, no white space. */
private object StrictBytes : StdDeserializer<ByteArray>(ByteArray::class.java) {
    private fun readResolve(): Any = StrictBytes
    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): ByteArray {
        if (p.currentToken() == JsonToken.VALUE_EMBEDDED_OBJECT) (p.embeddedObject as? ByteArray)?.let { return it }
        if (p.currentToken() != JsonToken.VALUE_STRING) return ctxt.handleUnexpectedToken(ByteArray::class.java, p) as ByteArray
        val text = p.string
        if (text.length % 4 != 0) return ctxt.reportInputMismatch(ByteArray::class.java, "not standard base64 with padding")
        return try {
            Base64.getDecoder().decode(text)
        } catch (_: IllegalArgumentException) {
            ctxt.reportInputMismatch(ByteArray::class.java, "not standard base64 with padding")
        }
    }
}

/** A timestamp is a string: a JSON number (epoch seconds or milliseconds) is refused before the delegate reads it. */
private class TextOnly(delegate: ValueDeserializer<*>) : DelegatingDeserializer(delegate) {
    override fun newDelegatingInstance(newDelegatee: ValueDeserializer<*>): ValueDeserializer<*> = TextOnly(newDelegatee)

    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): Any? {
        if (p.currentToken() != JsonToken.VALUE_STRING) return ctxt.handleUnexpectedToken(handledType(), p)
        return super.deserialize(p, ctxt)
    }
}

/** A set refuses an array with a repeated item, as its schema's `uniqueItems` says, instead of dropping the repeat. */
private object UniqueSets : ValueDeserializerModifier() {
    private fun readResolve(): Any = UniqueSets

    override fun modifyCollectionDeserializer(
        config: DeserializationConfig,
        type: CollectionType,
        beanDescRef: BeanDescription.Supplier,
        deserializer: ValueDeserializer<*>,
    ): ValueDeserializer<*> = if (Set::class.java.isAssignableFrom(type.rawClass)) UniqueItems(deserializer) else deserializer
}

private class UniqueItems(delegate: ValueDeserializer<*>) : DelegatingDeserializer(delegate) {
    override fun newDelegatingInstance(newDelegatee: ValueDeserializer<*>): ValueDeserializer<*> = UniqueItems(newDelegatee)

    override fun deserialize(p: JsonParser, ctxt: DeserializationContext): Any? {
        if (p.currentToken() != JsonToken.START_ARRAY) return super.deserialize(p, ctxt)
        val buffer = ctxt.bufferAsCopyOfValue(p)
        val counter = buffer.asParserOnFirstToken(ctxt)
        var items = 0
        while (counter.nextToken() != JsonToken.END_ARRAY) {
            items++
            counter.skipChildren()
        }
        val set = super.deserialize(buffer.asParserOnFirstToken(ctxt), ctxt) as Collection<*>
        if (set.size != items) return ctxt.reportInputMismatch(handledType(), "the array has a repeated item, which a set refuses")
        return set
    }
}

/** A NaN or an infinity met while encoding: never written. */
private class NonFiniteNumber(value: Any) : RuntimeException("$value is not a JSON number", null, false, false)

private class FiniteDouble(type: Class<Double>) : StdSerializer<Double>(type) {
    override fun serialize(value: Double, gen: JsonGenerator, provider: SerializationContext) {
        if (!value.isFinite()) throw NonFiniteNumber(value)
        gen.writeNumber(value)
    }
}

private class FiniteFloat(type: Class<Float>) : StdSerializer<Float>(type) {
    override fun serialize(value: Float, gen: JsonGenerator, provider: SerializationContext) {
        if (!value.isFinite()) throw NonFiniteNumber(value)
        gen.writeNumber(value)
    }
}
