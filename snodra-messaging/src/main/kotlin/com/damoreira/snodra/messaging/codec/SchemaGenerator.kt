package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidContractException
import com.fasterxml.jackson.annotation.JsonInclude
import tools.jackson.core.JacksonException
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.math.BigDecimal
import java.lang.reflect.Modifier
import java.math.BigInteger
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZonedDateTime
import java.util.UUID
import kotlin.reflect.KClass
import kotlin.reflect.KType
import kotlin.reflect.KTypeParameter
import kotlin.reflect.full.primaryConstructor

/**
 * Generates the JSON Schema (draft 2020-12) of a message type, in the canonical form the hub stores: object keys
 * sorted, no insignificant whitespace.
 *
 * The generator covers a fixed subset and fails, naming the type and the field, on anything else; the way out is a
 * checked-in schema (see [MessageContracts]). The document of a type named `N` is
 * `{"$schema":…,"title":"N","type":"object","properties":{…},"required":[…]}`:
 *
 * | The field is | Its schema |
 * |---|---|
 * | `String`, `Char`, `CharArray` | `{"type":"string"}` |
 * | `Byte`, `Short`, `Int`, `Long`, unsigned integers, `BigInteger` | `{"type":"integer"}` |
 * | `Float`, `Double`, `BigDecimal`, `Number` | `{"type":"number"}` |
 * | `Boolean` | `{"type":"boolean"}` |
 * | `Instant`, `OffsetDateTime`, `ZonedDateTime` | `{"type":"string","format":"date-time"}` |
 * | `UUID` | `{"type":"string","format":"uuid"}` |
 * | `ByteArray` | `{"type":"string","contentEncoding":"base64"}` |
 * | `List<X>`, `Collection<X>`, `Array<X>`, primitive arrays | `{"type":"array","items":X}` |
 * | `Set<X>` | the same with `"uniqueItems":true` |
 * | `Map<String, X>` | `{"type":"object","additionalProperties":X}` |
 * | an enum | `{"type":"string","enum":[…]}`: the strings the mapper writes for the constants, in declaration order |
 * | a Kotlin `value class` | the schema of the property it wraps (the mapper writes the wrapped value) |
 * | a Kotlin class | `{"type":"object","properties":…,"required":…}` |
 * | `JsonNode`, `Any` | `{}` |
 * | nullable `X` | `{"anyOf":[X,{"type":"null"}]}` |
 *
 * The properties of a class are its primary constructor parameters that [mapper] serializes, under the name the mapper
 * writes (so `@JsonProperty`, `@JsonIgnore` and a naming strategy are honoured). Properties that exist only as
 * computed getters (no constructor parameter) are not described. A parameter is optional, that is left out of
 * `required`, when it is nullable, has a default value, or the mapper may omit it: `@JsonInclude` with `NON_NULL`,
 * `NON_ABSENT`, `NON_EMPTY` or `NON_DEFAULT` on the property or the class, or the same as the mapper's default
 * inclusion. `required` is sorted and omitted when empty, and a class without properties is just `{"type":"object"}`.
 * Type parameters of generic classes are bound to the type arguments at the use site.
 *
 * The generator refuses, with [InvalidContractException] naming the type, the dotted field path, the reason and the
 * override resource: a recursive type, a type nested too deeply or expanding without end, an abstract class, an
 * interface or a sealed type (polymorphic), a Java class outside the table, `kotlin.Result`, `kotlin.time.Instant` (the
 * codec writes it as an object) and every date, time, zone, offset or duration type other than the timestamps above
 * (the platform enums `DayOfWeek` and `Month` are enums, not times), a map whose keys are not strings, an enum constant the mapper writes as a non-string, and any
 * class without a primary constructor.
 *
 * @param mapper the mapper the default codec serializes with; defaults to [JsonCodec.defaultMapper]
 */
class SchemaGenerator(
    private val resolver: MessageTypeResolver,
    private val mapper: JsonMapper = JsonCodec.defaultMapper(),
) {
    /**
     * The canonical document of [type], titled [title] (the message type name, or `<request type>.Response`).
     * [version] only serves the error message, which names the override resource for that type and version.
     *
     * A top level `JsonNode` or `Any` is `{"$schema":…,"title":…}`; a top level `Unit` is an empty object; a top level
     * nullable type drops its nullability; a top level list is `"type":"array","items":…`.
     *
     * @throws InvalidContractException when the type is recursive or uses anything outside the supported subset
     */
    fun schemaOf(type: KType, title: String, version: Int = 1): String {
        val ctx = Ctx(title, version)
        val body = schemaFor(ref(type, emptyMap()), ctx, emptyList(), topLevel = true)
        return canonicalText(document(title, body))
    }

    /**
     * The canonical response document of a subscription query: an object whose `$defs` hold the schemas `initial` and
     * `update` as nested schemas (no `$schema`, no `title`).
     */
    fun subscriptionSchemaOf(initial: KType?, update: KType?, title: String, version: Int = 1): String {
        val ctx = Ctx(title, version)
        fun nested(type: KType?, name: String): Any? =
            schemaFor(type?.let { ref(it, emptyMap()) } ?: ANY, ctx, listOf(name), topLevel = true)
        val defs = mapOf("initial" to nested(initial, "initial"), "update" to nested(update, "update"))
        return canonicalText(document(title, mapOf("type" to "object", "\$defs" to defs)))
    }

    private fun document(title: String, body: Map<String, Any?>): Map<String, Any?> =
        linkedMapOf<String, Any?>("\$schema" to DIALECT, "title" to title).also { it.putAll(body) }

    private class Ctx(val title: String, val version: Int) {
        val stack = ArrayDeque<String>()
    }

    private data class Ref(val klass: KClass<*>?, val args: List<Ref?>, val nullable: Boolean, val unresolved: String? = null) {
        fun key(): String = "${klass?.qualifiedName ?: unresolved}<${args.joinToString(",") { it?.key() ?: "*" }}>"
        fun describe(): String = klass?.qualifiedName ?: "the type parameter ${unresolved ?: "?"}"
    }

    private fun ref(type: KType, env: Map<KTypeParameter, Ref>): Ref =
        when (val classifier = type.classifier) {
            is KClass<*> -> Ref(classifier, type.arguments.map { argument -> argument.type?.let { ref(it, env) } }, type.isMarkedNullable)
            is KTypeParameter -> env[classifier]?.let { it.copy(nullable = it.nullable || type.isMarkedNullable) }
                ?: Ref(null, emptyList(), type.isMarkedNullable, classifier.name)
            else -> Ref(null, emptyList(), type.isMarkedNullable, type.toString())
        }

    private fun schemaFor(ref: Ref?, ctx: Ctx, path: List<String>, topLevel: Boolean = false): Map<String, Any?> {
        val target = unwrapped(ref ?: ANY, ctx, path)
        val schema = nonNullSchema(target, ctx, path)
        return if (target.nullable && !topLevel) linkedMapOf("anyOf" to listOf(schema, mapOf("type" to "null"))) else schema
    }

    /** A Kotlin value class is written as its wrapped value, so it takes the schema of the property it wraps. */
    private fun unwrapped(start: Ref, ctx: Ctx, path: List<String>): Ref {
        var target = start
        while (true) {
            val klass = target.klass ?: return target
            if (!klass.isValue || klass in INTEGERS || klass == Result::class || isTime(klass) || !isKotlin(klass)) return target
            val constructor = klass.primaryConstructor
                ?: unsupported(ctx, path, "has the value class ${klass.qualifiedName}, which has no primary constructor to read the wrapped value from")
            val env = klass.typeParameters.mapIndexed { index, parameter -> parameter to (target.args.getOrNull(index) ?: ANY) }.toMap()
            val inner = ref(constructor.parameters.single().type, env)
            target = inner.copy(nullable = inner.nullable || target.nullable)
        }
    }

    private fun isKotlin(klass: KClass<*>) = klass.java.isAnnotationPresent(Metadata::class.java)

    private fun isTime(klass: KClass<*>): Boolean {
        val name = klass.qualifiedName ?: return false
        return name.startsWith("java.time.") || name.startsWith("kotlin.time.")
    }

    private fun nonNullSchema(ref: Ref, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val klass = ref.klass ?: unsupported(ctx, path, "has the type ${ref.describe()}, which cannot be resolved to a concrete type")
        val java = klass.java
        return when {
            klass == String::class || klass == Char::class || klass == CharSequence::class || klass == CharArray::class -> TYPE_STRING
            klass in INTEGERS -> TYPE_INTEGER
            klass in NUMBERS || klass == Number::class -> TYPE_NUMBER
            klass == Boolean::class -> TYPE_BOOLEAN
            klass in TIMESTAMPS -> mapOf("type" to "string", "format" to "date-time")
            klass == UUID::class -> mapOf("type" to "string", "format" to "uuid")
            klass == ByteArray::class -> mapOf("type" to "string", "contentEncoding" to "base64")
            klass == Any::class || JsonNode::class.java.isAssignableFrom(java) -> emptyMap()
            klass == Unit::class -> TYPE_OBJECT
            klass == Result::class -> unsupported(
                ctx, path,
                "has the type kotlin.Result, which is a result wrapper: the codec does not write it as a value of its own",
            )
            java.isEnum -> enumSchema(java, ctx, path)
            klass.qualifiedName == "kotlin.time.Instant" -> unsupported(
                ctx, path,
                "has the type kotlin.time.Instant, which the codec writes as an object (epochSeconds, nanosecondsOfSecond), not as a timestamp string",
            )
            isTime(klass) -> unsupported(
                ctx, path,
                "has the time type ${klass.qualifiedName}, which has no schema in the supported subset (durations, local dates and times, zones and offsets are refused)",
            )
            java.isArray -> arraySchema(ref, ctx, path, unique = false)
            java in SETS -> arraySchema(ref, ctx, path, unique = true)
            java in LISTS -> arraySchema(ref, ctx, path, unique = false)
            java in MAPS -> mapSchema(ref, ctx, path)
            Iterable::class.java.isAssignableFrom(java) || Map::class.java.isAssignableFrom(java) ->
                unsupported(ctx, path, "has the collection type ${klass.qualifiedName}; use List, Set or Map")
            java.isInterface || Modifier.isAbstract(java.modifiers) || klass.isSealed ->
                unsupported(ctx, path, "is polymorphic: ${klass.qualifiedName} is ${kindOfPolymorphic(klass)}, so the schema depends on the value written")
            !isKotlin(klass) ->
                unsupported(ctx, path, "has the Java class ${klass.qualifiedName}, which is outside the supported field types")
            else -> objectSchema(ref, klass, ctx, path)
        }
    }

    private fun kindOfPolymorphic(klass: KClass<*>) = when {
        klass.isSealed -> "a sealed type"
        klass.java.isInterface -> "an interface"
        else -> "an abstract class"
    }

    private fun enumSchema(java: Class<*>, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val values = java.enumConstants.map { constant ->
            val written = try {
                mapper.readTree(mapper.writeValueAsString(constant))
            } catch (e: JacksonException) {
                unsupported(ctx, path, "has the enum ${java.name}, whose constant ${(constant as Enum<*>).name} the mapper cannot write: ${e.originalMessage}")
            }
            if (!written.isString) {
                unsupported(ctx, path, "has the enum ${java.name}, whose constant ${(constant as Enum<*>).name} is written as $written, not as a string")
            }
            written.stringValue("")
        }
        return linkedMapOf("type" to "string", "enum" to values)
    }

    private fun arraySchema(ref: Ref, ctx: Ctx, path: List<String>, unique: Boolean): Map<String, Any?> {
        val element: Ref? = when (ref.klass) {
            IntArray::class, LongArray::class, ShortArray::class -> Ref(Long::class, emptyList(), false)
            DoubleArray::class, FloatArray::class -> Ref(Double::class, emptyList(), false)
            BooleanArray::class -> Ref(Boolean::class, emptyList(), false)
            else -> ref.args.firstOrNull()
        }
        val schema = linkedMapOf<String, Any?>("type" to "array", "items" to schemaFor(element, ctx, path))
        if (unique) schema["uniqueItems"] = true
        return schema
    }

    private fun mapSchema(ref: Ref, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val key = ref.args.getOrNull(0)
        if (key?.klass != String::class) {
            unsupported(ctx, path, "has a map with ${key?.describe()?.let { "keys of type $it" } ?: "unknown keys"}; maps must have string keys")
        }
        return linkedMapOf("type" to "object", "additionalProperties" to schemaFor(ref.args.getOrNull(1), ctx, path))
    }

    private fun objectSchema(ref: Ref, klass: KClass<*>, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val key = ref.key()
        if (key in ctx.stack) {
            unsupported(ctx, path, "is recursive: ${klass.qualifiedName} contains itself, and a recursive type has no finite schema")
        }
        if (ctx.stack.size >= MAX_NESTING) {
            unsupported(ctx, path, "is nested too deeply or expands without end: ${klass.qualifiedName} is more than $MAX_NESTING objects deep")
        }
        if (klass.objectInstance != null) return TYPE_OBJECT
        val constructor = klass.primaryConstructor
            ?: unsupported(ctx, path, "has the type ${klass.qualifiedName}, which has no primary constructor to read the properties from")
        val env = klass.typeParameters.mapIndexed { index, parameter -> parameter to (ref.args.getOrNull(index) ?: ANY) }.toMap()
        val wires = wires(klass.java)
        ctx.stack.addLast(key)
        try {
            val properties = linkedMapOf<String, Any?>()
            val required = sortedSetOf(CODE_POINT_ORDER)
            for (parameter in constructor.parameters) {
                val name = parameter.name ?: continue
                val wire = wires[name] ?: continue
                val field = ref(parameter.type, env)
                properties[wire.name] = schemaFor(field, ctx, path + name)
                val unwrappedField = unwrapped(field, ctx, path + name)
                if (!unwrappedField.nullable && !parameter.isOptional && !wire.omittable) required += wire.name
            }
            val schema = linkedMapOf<String, Any?>("type" to "object")
            if (properties.isNotEmpty()) schema["properties"] = properties
            if (required.isNotEmpty()) schema["required"] = required.toList()
            return schema
        } finally {
            ctx.stack.removeLast()
        }
    }

    private class Wire(val name: String, val omittable: Boolean)

    /**
     * Constructor parameter name to the property the mapper writes for it (its wire name, and whether the mapper may
     * leave it out); a parameter the mapper does not write is absent.
     */
    private fun wires(java: Class<*>): Map<String, Wire> {
        val type = mapper.constructType(java)
        val config = mapper.serializationConfig()
        val introspector = config.classIntrospectorInstance()
        val description = introspector.introspectForSerialization(type, introspector.introspectClassAnnotations(type))
        val classInclusion = description.findPropertyInclusion(config.getDefaultPropertyInclusion(java))
        return description.findProperties().filter { it.couldSerialize() }.associate { property ->
            val inclusion = classInclusion.withOverrides(property.findInclusion()).valueInclusion
            property.internalName to Wire(property.name, inclusion in OMITTING)
        }
    }

    private fun unsupported(ctx: Ctx, path: List<String>, what: String): Nothing {
        val subject = if (path.isEmpty()) "the message type" else "field '${path.joinToString(".")}'"
        throw InvalidContractException(
            "Cannot generate a JSON Schema for message type '${ctx.title}': $subject $what. " +
                "Describe it with a checked-in JSON Schema at the classpath resource ${overrideResource(ctx.title, ctx.version)}",
        )
    }

    private fun canonicalText(document: Map<String, Any?>): String =
        MessageContracts.canonical(mapper.writeValueAsString(document))

    private companion object {
        const val MAX_NESTING = 50
        val OMITTING = setOf(JsonInclude.Include.NON_NULL, JsonInclude.Include.NON_ABSENT, JsonInclude.Include.NON_EMPTY, JsonInclude.Include.NON_DEFAULT)
        const val DIALECT = "https://json-schema.org/draft/2020-12/schema"
        val TYPE_STRING = mapOf("type" to "string")
        val TYPE_INTEGER = mapOf("type" to "integer")
        val TYPE_NUMBER = mapOf("type" to "number")
        val TYPE_BOOLEAN = mapOf("type" to "boolean")
        val TYPE_OBJECT = mapOf("type" to "object")
        val ANY = Ref(Any::class, emptyList(), false)
        val INTEGERS = setOf(Byte::class, Short::class, Int::class, Long::class, BigInteger::class, UByte::class, UShort::class, UInt::class, ULong::class)
        val NUMBERS = setOf(Float::class, Double::class, BigDecimal::class)
        val TIMESTAMPS = setOf(Instant::class, OffsetDateTime::class, ZonedDateTime::class)
        val LISTS: Set<Class<*>> = setOf(
            List::class.java, Collection::class.java, Iterable::class.java, java.util.ArrayList::class.java, java.util.LinkedList::class.java,
        )
        val SETS: Set<Class<*>> = setOf(
            Set::class.java, java.util.HashSet::class.java, java.util.LinkedHashSet::class.java, java.util.SortedSet::class.java,
            java.util.NavigableSet::class.java, java.util.TreeSet::class.java,
        )
        val MAPS: Set<Class<*>> = setOf(
            Map::class.java, java.util.HashMap::class.java, java.util.LinkedHashMap::class.java, java.util.SortedMap::class.java,
            java.util.NavigableMap::class.java, java.util.TreeMap::class.java, java.util.concurrent.ConcurrentHashMap::class.java,
        )
    }
}
