package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidContractException
import com.fasterxml.jackson.annotation.JsonProperty
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.math.BigDecimal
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
 * | `String`, `Char` | `{"type":"string"}` |
 * | `Byte`, `Short`, `Int`, `Long`, unsigned integers, `BigInteger` | `{"type":"integer"}` |
 * | `Float`, `Double`, `BigDecimal` | `{"type":"number"}` |
 * | `Boolean` | `{"type":"boolean"}` |
 * | `Instant`, `OffsetDateTime`, `ZonedDateTime` | `{"type":"string","format":"date-time"}` |
 * | `UUID` | `{"type":"string","format":"uuid"}` |
 * | `ByteArray` | `{"type":"string","contentEncoding":"base64"}` |
 * | `List<X>`, `Collection<X>`, `Array<X>`, primitive arrays | `{"type":"array","items":X}` |
 * | `Set<X>` | the same with `"uniqueItems":true` |
 * | `Map<String, X>` | `{"type":"object","additionalProperties":X}` |
 * | an enum | `{"type":"string","enum":[…]}` in declaration order |
 * | a class | `{"type":"object","properties":…,"required":…}` |
 * | `JsonNode`, `Any` | `{}` |
 * | nullable `X` | `{"anyOf":[X,{"type":"null"}]}` |
 *
 * The properties of a class are its primary constructor parameters that [mapper] serializes, under the name the mapper
 * writes (so `@JsonProperty`, `@JsonIgnore` and a naming strategy are honoured). A parameter is optional, that is left
 * out of `required`, when it is nullable or has a default value. `required` is sorted and omitted when empty, and a
 * class without properties is just `{"type":"object"}`. Type parameters of generic classes are bound to the type
 * arguments at the use site. A recursive type, a class without a primary constructor and any type outside the table
 * fail with [InvalidContractException].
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
     * A top level `JsonNode` or `Any` is `{"$schema":…,"title":…}`; a top level `Unit` is an empty object.
     *
     * @throws InvalidContractException when the type is recursive or uses anything outside the supported subset
     */
    fun schemaOf(type: KType, title: String, version: Int = 1): String {
        val ctx = Ctx(title, version)
        val body = schemaFor(ref(type, emptyMap()).copy(nullable = false), ctx, emptyList())
        return canonicalText(document(title, body))
    }

    /**
     * The canonical response document of a subscription query: an object whose `$defs` hold the schemas `initial` and
     * `update` as nested schemas (no `$schema`, no `title`).
     */
    fun subscriptionSchemaOf(initial: KType?, update: KType?, title: String, version: Int = 1): String {
        val ctx = Ctx(title, version)
        fun nested(type: KType?, name: String): Any? =
            schemaFor(type?.let { ref(it, emptyMap()).copy(nullable = false) } ?: ANY, ctx, listOf(name))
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

    private fun schemaFor(ref: Ref?, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val target = ref ?: ANY
        val schema = nonNullSchema(target, ctx, path)
        return if (target.nullable) linkedMapOf("anyOf" to listOf(schema, mapOf("type" to "null"))) else schema
    }

    private fun nonNullSchema(ref: Ref, ctx: Ctx, path: List<String>): Map<String, Any?> {
        val klass = ref.klass ?: unsupported(ctx, path, "has the type ${ref.describe()}, which cannot be resolved to a concrete type")
        val java = klass.java
        return when {
            klass == String::class || klass == Char::class || klass == CharSequence::class -> TYPE_STRING
            klass in INTEGERS -> TYPE_INTEGER
            klass in NUMBERS -> TYPE_NUMBER
            klass == Boolean::class -> TYPE_BOOLEAN
            klass in TIMESTAMPS -> mapOf("type" to "string", "format" to "date-time")
            klass == UUID::class -> mapOf("type" to "string", "format" to "uuid")
            klass == ByteArray::class -> mapOf("type" to "string", "contentEncoding" to "base64")
            klass == Any::class || JsonNode::class.java.isAssignableFrom(java) -> emptyMap()
            klass == Unit::class -> TYPE_OBJECT
            java.isEnum -> enumSchema(java)
            java.isArray -> arraySchema(ref, ctx, path, unique = false)
            java in SETS -> arraySchema(ref, ctx, path, unique = true)
            java in LISTS -> arraySchema(ref, ctx, path, unique = false)
            java in MAPS -> mapSchema(ref, ctx, path)
            Iterable::class.java.isAssignableFrom(java) || Map::class.java.isAssignableFrom(java) ->
                unsupported(ctx, path, "has the collection type ${klass.qualifiedName}; use List, Set or Map")
            else -> objectSchema(ref, klass, ctx, path)
        }
    }

    private fun enumSchema(java: Class<*>): Map<String, Any?> {
        val values = java.enumConstants.map { constant ->
            val name = (constant as Enum<*>).name
            java.getField(name).getAnnotation(JsonProperty::class.java)?.value?.takeIf { it.isNotEmpty() } ?: name
        }
        return linkedMapOf("type" to "string", "enum" to values)
    }

    private fun arraySchema(ref: Ref, ctx: Ctx, path: List<String>, unique: Boolean): Map<String, Any?> {
        val element: Ref? = when (ref.klass) {
            IntArray::class, LongArray::class, ShortArray::class -> Ref(Long::class, emptyList(), false)
            DoubleArray::class, FloatArray::class -> Ref(Double::class, emptyList(), false)
            BooleanArray::class -> Ref(Boolean::class, emptyList(), false)
            CharArray::class -> Ref(String::class, emptyList(), false)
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
            unsupported(ctx, path, "is recursive: ${klass.qualifiedName} contains itself, and a recursive type has no finite schema", recursive = true)
        }
        if (ctx.stack.size >= MAX_NESTING) {
            unsupported(ctx, path, "is recursive: ${klass.qualifiedName} expands without end", recursive = true)
        }
        if (klass.isValue) unsupported(ctx, path, "has the value class ${klass.qualifiedName}")
        if (klass.objectInstance != null) return TYPE_OBJECT
        val constructor = klass.primaryConstructor
            ?: unsupported(ctx, path, "has the unsupported type ${klass.qualifiedName}: it is not in the supported subset and has no primary constructor to read properties from")
        val env = klass.typeParameters.mapIndexed { index, parameter -> parameter to (ref.args.getOrNull(index) ?: ANY) }.toMap()
        val wireNames = wireNames(klass.java)
        ctx.stack.addLast(key)
        try {
            val properties = linkedMapOf<String, Any?>()
            val required = sortedSetOf(CODE_POINT_ORDER)
            for (parameter in constructor.parameters) {
                val name = parameter.name ?: continue
                val wire = wireNames[name] ?: continue
                val field = ref(parameter.type, env)
                properties[wire] = schemaFor(field, ctx, path + name)
                if (!field.nullable && !parameter.isOptional) required += wire
            }
            val schema = linkedMapOf<String, Any?>("type" to "object")
            if (properties.isNotEmpty()) schema["properties"] = properties
            if (required.isNotEmpty()) schema["required"] = required.toList()
            return schema
        } finally {
            ctx.stack.removeLast()
        }
    }

    /** Constructor parameter name to the wire name of the property the mapper writes for it; unwritten ones are absent. */
    private fun wireNames(java: Class<*>): Map<String, String> {
        val type = mapper.constructType(java)
        val introspector = mapper.serializationConfig().classIntrospectorInstance()
        val description = introspector.introspectForSerialization(type, introspector.introspectClassAnnotations(type))
        return description.findProperties().filter { it.couldSerialize() }.associate { it.internalName to it.name }
    }

    private fun unsupported(ctx: Ctx, path: List<String>, what: String, recursive: Boolean = false): Nothing {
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
