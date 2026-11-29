package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.api.MessageType
import java.util.concurrent.ConcurrentHashMap
import kotlin.reflect.KClass

/** Resolves the wire name of a message class: the [MessageType] value, else `<typePrefix>.<SimpleName>`. */
class MessageTypeResolver(private val typePrefix: String) {
    private val requestVersions = ConcurrentHashMap<KClass<*>, RequestVersions>()

    fun typeNameOf(klass: KClass<*>): String =
        klass.java.getAnnotation(MessageType::class.java)?.value ?: "$typePrefix.${klass.simpleName}"

    /**
     * The contract version of a message class: [MessageType.version], or 1 without the annotation.
     *
     * @throws InvalidContractException when the declared version is below 1
     */
    fun versionOf(klass: KClass<*>): Int {
        val version = klass.java.getAnnotation(MessageType::class.java)?.version ?: return 1
        if (version < 1) {
            throw InvalidContractException(
                "Message type '${typeNameOf(klass)}' declares version $version; a version is a positive integer (1 or more)",
            )
        }
        return version
    }

    /**
     * The version of the response a caller of the command, query, streaming query or subscription query [messageClass] expects:
     * the version of its reply type, item type or initial type, and 1 for one without a message type name (a plain data class,
     * `Unit`, a list). It is the response version of [MessageContracts.response], without generating a schema.
     *
     * @throws InvalidContractException when the declared version is below 1
     */
    fun responseVersionOf(messageClass: KClass<*>): Int =
        (ResponseTypes.responseKTypeOf(messageClass)?.classifier as? KClass<*>)?.let { versionOf(it) } ?: 1

    /**
     * The versions a request of [messageClass] carries in its two headers ([SchemaVersionHeaders]): its own version and the
     * response version it expects. Remembered per class.
     *
     * @throws InvalidContractException when either declared version is below 1
     */
    fun requestVersionsOf(messageClass: KClass<*>): RequestVersions =
        requestVersions[messageClass] ?: RequestVersions(versionOf(messageClass), responseVersionOf(messageClass)).also { requestVersions[messageClass] = it }
}
