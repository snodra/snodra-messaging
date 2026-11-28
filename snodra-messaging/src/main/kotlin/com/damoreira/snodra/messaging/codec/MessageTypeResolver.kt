package com.damoreira.snodra.messaging.codec

import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.api.MessageType
import kotlin.reflect.KClass

/** Resolves the wire name of a message class: the [MessageType] value, else `<typePrefix>.<SimpleName>`. */
class MessageTypeResolver(private val typePrefix: String) {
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
}
