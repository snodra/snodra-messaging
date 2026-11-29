package com.damoreira.snodra.messaging.codec

/**
 * The reserved headers that name the contract versions of a request, and of an event: `snodra-schema-version` (the version of
 * the request or event type) and `snodra-response-schema-version` (the version of the response the caller expects). Every
 * request the library sends carries both, every event it publishes carries the first, always explicit (also for version 1).
 */
object SchemaVersionHeaders {
    /** The version of the payload: of the request type, or of the event type. */
    const val PAYLOAD = "snodra-schema-version"

    /** The version of the response the caller expects. */
    const val RESPONSE = "snodra-response-schema-version"

    /** The names a caller cannot give through `SendOptions.headers`, lower case. */
    val RESERVED: Set<String> = setOf(PAYLOAD, RESPONSE)

    /**
     * The version [headers] name under [name]: 1 when the header is absent, `null` when it is malformed. A version is ASCII
     * decimal digits without a sign, a leading zero or white space (`[1-9][0-9]*`) that fits an unsigned 32-bit integer.
     */
    fun read(headers: Map<String, String>, name: String = PAYLOAD): Long? {
        val value = headers[name] ?: return 1
        if (value.isEmpty() || value.length > 10 || value[0] !in '1'..'9' || !value.all { it in '0'..'9' }) return null
        return value.toLong().takeIf { it <= MAX_VERSION }
    }

    /**
     * [read] as an `Int`, for a version this library can declare (`@MessageType.version` is an `Int`): 1 when the header is **absent**
     * (an entry stored before the headers existed), and `null` when it is present but malformed, or names a version above
     * `Int.MAX_VALUE`, which no class of this library has. A caller that stored the header must not send such an entry as version 1: that
     * could route it to a handler of another shape.
     */
    fun readInt(headers: Map<String, String>, name: String = PAYLOAD): Int? =
        read(headers, name)?.takeIf { it <= Int.MAX_VALUE }?.toInt()

    /** The largest version a header can name: an unsigned 32-bit integer. */
    const val MAX_VERSION: Long = 4_294_967_295L
}

/** The contract versions a request carries: the [payload] version of the request type and the [response] version it expects. */
data class RequestVersions(val payload: Int, val response: Int) {
    /** Both headers, explicit. */
    fun headers(): Map<String, String> =
        linkedMapOf(SchemaVersionHeaders.PAYLOAD to payload.toString(), SchemaVersionHeaders.RESPONSE to response.toString())

    companion object {
        /** Version 1 of both: what a request known only by its type name carries when nothing says otherwise. */
        val DEFAULT = RequestVersions(1, 1)
    }
}
