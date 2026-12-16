package com.damoreira.snodra.messaging.eventstore

/**
 * The canonical decimal positions every official event store uses: ASCII digits only, no sign, no leading zero (`0` itself
 * excepted), at most 2^63-1. One position has exactly one text, so `"007"` or `"+5"` is never read as `7` or `5`.
 */
object DecimalPositions {
    /** [text] as a canonical decimal position, else null. */
    fun parseOrNull(text: String): Long? =
        text.takeIf { it.isNotEmpty() && it.all { c -> c in '0'..'9' } && (it == "0" || it[0] != '0') }?.toLongOrNull()

    /** [text] as a canonical decimal position of an offset-based store, else [EventStoreException.Invalid] saying what one is. */
    fun offset(text: String): Long = parseOrNull(text)
        ?: throw EventStoreException.Invalid("position \"$text\" is not an offset (a decimal number from 0 to ${Long.MAX_VALUE}, no leading zero)")
}
