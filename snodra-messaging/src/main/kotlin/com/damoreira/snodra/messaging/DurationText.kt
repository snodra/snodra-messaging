package com.damoreira.snodra.messaging

import java.time.Duration

/**
 * A duration as every official library writes it in an error or log text: an integer and a unit with no space, in the
 * largest unit among `ms`, `s`, `m`, `h` and `d` that holds it exactly (`300ms`, `5s`, `2m`, `90s`, `1d`). Zero, and
 * anything below 1 ms (truncated to whole milliseconds), is `0ms`.
 */
object DurationText {
    private val UNITS = listOf("d" to 86_400_000L, "h" to 3_600_000L, "m" to 60_000L, "s" to 1_000L)

    fun of(duration: Duration): String = ofMillis(duration.toMillis())

    fun ofMillis(millis: Long): String {
        if (millis == 0L) return "0ms"
        for ((unit, size) in UNITS) if (millis % size == 0L) return "${millis / size}$unit"
        return "${millis}ms"
    }
}
