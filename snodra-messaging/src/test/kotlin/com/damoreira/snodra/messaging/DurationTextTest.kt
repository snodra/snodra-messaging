package com.damoreira.snodra.messaging

import org.junit.jupiter.api.Test
import java.time.Duration
import kotlin.test.assertEquals

/** Durations in error and log texts (protocol.md, Durations in texts): an integer and a unit, the largest exact one. */
class DurationTextTest {
    @Test fun aDurationIsWrittenInItsLargestExactUnit() {
        val cases = listOf(
            Duration.ofMillis(300) to "300ms",
            Duration.ofSeconds(5) to "5s",
            Duration.ofMinutes(2) to "2m",
            Duration.ofSeconds(90) to "90s",
            Duration.ofMillis(1500) to "1500ms",
            Duration.ofHours(3) to "3h",
            Duration.ofMinutes(90) to "90m",
            Duration.ofDays(1) to "1d",
            Duration.ofHours(36) to "36h",
            Duration.ZERO to "0ms",
            Duration.ofNanos(400_000) to "0ms",
            Duration.ofNanos(1_400_000) to "1ms",
            Duration.ofMillis(10_000) to "10s",
            Duration.ofSeconds(600) to "10m",
            Duration.ofMillis(-300) to "-300ms",
        )
        for ((duration, text) in cases) assertEquals(text, DurationText.of(duration), duration.toString())
        assertEquals("250ms", DurationText.ofMillis(250))
        assertEquals("1m", DurationText.ofMillis(60_000))
    }
}
