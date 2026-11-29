package com.damoreira.snodra.messaging.events

import org.slf4j.Logger
import java.time.Clock
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

/**
 * Tells an operator, without flooding the log, that records are being skipped because they name another version of their event type
 * than the one consumed here (for example after a replay or a reset that reads records of an older version).
 *
 * [logOnce] logs the first skip of each (scope, type, version) at info and never again; [logEvery] logs at most once per [interval]
 * for each (scope, type, version). The keys held are bounded by the number of distinct versions seen.
 */
class SkippedVersions(private val clock: Clock = Clock.systemUTC(), private val interval: Duration = Duration.ofMinutes(1)) {
    private val seen = ConcurrentHashMap.newKeySet<Triple<String, String, Long>>()
    private val last = ConcurrentHashMap<Triple<String, String, Long>, Long>()

    /** True the first time (scope, type, version) is reported. */
    fun first(scope: String, type: String, version: Long): Boolean = seen.add(Triple(scope, type, version))

    /** True when (scope, type, version) was not reported within the last interval; it then counts as reported now. */
    fun due(scope: String, type: String, version: Long): Boolean {
        val key = Triple(scope, type, version)
        val now = clock.millis()
        var due = false
        last.compute(key) { _, before ->
            if (before == null || now - before >= interval.toMillis()) { due = true; now } else before
        }
        return due
    }

    fun logOnce(log: Logger, scope: String, type: String, version: Long, message: String, vararg args: Any?) {
        if (first(scope, type, version)) log.info(message, *args)
    }

    fun logEvery(log: Logger, scope: String, type: String, version: Long, message: String, vararg args: Any?) {
        if (due(scope, type, version)) log.info(message, *args)
    }
}
