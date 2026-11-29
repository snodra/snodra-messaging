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
 * for each (scope, type, version). At most [MAX_KEYS] keys are held per instance (a publisher can name any version, so the number of
 * distinct ones is not bounded by this service): when the table is full the instance logs one line saying so and stops adding, so a
 * further first skip is not reported; the keys it already holds go on working.
 */
class SkippedVersions(private val clock: Clock = Clock.systemUTC(), private val interval: Duration = Duration.ofMinutes(1)) {
    private val lock = Any()
    private val seen = HashSet<Triple<String, String, Long>>()
    private val last = HashMap<Triple<String, String, Long>, Long>()
    private var announcedFull = false

    /** True the first time (scope, type, version) is reported; false for a known one, and for a new one once the table is full. */
    fun first(scope: String, type: String, version: Long): Boolean = synchronized(lock) {
        val key = Triple(scope, type, version)
        if (key in seen) false else if (seen.size >= MAX_KEYS) false else seen.add(key)
    }

    /** True when (scope, type, version) was not reported within the last interval (it then counts as reported now); false for a new key once the table is full. */
    fun due(scope: String, type: String, version: Long): Boolean = synchronized(lock) {
        val key = Triple(scope, type, version)
        val now = clock.millis()
        val before = last[key]
        when {
            before == null && last.size >= MAX_KEYS -> false
            before == null || now - before >= interval.toMillis() -> { last[key] = now; true }
            else -> false
        }
    }

    /** Whether a new (scope, type, version) would be dropped: the table of that mode is full. */
    private fun full(table: Collection<*>) = table.size >= MAX_KEYS

    fun logOnce(log: Logger, scope: String, type: String, version: Long, message: String, vararg args: Any?) {
        if (first(scope, type, version)) log.info(message, *args) else announceIfFull(log, scope, type, version, seen)
    }

    fun logEvery(log: Logger, scope: String, type: String, version: Long, message: String, vararg args: Any?) {
        if (due(scope, type, version)) log.info(message, *args) else announceIfFull(log, scope, type, version, last.keys)
    }

    private fun announceIfFull(log: Logger, scope: String, type: String, version: Long, table: Collection<Triple<String, String, Long>>) {
        val announce = synchronized(lock) {
            if (announcedFull || !full(table) || Triple(scope, type, version) in table) false else { announcedFull = true; true }
        }
        if (announce) log.info("too many distinct skipped event versions; further first skips are not reported")
    }

    companion object {
        /** The most (scope, type, version) keys one instance holds. */
        const val MAX_KEYS = 1024
    }
}
