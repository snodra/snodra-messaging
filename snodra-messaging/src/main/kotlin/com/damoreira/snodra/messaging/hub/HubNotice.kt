package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.server.v1.Notice
import com.damoreira.snodra.server.v1.NoticeKind
import java.time.Instant

/** What a hub notice is about (`Notice.kind`). */
enum class HubNoticeKind(val label: String) {
    /** A contract this instance sends or serves is deprecated. */
    DEPRECATED("deprecated"),

    /** A contract this instance registered breaks its type's compatibility policy. */
    INCOMPATIBLE("incompatible"),

    /** A kind this library does not know (a later hub), or none. */
    UNKNOWN("unknown"),
    ;

    companion object {
        fun of(value: Int): HubNoticeKind = when (value) {
            NoticeKind.NOTICE_KIND_DEPRECATED_VALUE -> DEPRECATED
            NoticeKind.NOTICE_KIND_INCOMPATIBLE_VALUE -> INCOMPATIBLE
            else -> UNKNOWN
        }
    }
}

/**
 * The hub told this instance something about a contract it uses (`ServerMessage.notice`, sent by hubs with the snodra-catalog
 * add-on): informational, the instance keeps working. [responseVersion] is 0 for an event contract ([event]); [retireAt] is null
 * without a retirement date (a `retire_at_ms` of 0 or less, or past 9999-12-31T23:59:59.999Z, [MAX_RETIRE_AT_MS]). [hubId] is the
 * hub that sent it (its target before the stream's `RegisterAck`). [payloadVersion] and [responseVersion] are the wire's `uint32`
 * read as `Int`: a version above 2^31 − 1 (never used in practice) reads negative.
 */
data class HubNotice(
    val kind: HubNoticeKind,
    val type: String,
    val payloadVersion: Int,
    val responseVersion: Int,
    val event: Boolean,
    val message: String,
    val retireAt: Instant?,
    val hubId: String,
) {
    companion object {
        /** 9999-12-31T23:59:59.999Z in epoch milliseconds: a later `retire_at_ms` is no retirement date, as in every library. */
        const val MAX_RETIRE_AT_MS = 253_402_300_799_999L

        internal fun of(notice: Notice, hubId: String) = HubNotice(
            kind = HubNoticeKind.of(notice.kindValue),
            type = notice.type,
            payloadVersion = notice.payloadVersion,
            responseVersion = notice.responseVersion,
            event = notice.event,
            message = notice.message,
            retireAt = notice.retireAtMs.takeIf { it in 1..MAX_RETIRE_AT_MS }?.let(Instant::ofEpochMilli),
            hubId = hubId,
        )
    }
}

/**
 * Hears every hub notice ([HubNotice]); define one or more as Spring beans. Called in arrival order from one lane of the library,
 * never from the stream's read loop: a listener that blocks holds up only the notices behind it, and one that throws is logged and
 * the next notice is delivered as usual.
 */
fun interface HubNoticeListener {
    fun onNotice(notice: HubNotice)
}
