package com.damoreira.snodra.conformance

import com.damoreira.snodra.messaging.hub.HubNotice
import com.damoreira.snodra.messaging.hub.HubNoticeListener
import org.springframework.stereotype.Component
import tools.jackson.databind.node.ArrayNode

/** The hub notices this instance received, for `conformance.View`: the newest [MAX], oldest first. */
@Component
class Notices : HubNoticeListener {
    private val received = ArrayDeque<HubNotice>()

    override fun onNotice(notice: HubNotice) = synchronized(received) {
        received.addLast(notice)
        while (received.size > MAX) received.removeFirst()
    }

    /** Each as `{kind, type, payloadVersion, responseVersion, event, message}`, `kind` in lower case. */
    fun view(): ArrayNode = json.arrayNode().apply {
        synchronized(received) { received.toList() }.forEach { n ->
            add(
                json.objectNode()
                    .put("kind", n.kind.label)
                    .put("type", n.type)
                    .put("payloadVersion", n.payloadVersion)
                    .put("responseVersion", n.responseVersion)
                    .put("event", n.event)
                    .put("message", n.message),
            )
        }
    }

    companion object {
        const val MAX = 16
    }
}
