package com.damoreira.snodra.messaging.external

import com.damoreira.snodra.messaging.api.Event
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.events.LocalEventDispatcher
import com.damoreira.snodra.messaging.handler.Processors
import io.mockk.mockk
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import com.damoreira.snodra.messaging.store.ProcessedEventStore
import kotlin.test.assertTrue

@MessageType("rs.Thing")
data class RsThing(val id: String) : Event

/**
 * External source names that would collide with a marker family (`saga:`, `ingress:`, `failed:`,
 * `processor:`) are refused: a partner source at startup, a webhook source at the call.
 */
class ReservedSourceNamesTest {
    private val translator = ExternalRecordTranslator { null }

    @Test fun `a partner source named like a marker family fails the startup naming it`() {
        for (name in listOf("processor", "saga", "ingress", "failed")) {
            val e = assertThrows<IllegalStateException> {
                ExternalSources(
                    sources = mapOf(name to mockk<ExternalSourceProvider>(relaxed = true)),
                    translators = mapOf(name to translator),
                    dispatcher = mockk<LocalEventDispatcher>(relaxed = true),
                    codec = JsonCodec(), typeResolver = MessageTypeResolver("rs"),
                )
            }
            assertTrue(e.message!!.contains("external source '$name'"), e.message)
            assertTrue(e.message!!.contains("reserved"), e.message)
        }
    }

    @Test fun `a webhook source named like a marker family is refused`() {
        val ingress = ExternalEventIngress(mockk<LocalEventDispatcher>(relaxed = true), mockk<ProcessedEventStore>(relaxed = true), JsonCodec(), MessageTypeResolver("rs"))
        for (name in listOf("processor", "saga", "ingress", "failed")) {
            val e = assertThrows<IllegalArgumentException> { ingress.accept(name, "k-1", RsThing("1")) }
            assertTrue(e.message!!.contains(name) && e.message!!.contains("reserved"), e.message)
        }
    }

    @Test fun aFailedPrefixSourceIsRefused() {
        val ingress = ExternalEventIngress(mockk<LocalEventDispatcher>(relaxed = true), mockk<ProcessedEventStore>(relaxed = true), JsonCodec(), MessageTypeResolver("rs"))
        for (name in listOf("failed:x", "saga:1", "ingress:a:b", "processor:")) {
            val e = assertThrows<IllegalArgumentException>(name) { ingress.accept(name, "k-1", RsThing("1")) }
            assertTrue(e.message!!.contains("reserved"), e.message)
            val startup = assertThrows<IllegalStateException>(name) {
                ExternalSources(
                    sources = mapOf(name to mockk<ExternalSourceProvider>(relaxed = true)),
                    translators = mapOf(name to translator),
                    dispatcher = mockk<LocalEventDispatcher>(relaxed = true),
                    codec = JsonCodec(), typeResolver = MessageTypeResolver("rs"),
                )
            }
            assertTrue(startup.message!!.contains("reserved"), startup.message)
            assertTrue(Processors.isReservedSourceName(name), name)
        }
        for (name in listOf("failedx", "partner", "printer:failed", "sagas")) assertTrue(!Processors.isReservedSourceName(name), name)
    }
}
