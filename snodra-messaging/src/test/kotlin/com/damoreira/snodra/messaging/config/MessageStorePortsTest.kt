package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.eventstore.EventStore
import com.damoreira.snodra.messaging.eventstore.memory.MemoryEventStore
import com.damoreira.snodra.messaging.store.DeadLetterStore
import com.damoreira.snodra.messaging.store.MessageStore
import com.damoreira.snodra.messaging.store.ProcessorControlStore
import com.damoreira.snodra.messaging.store.memory.MemoryMessageStore
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A third party's store without the processor-control port, or without the dead-letter port in mode `collection`. */
private class PartialStore(
    private val inner: MemoryMessageStore = MemoryMessageStore(),
    private val control: Boolean = true,
    private val letters: Boolean = true,
) : MessageStore by inner {
    override val name: String = "partial"
    override val processorControl: ProcessorControlStore
        get() = if (control) inner.processorControl else throw UnsupportedOperationException("no processor control here")
    override val deadLetters: DeadLetterStore
        get() = if (letters) inner.deadLetters else throw NotImplementedError("no dead letters here")
}

/** A level-3 service needs the message store's processor control and, in dead-letter mode `collection`, its dead letters. */
class MessageStorePortsTest {
    private val runner = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(SnodraMessagingAutoConfiguration::class.java, EventsAutoConfiguration::class.java))
        .withUserConfiguration(EventHandlersConfig::class.java)
        .withBean(EventStore::class.java, { MemoryEventStore() })
        .withPropertyValues("snodra.messaging.service-name=orders", "snodra.messaging.type-prefix=test", "snodra.messaging.hub.enabled=false")

    private fun failure(store: MessageStore, vararg properties: String): String? {
        var messages: String? = null
        runner.withBean(MessageStore::class.java, { store }).withPropertyValues(*properties).run { context ->
            messages = context.startupFailure?.let { f -> generateSequence(f) { it.cause }.joinToString(" | ") { it.message.orEmpty() } }
        }
        return messages
    }

    @Test
    fun aStoreMissingTheControlOrDeadLetterPortFailsStartup() {
        val control = failure(PartialStore(control = false)).orEmpty()
        assertTrue("the message store 'partial' (PartialStore) has no processor-control port" in control, control)
        val letters = failure(PartialStore(letters = false)).orEmpty()
        assertTrue("the message store 'partial' (PartialStore) has no dead-letter port" in letters, letters)
        assertTrue("snodra.messaging.events.dead-letter.mode" in letters, letters)
    }

    @Test
    fun aStoreWithoutDeadLettersRunsInTheOtherModes() {
        for (mode in listOf("log")) { // event-store needs native-dead-letter, which the in-memory event store lacks
            assertNull(failure(PartialStore(letters = false), "snodra.messaging.events.dead-letter.mode=$mode"), mode)
        }
        assertNull(failure(PartialStore()))
    }
}
