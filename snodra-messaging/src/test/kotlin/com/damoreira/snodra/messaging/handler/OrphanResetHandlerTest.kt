package com.damoreira.snodra.messaging.handler

import com.damoreira.snodra.messaging.config.EventsAutoConfiguration
import com.damoreira.snodra.messaging.config.ExternalAutoConfiguration
import com.damoreira.snodra.messaging.config.HubAutoConfiguration
import com.damoreira.snodra.messaging.config.MemoryStoresAutoConfiguration
import com.damoreira.snodra.messaging.config.SagaAutoConfiguration
import com.damoreira.snodra.messaging.config.SnodraMessagingAutoConfiguration
import com.damoreira.snodra.messaging.fixtures.Happened
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@ProcessingGroup("audit")
class OrphanAuditReset {
    @ResetHandler fun clear() {}
}

class OrphanDefaultReset {
    @ResetHandler fun clear() {}
}

@ProcessingGroup("audit")
class AuditWithReset {
    @EventHandler fun on(event: Happened) {}
    @ResetHandler fun clear() {}
}

/** A reset handler whose processor runs nothing would never run: the startup fails naming the processor (writing-a-library.md, Processor rules at startup). */
class OrphanResetHandlerTest {
    private val runner = ApplicationContextRunner()
        .withConfiguration(
            AutoConfigurations.of(
                SnodraMessagingAutoConfiguration::class.java,
                MemoryStoresAutoConfiguration::class.java,
                HubAutoConfiguration::class.java,
                EventsAutoConfiguration::class.java,
                SagaAutoConfiguration::class.java,
                ExternalAutoConfiguration::class.java,
                TransactionAutoConfiguration::class.java,
            ),
        )
        .withPropertyValues(
            "snodra.messaging.service-name=orders",
            "snodra.messaging.type-prefix=test",
            "snodra.messaging.hub.enabled=false",
            "snodra.messaging.store.type=memory",
            "snodra.messaging.event-store=memory",
        )

    private fun failure(bean: Class<*>): String {
        var message: String? = null
        runner.withBean(bean).run { context -> message = generateSequence(assertNotNull(context.startupFailure)) { it.cause }.joinToString(" | ") { it.message.orEmpty() } }
        return message!!
    }

    @Test fun anOrphanResetHandlerFailsStartup() {
        val named = failure(OrphanAuditReset::class.java)
        assertTrue("'audit'" in named && "OrphanAuditReset.clear" in named, named)
        val default = failure(OrphanDefaultReset::class.java)
        assertTrue("'default'" in default && "OrphanDefaultReset.clear" in default, default)
    }

    @Test fun aResetHandlerBesideAnEventHandlerStarts() {
        runner.withBean(AuditWithReset::class.java).run { context -> assertNull(context.startupFailure) }
    }
}
