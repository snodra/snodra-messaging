package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.events.LocalEventDispatcher
import com.damoreira.snodra.messaging.events.OutboxPublisher
import com.damoreira.snodra.messaging.hub.HubBus
import com.damoreira.snodra.messaging.hub.HubChannelFactory
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.messaging.hub.HubNoticeListener
import com.damoreira.snodra.messaging.kafka.KafkaEventStoreAutoConfiguration
import com.damoreira.snodra.messaging.metrics.EventProcessorMetrics
import com.damoreira.snodra.messaging.metrics.MessagingMetrics
import com.damoreira.snodra.messaging.metrics.MicrometerMessagingMetrics
import com.damoreira.snodra.messaging.metrics.NoopMessagingMetrics
import com.damoreira.snodra.messaging.test.InProcessHub
import com.damoreira.snodra.server.v1.Notice
import com.damoreira.snodra.server.v1.NoticeKind
import com.damoreira.snodra.server.v1.ServerMessage
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** The messaging meters are registered when a `MeterRegistry` bean exists, and the components report to them. */
class MessagingMetricsAutoConfigurationTest {
    private val hub = InProcessHub().start()

    @AfterEach fun tearDown() = hub.close()

    private val runner = ApplicationContextRunner()
        .withConfiguration(
            AutoConfigurations.of(
                SnodraMessagingAutoConfiguration::class.java,
                HubAutoConfiguration::class.java,
                EventsAutoConfiguration::class.java,
                MessagingMetricsAutoConfiguration::class.java,
                TransactionAutoConfiguration::class.java,
                KafkaEventStoreAutoConfiguration::class.java,
            ),
        )
        .withUserConfiguration(MessageStoreMockConfig::class.java)
        .withBean("snodraHubChannelFactory", HubChannelFactory::class.java, { HubChannelFactory { hub.channel() } })
        .withPropertyValues(
            "snodra.messaging.service-name=orders",
            "snodra.messaging.type-prefix=test",
            "snodra.messaging.kafka.bootstrap-servers=localhost:9",
            "snodra.messaging.outbox.enabled=false",
        )

    private fun field(target: Any, name: String): Any? =
        target.javaClass.getDeclaredField(name).apply { isAccessible = true }.get(target)

    @Test fun `with a registry the components report to the Micrometer meters and the processor gauges are sampled`() {
        runner.withBean(SimpleMeterRegistry::class.java, { SimpleMeterRegistry() }).run { context ->
            assertEquals(null, context.startupFailure)
            val metrics = context.getBean(MessagingMetrics::class.java)
            assertIs<MicrometerMessagingMetrics>(metrics)
            assertSame(metrics, field(context.getBean(LocalEventDispatcher::class.java), "metrics"))
            assertSame(metrics, field(context.getBean(HubBus::class.java), "metrics"))
            assertTrue(context.getBean(EventProcessorMetrics::class.java).isRunning)
        }
    }

    @Test fun `the relay reports to them too`() {
        runner.withBean(SimpleMeterRegistry::class.java, { SimpleMeterRegistry() })
            .withPropertyValues("snodra.messaging.outbox.enabled=true", "snodra.messaging.events.consumer.enabled=false")
            .run { context ->
                assertEquals(null, context.startupFailure)
                assertSame(context.getBean(MessagingMetrics::class.java), field(context.getBean(OutboxPublisher::class.java), "metrics"))
                assertTrue(context.getBeansOfType(EventProcessorMetrics::class.java).isEmpty(), "no event processors, no processor gauges")
            }
    }

    @Test fun `without a registry nothing is registered and the components report nowhere`() {
        runner.run { context ->
            assertEquals(null, context.startupFailure)
            assertTrue(context.getBeansOfType(MessagingMetrics::class.java).isEmpty())
            assertTrue(context.getBeansOfType(EventProcessorMetrics::class.java).isEmpty())
            assertSame(NoopMessagingMetrics, field(context.getBean(LocalEventDispatcher::class.java), "metrics"))
            assertSame(NoopMessagingMetrics, field(context.getBean(HubBus::class.java), "metrics"))
        }
    }

    @Test fun `the hub sees the configured instance id, the one the metrics resource carries`() {
        runner.withPropertyValues("snodra.messaging.instance-id=pod-7").run { context ->
            assertEquals(null, context.startupFailure)
            assertEquals("pod-7", context.getBean(HubConnections::class.java).instanceId)
        }
        runner.run { context ->
            val id = context.getBean(SnodraMessagingProperties::class.java).instanceId
            java.util.UUID.fromString(id) // a fresh one when unset
            assertEquals(id, context.getBean(HubConnections::class.java).instanceId)
        }
    }

    @Test fun `every HubNoticeListener bean hears the hub's notices`() {
        val heard = java.util.concurrent.CopyOnWriteArrayList<String>()
        runner.withPropertyValues("snodra.messaging.instance-id=pod-7")
            .withBean("first", HubNoticeListener::class.java, { HubNoticeListener { heard += "first ${it.type}" } })
            .withBean("second", HubNoticeListener::class.java, { HubNoticeListener { heard += "second ${it.type}" } })
            .run { context ->
                assertEquals(null, context.startupFailure)
                kotlinx.coroutines.runBlocking { assertTrue(context.getBean(HubConnections::class.java).awaitRegistered(java.time.Duration.ofSeconds(5))) }
                hub.inject("pod-7", ServerMessage.newBuilder().setNotice(Notice.newBuilder().setKind(NoticeKind.NOTICE_KIND_DEPRECATED).setType("test.Ping")).build())
                org.awaitility.kotlin.await.atMost(java.time.Duration.ofSeconds(5)).until { heard.size == 2 }
                assertEquals(setOf("first test.Ping", "second test.Ping"), heard.toSet())
            }
    }

    @Test fun `an application's own MessagingMetrics bean replaces the Micrometer one`() {
        val own = object : MessagingMetrics {}
        runner.withBean(SimpleMeterRegistry::class.java, { SimpleMeterRegistry() })
            .withBean(MessagingMetrics::class.java, { own })
            .run { context ->
                assertEquals(null, context.startupFailure)
                assertSame(own, context.getBean(MessagingMetrics::class.java))
                assertSame(own, field(context.getBean(HubBus::class.java), "metrics"))
            }
    }
}
