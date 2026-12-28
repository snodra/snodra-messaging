package com.damoreira.snodra.messaging.kafka

import com.damoreira.snodra.messaging.eventstore.Delivery
import com.damoreira.snodra.messaging.eventstore.EventHeaders
import com.damoreira.snodra.messaging.eventstore.EventStoreException
import com.damoreira.snodra.messaging.eventstore.OutgoingEvent
import com.damoreira.snodra.messaging.eventstore.ResetTarget
import com.damoreira.snodra.messaging.eventstore.Subscription
import com.damoreira.snodra.messaging.eventstore.SubscriptionSpec
import com.damoreira.snodra.messaging.test.SnodraContainers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.GroupNotEmptyException
import org.apache.kafka.common.errors.RebalanceInProgressException
import org.apache.kafka.common.errors.UnknownMemberIdException
import org.apache.kafka.common.header.internals.RecordHeader
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit

/** The Kafka event store on a real broker, beyond what the conformance kit asks: throughput and the admin's edges. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaEventStoreBrokerTest {
    private val kafka = SnodraContainers.kafkaBroker()
    private val store by lazy { KafkaEventStore(KafkaEventStoreSettings(bootstrapServers = kafka.bootstrapServers)) }

    @BeforeAll
    fun start() = kafka.start()

    @AfterAll
    fun stop() {
        store.close()
        kafka.stop()
    }

    private fun topic(partitions: Int): String {
        val name = "snodra.broker." + UUID.randomUUID().toString().replace("-", "")
        Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers)).use {
            it.createTopics(listOf(NewTopic(name, partitions, 1.toShort()))).all().get(30, TimeUnit.SECONDS)
        }
        return name
    }

    /**
     * A reader that acknowledges at once must not wait on the queue: 10 000 events through a subscription well above the
     * 1 000 events a second that holding every partition until the queue was empty (a 100 ms poll per batch of 100) allowed.
     * A throughput floor: tagged `throughput`, run alone with `./gradlew throughputTest` (it timed out once on a shared runner).
     */
    @Test
    @Tag("throughput")
    fun `a subscription that acknowledges at once reads thousands of events a second`() = runBlocking {
        val source = topic(2)
        val total = 10_000
        KafkaProducer(
            mapOf<String, Any>("bootstrap.servers" to kafka.bootstrapServers, "linger.ms" to 5), StringSerializer(), ByteArraySerializer(),
        ).use { producer ->
            repeat(total) { n ->
                val record = ProducerRecord<String, ByteArray>(source, "k${n % 50}", """{"n":$n}""".toByteArray())
                record.headers().add(RecordHeader(EventHeaders.ID, "e$n".toByteArray()))
                producer.send(record)
            }
            producer.flush()
        }
        val subscription = store.subscribe(SubscriptionSpec("throughput.${UUID.randomUUID()}", source))
        var received = 0
        var startedAt = 0L
        withTimeout(120_000) {
            while (received < total) {
                val event = subscription.next()
                if (event is Delivery) {
                    if (received == 0) startedAt = System.nanoTime()
                    subscription.ack(event.segment, event.position)
                    received++
                }
            }
        }
        val seconds = (System.nanoTime() - startedAt) / 1e9
        val rate = total / seconds
        subscription.close()
        assertTrue(rate > 3_000, "at least 3 000 events/s, was ${rate.toLong()} ($total events in ${"%.2f".format(seconds)} s)")
    }

    @Test
    fun `a partition named twice under two spellings is invalid, an empty apply does nothing, and next after close says closed`() = runBlocking {
        val source = topic(2)
        val spec = SubscriptionSpec("admin.${UUID.randomUUID()}", source)
        val admin = store.admin(spec)
        val twice = runCatching { admin.plan(ResetTarget.Positions(mapOf("1" to "0", "01" to "0"))) }.exceptionOrNull()
        assertTrue(twice is EventStoreException.Invalid, "1 and 01 name one partition: $twice")
        admin.apply(emptyList())
        assertEquals(listOf("0", "1"), admin.plan(ResetTarget.Earliest).map { it.segment })
        store.publish(event(source, 7))
        // "00" and "+0" would read as 0, a position the segments have: refused for their form, not their place.
        for (position in listOf("007", "+5", "-1", "", "00", "+0")) {
            val refused = runCatching { admin.plan(ResetTarget.Positions(mapOf("0" to position, "1" to position))) }.exceptionOrNull()
            assertTrue(refused is EventStoreException.Invalid, "position \"$position\": $refused")
        }
        assertEquals(listOf("0", "0"), admin.plan(ResetTarget.Positions(mapOf("0" to "0", "1" to "0"))).map { it.from })

        val subscription = store.subscribe(spec)
        subscription.close()
        val error = assertThrows(EventStoreException.Failed::class.java) { runBlocking { subscription.next() } }
        assertTrue(error.message!!.contains("closed"), error.message)
    }

    /**
     * The admin checks the group's members before it moves offsets, so the kit's refusal never reaches the broker. The broker must
     * refuse too (the window between the check and the commit): an outside offset commit while the group has a member fails with
     * one of the errors the admin reads as [EventStoreException.SubscribersActive].
     */
    @Test
    fun `the broker refuses an outside offset commit while the group has a member`() = runBlocking {
        val source = topic(1)
        store.publish(event(source, 1))
        val spec = SubscriptionSpec("refusal.${UUID.randomUUID()}", source)
        val subscription = store.subscribe(spec)
        try {
            withTimeout(30_000) { while (subscription.next() !is Delivery) Unit }
            until("a member in the group") { store.admin(spec).members().isNotEmpty() }
            val partition = TopicPartition(source, 0)
            Admin.create(mapOf(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to kafka.bootstrapServers)).use { admin ->
                fun committed() = admin.listConsumerGroupOffsets(spec.name).partitionsToOffsetAndMetadata()
                    .get(30, TimeUnit.SECONDS)[partition]?.offset()
                val before = committed()
                val refused = runCatching {
                    admin.alterConsumerGroupOffsets(spec.name, mapOf(partition to OffsetAndMetadata(0)))
                        .all().get(30, TimeUnit.SECONDS)
                }.exceptionOrNull()
                val cause = (refused as? ExecutionException)?.cause
                assertTrue(
                    cause is UnknownMemberIdException || cause is GroupNotEmptyException || cause is RebalanceInProgressException,
                    "the broker refuses the commit with a member present: $refused",
                )
                assertEquals(before, committed(), "the refused commit moved the group's offset")
            }
        } finally {
            subscription.close()
        }
    }

    private fun event(source: String, n: Int) = OutgoingEvent(
        source, "e$n", "t", "k$n", mapOf(EventHeaders.TYPE to "t", EventHeaders.ID to "e$n"), """{"n":$n}""".toByteArray(),
    )

    private suspend fun lagOf(subscription: Subscription): Long? {
        val lags = subscription.segments().map { it.lag }
        return if (lags.isEmpty() || lags.any { it == null }) null else lags.sumOf { it!! }
    }

    private suspend fun until(what: String, done: suspend () -> Boolean) {
        withTimeout(30_000) { while (!done()) delay(50) }
    }

    @Test
    fun `the lag of a paused subscription follows the topic, also when it was paused before its first fetch`() = runBlocking {
        val source = topic(2)
        repeat(5) { store.publish(event(source, it)) }

        val subscription = store.subscribe(SubscriptionSpec("lag.${UUID.randomUUID()}", source))
        var read = 0
        withTimeout(30_000) {
            while (read < 5) {
                val next = subscription.next()
                if (next is Delivery) {
                    subscription.ack(next.segment, next.position)
                    read++
                }
            }
        }
        until("lag 0") { lagOf(subscription) == 0L }
        subscription.pause()
        repeat(7) { store.publish(event(source, 100 + it)) }
        until("the lag grown by the 7 events published while paused") { lagOf(subscription) == 7L }
        subscription.close()

        // A subscription paused before it fetched anything: nothing fetched, yet the lag is the backlog.
        val fresh = store.subscribe(SubscriptionSpec("lag.${UUID.randomUUID()}", source))
        fresh.pause()
        until("the backlog of 12 as the lag") { lagOf(fresh) == 12L }
        fresh.close()
    }
}
