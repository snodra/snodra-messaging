package com.damoreira.snodra.messaging.mongo

import com.damoreira.snodra.messaging.store.OutboxEntry
import com.damoreira.snodra.messaging.store.ProcessedMarker
import com.damoreira.snodra.messaging.test.SnodraContainers
import com.mongodb.client.MongoClient
import com.mongodb.client.MongoClients
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.springframework.data.mongodb.MongoTransactionManager
import org.springframework.data.mongodb.core.MongoTemplate
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.AbstractPlatformTransactionManager
import org.springframework.transaction.support.DefaultTransactionStatus
import org.springframework.transaction.support.TransactionTemplate
import java.time.Duration
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * A transaction that is not the store's own (another MongoDB store's, or another transaction manager's) is refused, as the SQL
 * store refuses one that does not hold its connection: a write that ran outside the caller's transaction would break the rule.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MongoForeignTransactionTest {
    private val container = SnodraContainers.mongo()
    private lateinit var client: MongoClient

    @BeforeAll
    fun start() {
        container.start()
        client = MongoClients.create(container.connectionString + "/?directConnection=true")
    }

    @AfterAll
    fun stop() {
        client.close()
        container.stop()
    }

    private fun template() = MongoTemplate(SimpleMongoClientDatabaseFactory(client, "foreign_" + UUID.randomUUID().toString().replace("-", "")))

    private fun entry(id: String) =
        OutboxEntry(id, "t.Happened", "k", emptyMap(), """{"id":"$id"}""".toByteArray(), Instant.now().truncatedTo(ChronoUnit.MILLIS), 1)

    @Test
    fun anotherStoresTransactionIsRefused() = runBlocking {
        val store = MongoMessageStore(template()).also { it.ensureIndexes() }
        val otherTemplate = template()
        val other = MongoMessageStore(otherTemplate).also { it.ensureIndexes() }
        val managers: List<Pair<String, PlatformTransactionManager>> = listOf(
            "another MongoDB store's" to other.transactions,
            "another database's" to MongoTransactionManager(otherTemplate.mongoDatabaseFactory),
            "another transaction manager's" to OtherManager(),
        )
        for ((what, manager) in managers) {
            val refused = assertFailsWith<IllegalStateException>(what) {
                TransactionTemplate(manager).executeWithoutResult { runBlocking { store.outbox.append(entry("e-$what")) } }
            }
            assertTrue("it is not the MongoDB message store's" in refused.message!!, "$what: ${refused.message}")
            assertFailsWith<IllegalStateException>(what) {
                TransactionTemplate(manager).executeWithoutResult { runBlocking { store.processedEvents.record(ProcessedMarker("processor:default:$what", "t", Instant.now())) } }
            }
        }
        assertEquals(0L, store.outbox.pending(), "nothing was written outside the caller's transaction")
        // Its own transaction, and no transaction at all, still work.
        TransactionTemplate(store.transactions).executeWithoutResult { runBlocking { store.outbox.append(entry("own")) } }
        store.outbox.append(entry("alone"))
        assertEquals(listOf("alone", "own"), store.outbox.claim("relay", Duration.ofSeconds(30), 10).map { it.id }.sorted())
    }
}

/** A transaction manager of another resource (a JDBC or JPA one, say): it binds nothing the MongoDB store can join. */
private class OtherManager : AbstractPlatformTransactionManager() {
    override fun doGetTransaction(): Any = Any()
    override fun doBegin(transaction: Any, definition: TransactionDefinition) = Unit
    override fun doCommit(status: DefaultTransactionStatus) = Unit
    override fun doRollback(status: DefaultTransactionStatus) = Unit
}
