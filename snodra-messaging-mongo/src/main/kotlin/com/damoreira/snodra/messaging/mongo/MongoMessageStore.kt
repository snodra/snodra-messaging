package com.damoreira.snodra.messaging.mongo

import com.damoreira.snodra.messaging.DurationText
import com.mongodb.MongoException
import com.mongodb.client.MongoCollection
import com.damoreira.snodra.messaging.store.DeadLetterStore
import com.damoreira.snodra.messaging.store.ExternalCallStore
import com.damoreira.snodra.messaging.store.MessageStore
import com.damoreira.snodra.messaging.store.OutboxStore
import com.damoreira.snodra.messaging.store.ProcessedEventStore
import com.damoreira.snodra.messaging.store.ProcessorControlStore
import com.damoreira.snodra.messaging.store.SagaStores
import org.bson.Document
import org.springframework.data.mongodb.MongoTransactionManager
import org.springframework.data.mongodb.core.MongoExceptionTranslator
import org.springframework.data.mongodb.core.MongoTemplate
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.support.TransactionSynchronizationManager
import java.time.Clock
import java.time.Duration

/** How long MongoDB keeps what the library expires through TTL indexes (the defaults of `snodra.messaging.*.retention`). */
data class MongoStoreSettings(
    /** Sent `outbox` documents. */
    val outboxRetention: Duration = Duration.ofDays(7),
    /** `processed_events` documents. */
    val idempotencyRetention: Duration = Duration.ofDays(30),
    /** `external_calls` documents. */
    val externalCallRetention: Duration = Duration.ofDays(30),
    /** Ended `sagas`. */
    val sagaEndedRetention: Duration = Duration.ofDays(30),
    /** Dispatched `saga_dispatch` entries. */
    val sagaDispatchRetention: Duration = Duration.ofDays(7),
    /** Fired or cancelled `deadlines`. */
    val deadlineRetention: Duration = Duration.ofDays(7),
    /** What failed for good: `saga_dispatch` entries given up on and parked `saga_failures`. */
    val failedRetention: Duration = Duration.ofDays(30),
) {
    init {
        // Each becomes a TTL index of whole seconds (rounded down), and MongoDB's expireAfterSeconds is a 32-bit integer.
        for ((property, retention) in listOf(
            "snodra.messaging.outbox.retention" to outboxRetention,
            "snodra.messaging.idempotency.retention" to idempotencyRetention,
            "snodra.messaging.external.calls.retention" to externalCallRetention,
            "snodra.messaging.sagas.ended-retention" to sagaEndedRetention,
            "snodra.messaging.sagas.dispatch-retention" to sagaDispatchRetention,
            "snodra.messaging.deadlines.retention" to deadlineRetention,
            "snodra.messaging.sagas.failed-retention" to failedRetention,
        )) {
            require(retention.seconds <= MAX_TTL_SECONDS) {
                "$property must be at most ${MAX_TTL_SECONDS}s (MongoDB's expireAfterSeconds is a 32-bit integer), was ${DurationText.of(retention)}"
            }
        }
    }

    companion object {
        /** The longest TTL MongoDB takes: `expireAfterSeconds` is a 32-bit integer. */
        const val MAX_TTL_SECONDS: Long = Int.MAX_VALUE.toLong()
    }
}

/**
 * The [MessageStore] on MongoDB: the collections `outbox`, `processed_events`, `dead_letters`,
 * `processor_control`, `external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines` and `saga_failures`,
 * with the documents the library has always written. A replica set is needed for transactions.
 *
 * Writes that join the caller's transaction go through the [MongoTemplate]'s session-aware database; the writes that must
 * commit on their own (dead letters, processor control) go through the factory's plain database, which a Spring
 * transaction never binds. Times are stamped with [clock].
 */
class MongoMessageStore(
    private val mongo: MongoTemplate,
    override val transactions: PlatformTransactionManager = MongoStoreTransactionManager(mongo.mongoDatabaseFactory),
    internal val settings: MongoStoreSettings = MongoStoreSettings(),
    clock: Clock = Clock.systemUTC(),
) : MessageStore {
    override val name: String = NAME

    override val outbox: OutboxStore = MongoOutboxStore(mongo, clock)

    override val processedEvents: ProcessedEventStore = MongoProcessedEventStore(mongo)

    override val deadLetters: DeadLetterStore = MongoDeadLetterStore(mongo, clock)

    override val processorControl: ProcessorControlStore = MongoProcessorControlStore(mongo, clock)

    override val externalCalls: ExternalCallStore = MongoExternalCallStore(mongo)

    override val sagas: SagaStores = mongoSagaStores(mongo)

    /** Creates the indexes of every collection above (idempotent): the relay's, the TTL ones, the saga routing ones. */
    fun ensureIndexes() = MongoIndexes.ensure(mongo, settings)

    /** The store's schema is its indexes ([ensureIndexes]). */
    override fun initSchema() = ensureIndexes()

    /**
     * With `snodra.messaging.store.init-schema` off: fails naming every index that is missing or differs (by name, with its keys,
     * uniqueness, partial filter and TTL), a TTL that differs from the configured retention included.
     */
    override fun checkSchema() = MongoIndexes.check(mongo, settings)

    companion object {
        /** The message store's name (`snodra.messaging.store.type=mongo`). */
        const val NAME = "mongo"
    }
}

/**
 * The collection a write joining the caller's transaction goes to: the session-aware database of the template. A transaction
 * active on the thread that is not on this template's database (another MongoDB store's, another database's, a JDBC or JPA
 * manager's) is refused ([IllegalStateException]), as the SQL store refuses one that does not hold its connection: the write
 * would otherwise run outside it and commit whatever the caller's transaction does. From an ended transaction's completion
 * callbacks (synchronization no longer active) the write commits on its own.
 */
internal fun MongoTemplate.joined(name: String): MongoCollection<Document> {
    check(
        !TransactionSynchronizationManager.isActualTransactionActive() || !TransactionSynchronizationManager.isSynchronizationActive() ||
            TransactionSynchronizationManager.hasResource(mongoDatabaseFactory),
    ) {
        "A transaction is active, but it is not the MongoDB message store's: the outbox and the markers would not commit or roll back " +
            "with it. Run the store's writes under its own MongoTransactionManager (the store's transactions), over the same MongoDatabaseFactory."
    }
    return getCollection(name)
}

/** The collection a write that commits on its own goes to: the factory's plain database, never bound to a transaction. */
internal fun MongoTemplate.independent(name: String): MongoCollection<Document> = mongoDatabaseFactory.mongoDatabase.getCollection(name)

private val translator = MongoExceptionTranslator()

/**
 * Runs [block], translating a driver exception as the template does (a duplicate key: Spring's `DuplicateKeyException`),
 * except that a write conflict of two transactions (`WriteConflict`, or any error labelled `TransientTransactionError`) is a
 * `TransientMongoDbException`, whatever kind of write it was: the transient failure a caller retries (the same rule as
 * [MongoStoreTransactionManager] at commit).
 */
internal fun <T> translated(block: () -> T): T = try {
    block()
} catch (e: MongoException) {
    throw transient(e) ?: translator.translateExceptionIfPossible(e) ?: e
} catch (e: RuntimeException) {
    throw translator.translateExceptionIfPossible(e) ?: e
}
