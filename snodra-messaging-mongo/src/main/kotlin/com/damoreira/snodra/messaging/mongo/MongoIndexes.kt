package com.damoreira.snodra.messaging.mongo

import com.damoreira.snodra.messaging.DurationText
import com.mongodb.client.model.IndexOptions
import org.bson.Document
import org.springframework.data.mongodb.core.MongoTemplate
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * The indexes of every collection the store uses (idempotent, the names the library has always given them): the outbox relay
 * index, the TTL indexes of `outbox`, `processed_events`, `external_calls` and the saga collections, the three of
 * `dead_letters`, and the partial association and start-key indexes of `sagas` (on `ended: false`, so ended instances neither
 * route events nor hold a start key). A document whose TTL date is still null is never expired.
 *
 * [ensure] creates them; [check] (with `snodra.messaging.store.init-schema` off) compares what the database has, by name, with
 * their keys, uniqueness, partial filter and TTL, and fails naming every difference.
 */
internal object MongoIndexes {
    /**
     * One index of the layout: [ttl] the TTL index's retention (zero: each document carries its own expiry), set by the property
     * [retention] when the retention is a setting.
     */
    private data class Spec(
        val collection: String,
        val name: String,
        val keys: List<String>,
        val unique: Boolean = false,
        val partial: Document? = null,
        val ttl: Duration? = null,
        val retention: String? = null,
    )

    private fun specs(s: MongoStoreSettings): List<Spec> {
        val live = Document("ended", false)
        return listOf(
            Spec("outbox", "sentAt_1_createdAt_1_seq_1", listOf("sentAt", "createdAt", "seq")),
            // Documents with sentAt == null are never expired by the TTL monitor.
            Spec("outbox", "sentAt_ttl", listOf("sentAt"), ttl = s.outboxRetention, retention = "snodra.messaging.outbox.retention"),
            Spec("processed_events", "processedAt_ttl", listOf("processedAt"), ttl = s.idempotencyRetention, retention = "snodra.messaging.idempotency.retention"),
            Spec("external_calls", "updatedAt_ttl", listOf("updatedAt"), ttl = s.externalCallRetention, retention = "snodra.messaging.external.calls.retention"),
            Spec(MongoDeadLetterStore.COLLECTION, "dead_letters_processor_key_offset", listOf("processor", "key", "offset")),
            Spec(MongoDeadLetterStore.COLLECTION, "dead_letters_processor_parked", listOf("processor", "parkedAt")),
            Spec(MongoDeadLetterStore.COLLECTION, "dead_letters_expire", listOf("expireAt"), ttl = Duration.ZERO),
            Spec("sagas", "type_associations_live", listOf("type", "associations.k", "associations.v"), partial = live),
            Spec(
                "sagas", "startKey_live_unique", listOf("startKey"), unique = true,
                partial = Document("ended", false).append("startKey", Document("\$exists", true)),
            ),
            Spec("sagas", "endedAt_ttl", listOf("endedAt"), ttl = s.sagaEndedRetention, retention = "snodra.messaging.sagas.ended-retention"),
            Spec("saga_dispatch", "sagaId_1_seq_1", listOf("sagaId", "seq")),
            // What the relay's due-saga aggregation matches (dispatchedAt and failedAt null) and sorts by (sagaId, seq).
            Spec("saga_dispatch", "dispatchedAt_1_failedAt_1_sagaId_1_seq_1", listOf("dispatchedAt", "failedAt", "sagaId", "seq")),
            Spec("saga_dispatch", "dispatchedAt_ttl", listOf("dispatchedAt"), ttl = s.sagaDispatchRetention, retention = "snodra.messaging.sagas.dispatch-retention"),
            Spec("saga_dispatch", "failedAt_ttl", listOf("failedAt"), ttl = s.failedRetention, retention = "snodra.messaging.sagas.failed-retention"),
            Spec("saga_dispatch", "noticePending_noticeNextAt", listOf("noticeNextAt"), partial = Document("noticePending", true)),
            Spec("saga_dispatch_leases", "until_ttl", listOf("until"), ttl = Duration.ZERO),
            Spec("deadlines", "status_1_dueAt_1", listOf("status", "dueAt")),
            Spec("deadlines", "sagaId_1_status_1", listOf("sagaId", "status")),
            Spec("deadlines", "finishedAt_ttl", listOf("finishedAt"), ttl = s.deadlineRetention, retention = "snodra.messaging.deadlines.retention"),
            Spec("saga_failures", "sagaType_1_lastFailedAt_1", listOf("sagaType", "lastFailedAt")),
            Spec("saga_failures", "lastFailedAt_ttl", listOf("lastFailedAt"), ttl = s.failedRetention, retention = "snodra.messaging.sagas.failed-retention"),
        )
    }

    fun ensure(mongo: MongoTemplate, settings: MongoStoreSettings) {
        for (spec in specs(settings)) {
            val options = IndexOptions().name(spec.name)
            if (spec.unique) options.unique(true)
            spec.partial?.let(options::partialFilterExpression)
            spec.ttl?.let { options.expireAfter(it.seconds, TimeUnit.SECONDS) }
            mongo.independent(spec.collection).createIndex(Document(spec.keys.associateWith { 1 }), options)
        }
    }

    /** Fails ([IllegalStateException]) naming every index of the layout that is missing or differs, a TTL included. */
    fun check(mongo: MongoTemplate, settings: MongoStoreSettings) {
        val problems = mutableListOf<String>()
        val byCollection = specs(settings).groupBy { it.collection }
        for ((collection, specs) in byCollection) {
            val existing = mongo.independent(collection).listIndexes().associateBy { it.getString("name") }
            for (spec in specs) {
                val index = existing[spec.name]
                if (index == null) {
                    problems += "$collection index ${spec.name} is missing"
                    continue
                }
                problems += differences(spec, index).map { "$collection index ${spec.name}: $it" }
            }
        }
        check(problems.isEmpty()) {
            "The MongoDB message store's indexes differ from what this configuration needs (snodra.messaging.store.init-schema is false, so " +
                "they are checked, not created): ${problems.joinToString("; ")}. Create them as the MongoDB layout says, or turn " +
                "snodra.messaging.store.init-schema on"
        }
    }

    private fun differences(spec: Spec, index: Document): List<String> {
        val out = mutableListOf<String>()
        val keys = (index["key"] as? Document).orEmpty()
        val wanted = spec.keys.associateWith { 1 }
        if (keys.keys.toList() != spec.keys || keys.values.any { (it as? Number)?.toInt() != 1 }) {
            out += "keys are ${Document(keys).toJson()}, not ${Document(wanted).toJson()}"
        }
        val unique = index.getBoolean("unique") ?: false
        if (unique != spec.unique) out += if (spec.unique) "it is not unique" else "it is unique"
        val partial = index["partialFilterExpression"] as? Document
        if (!sameDocument(partial, spec.partial)) {
            out += "partial filter is ${partial?.toJson() ?: "none"}, not ${spec.partial?.toJson() ?: "none"}"
        }
        val ttl = (index["expireAfterSeconds"] as? Number)?.toLong()
        val wantedTtl = spec.ttl?.seconds
        if (ttl != wantedTtl) {
            out += when {
                wantedTtl == null -> "it is a TTL index (expireAfterSeconds $ttl), not a plain one"
                ttl == null -> "it is not a TTL index (expireAfterSeconds $wantedTtl)"
                spec.retention != null ->
                    "TTL ${DurationText.ofMillis(ttl * 1000)} differs from ${spec.retention} ${DurationText.ofMillis(wantedTtl * 1000)} " +
                        "(another instance's retention, or a retention that changed)"
                else -> "TTL expireAfterSeconds $ttl, not $wantedTtl"
            }
        }
        return out
    }

    /** Whether [a] and [b] hold the same fields and values, whatever the order of their keys (at every level). */
    private fun sameDocument(a: Document?, b: Document?): Boolean = normal(a) == normal(b)

    private fun normal(value: Any?): Any? = when (value) {
        is Map<*, *> -> value.entries.associate { (k, v) -> k.toString() to normal(v) }.toSortedMap()
        is List<*> -> value.map(::normal)
        is Number -> value.toDouble()
        else -> value
    }
}
