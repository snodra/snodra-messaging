package com.damoreira.snodra.messaging.jdbc

import com.damoreira.snodra.messaging.store.checkOutboxPayload
import org.springframework.dao.DataAccessException
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.PreparedStatementCreator
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.jdbc.core.namedparam.SqlParameterSource
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.jdbc.datasource.DelegatingDataSource
import org.springframework.jdbc.support.SQLErrorCodeSQLExceptionTranslator
import org.springframework.jdbc.support.SQLExceptionTranslator
import org.springframework.transaction.TransactionDefinition
import org.springframework.transaction.support.AbstractPlatformTransactionManager
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.sql.BatchUpdateException
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Clock
import java.time.Instant
import javax.sql.DataSource

/**
 * How the stores reach the database. Two ways, by what a write must commit with:
 *
 * - [tx]: with the service's writes. In the transaction active on the calling thread (the service's: a
 *   `DataSourceTransactionManager` or a `JpaTransactionManager` over the same DataSource bind its connection), else in a short
 *   transaction of its own: never on a bare connection, whose auto-commit the pool decides (a pool configured
 *   `auto-commit=false` would roll the write back when the connection returns). A transaction of another manager active on the
 *   thread (one that does not hold this DataSource's connection) is refused.
 * - [own]: in a transaction of its own, on a connection of its own, whatever the caller has: what commits on its own (dead
 *   letters, processor control, the relays' and schedulers' claims, the purge). The connection comes from the same DataSource
 *   through a distinct key, so Spring never hands it the caller's. These transactions run at READ COMMITTED: on MySQL, a
 *   locking read at REPEATABLE READ keeps every row it scanned locked, so one relay's claim would hide the rows another relay
 *   holds from that relay's own `SKIP LOCKED` claim.
 */
internal class Db(
    val dataSource: DataSource,
    val dialect: SqlDialect,
    private val clock: Clock,
) {
    private val translator = DialectTranslator(dialect, SQLErrorCodeSQLExceptionTranslator(dataSource))

    private val joinedTemplate = JdbcTemplate(dataSource).also { it.exceptionTranslator = translator }
    private val joinedClient = JdbcClient.create(NulRefusingTemplate(joinedTemplate))
    private val localTransactions = TransactionTemplate(DataSourceTransactionManager(dataSource))

    /** The same pool behind a key of its own: a transaction bound to [dataSource] is never this one's. */
    private val ownDataSource: DataSource = object : DelegatingDataSource(dataSource) {}
    private val ownTemplate = JdbcTemplate(ownDataSource).also { it.exceptionTranslator = translator }
    private val ownClient = JdbcClient.create(NulRefusingTemplate(ownTemplate))
    private val ownTransactions = TransactionTemplate(DataSourceTransactionManager(ownDataSource)).also {
        it.propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        it.isolationLevel = TransactionDefinition.ISOLATION_READ_COMMITTED
    }

    /**
     * The transactions of writes made once the caller's transaction ended (its after-completion phase): never touching the
     * thread's transaction state (`SYNCHRONIZATION_NEVER`), which Spring still holds for the ended transaction and its later
     * after-completion callbacks. A transaction that synchronized would clear that state when it ends: the callback's next write
     * would then join the ended transaction's connection and be lost on a pool in `auto-commit=false`.
     */
    private val afterCompletionTransactions = TransactionTemplate(
        DataSourceTransactionManager(ownDataSource).also { it.transactionSynchronization = AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER },
    ).also {
        it.propagationBehavior = TransactionDefinition.PROPAGATION_REQUIRES_NEW
        it.isolationLevel = TransactionDefinition.ISOLATION_READ_COMMITTED
    }

    /** A batch of [sql] (positional parameters) over [rows]: only inside a [tx] block. */
    fun batch(sql: String, rows: List<Array<Any?>>) {
        rows.forEach { Limits.refuseNul("a parameter", it) }
        joinedTemplate.batchUpdate(sql, rows)
    }

    /**
     * Runs [block] with the service's writes: in the caller's transaction, else in a short one of its own. A transaction still
     * marked active while its synchronizations are gone has ended: its after-completion phase runs (where a
     * `@TransactionalEventListener(AFTER_COMMIT)` runs); [block] then runs in a transaction of its own, on its own connection, so it
     * commits whatever the pool's auto-commit (on the ended transaction's connection it would be rolled back when that returns), and
     * leaves the thread's transaction state as it found it ([afterCompletionTransactions]).
     */
    fun <T> tx(block: (JdbcClient) -> T): T {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            if (!TransactionSynchronizationManager.isSynchronizationActive()) return afterCompletionTransactions.execute { block(ownClient) }
            checkJoinable()
            return block(joinedClient)
        }
        return localTransactions.execute { block(joinedClient) }
    }

    /** Runs [block] in a transaction of its own (READ COMMITTED), committed whatever the caller's does. */
    fun <T> own(block: (JdbcClient) -> T): T = ownTransactions.execute { block(ownClient) }

    /** The application clock's now, at millisecond precision. */
    fun now(): Instant = SqlDialect.millis(clock.instant())

    /** [instant] as a timestamp parameter (null stays null). */
    fun ts(instant: Instant?): Any? = instant?.let(dialect::timestamp)

    fun instant(rs: ResultSet, column: String): Instant? = dialect.instant(rs, column)

    /**
     * Inserts a row unless one with its key exists, through [client] (a [tx] or [own] one); false when it existed. On PostgreSQL without an error (a duplicate key would abort the caller's transaction), on MySQL by the error.
     */
    fun insertOnce(client: JdbcClient, table: String, columns: String, values: String, key: String, params: Map<String, Any?>): Boolean =
        if (dialect.duplicateAbortsTransaction) {
            client.sql(dialect.insertUnlessExists(table, columns, values, key)).params(params).update() == 1
        } else {
            try {
                client.sql("INSERT INTO $table ($columns) VALUES ($values)").params(params).update()
                true
            } catch (_: DuplicateKeyException) {
                false
            }
        }

    /**
     * A batched delete of the rows of [table] (primary key [key]) matching [condition], [BATCH] at a time, each batch in a
     * transaction of its own; how many were deleted. A row deletes only if it still matches [condition] at the moment of the
     * delete: one updated after the batch chose it (an external call settled again, a dispatch entry reset) is kept. On
     * PostgreSQL the condition is repeated outside the subquery (which only chose the rows, from a snapshot), so the delete
     * re-checks it on the row it waited for; MySQL's `DELETE ... WHERE condition LIMIT n` checks it on the locked row already.
     */
    fun purge(table: String, key: String, condition: String, params: Map<String, Any?>): Long {
        val sql = when (dialect) {
            PostgresDialect -> "DELETE FROM $table WHERE $key IN (SELECT $key FROM $table WHERE $condition LIMIT $BATCH) AND ($condition)"
            MySqlDialect -> "DELETE FROM $table WHERE $condition LIMIT $BATCH"
        }
        var total = 0L
        while (true) {
            val n = own { it.sql(sql).params(params).update() }
            total += n
            if (n < BATCH) return total
        }
    }

    private fun checkJoinable() {
        check(!TransactionSynchronizationManager.isActualTransactionActive() || TransactionSynchronizationManager.hasResource(dataSource)) {
            "A transaction is active, but not on the message store's DataSource: the outbox and the markers would not commit or " +
                "roll back with it. Run the store under a DataSourceTransactionManager or a JpaTransactionManager over the same DataSource."
        }
    }

    companion object {
        const val BATCH = 1000
    }
}

/** The dialect's mapping first ([SqlDialect.translate]), then Spring's by error code. */
private class DialectTranslator(private val dialect: SqlDialect, private val fallback: SQLExceptionTranslator) : SQLExceptionTranslator {
    override fun translate(task: String, sql: String?, ex: SQLException): DataAccessException? {
        val cause = (ex as? BatchUpdateException)?.nextException ?: ex
        return dialect.translate(cause) ?: fallback.translate(task, sql, ex)
    }
}

/** Refuses U+0000 in every named parameter of every statement the store runs ([Limits.refuseNul]), naming the parameter. */
private class NulRefusingTemplate(template: JdbcTemplate) : NamedParameterJdbcTemplate(template) {
    override fun getPreparedStatementCreator(sql: String, paramSource: SqlParameterSource): PreparedStatementCreator {
        paramSource.parameterNames?.forEach { name -> Limits.refuseNul("the parameter $name", paramSource.getValue(name)) }
        return super.getPreparedStatementCreator(sql, paramSource)
    }
}

/** JSON to and from the text the columns hold. */
internal object Json {
    val mapper: JsonMapper = JsonMapper.builder().build()

    /** [value] as JSON text; refuses U+0000 in its strings (written as an escape, which PostgreSQL's `jsonb` refuses), naming [field]. */
    fun write(field: String, value: Any): String {
        Limits.refuseNul(field, value)
        return mapper.writeValueAsString(value)
    }

    fun strings(text: String?): Map<String, String> =
        text?.let { mapper.readTree(it) }?.properties()?.associate { (k, v) -> k to (if (v.isString) v.asString() else v.toString()) } ?: emptyMap()

    /**
     * The core's payload contract ([checkOutboxPayload]), and what PostgreSQL's `jsonb` cannot hold on top of it: the character
     * U+0000 in a string or a name. Refused with an [IllegalArgumentException] naming [what].
     */
    fun requireObject(payload: ByteArray, what: String) {
        checkOutboxPayload(payload, what)
        require(noNul(mapper.readTree(payload))) { "The message store refuses the character U+0000 in the payload of $what" }
    }

    private fun noNul(node: JsonNode): Boolean = when {
        node.isString -> node.asString().indexOf('\u0000') < 0
        node.isObject -> node.properties().all { (k, v) -> k.indexOf('\u0000') < 0 && noNul(v) }
        else -> node.values().all(::noNul)
    }
}

/** A position (or segment) as the number it stands for when it is a canonical decimal one, else null: ordered by value. */
internal fun positionNumber(position: String): Long? = position.toLongOrNull()?.takeIf { it.toString() == position }

/** `ORDER BY` of positions as the stores order them: decimal ones by value first, then the others by their bytes. */
internal const val POSITION_ORDER = "CASE WHEN position_num IS NULL THEN 1 ELSE 0 END, position_num, position"

/** The tables of schema version 1, parents before children. */
internal object JdbcTables {
    val ALL = listOf(
        "snodra_outbox", "snodra_processed_events", "snodra_dead_letters", "snodra_processor_control", "snodra_external_calls",
        "snodra_sagas", "snodra_saga_associations", "snodra_saga_dispatch", "snodra_saga_dispatch_leases", "snodra_deadlines",
        "snodra_saga_failures",
    )
}
