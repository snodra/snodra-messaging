package com.damoreira.snodra.messaging.kafka

import com.damoreira.snodra.messaging.config.SharedVariable
import com.damoreira.snodra.messaging.config.SharedVariables
import org.springframework.boot.context.properties.ConfigurationProperties
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration

/**
 * `snodra.messaging.kafka.*`: how the Kafka event store ([KafkaEventStore]) reaches Kafka. The topics, the subscriptions' names
 * and the dead-letter mode are the core's `snodra.messaging.events.*`.
 *
 * [securityProtocol], [sasl] and [tls] are the security settings every official library reads (`SNODRA_KAFKA_SECURITY_PROTOCOL`,
 * `SNODRA_KAFKA_SASL_*`, `SNODRA_KAFKA_TLS_*`), mapped onto the Java client's `security.protocol`, `sasl.mechanism`,
 * `sasl.jaas.config` and `ssl.*` settings. They have no defaults: unset, they set nothing. One of them together with the same
 * client setting in [clientProperties] fails the startup naming both, even when they agree.
 */
@ConfigurationProperties("snodra.messaging.kafka")
data class KafkaProperties(
    val bootstrapServers: String = "broker:19092",
    /**
     * Kafka client properties added to the producer's, the consumers' and the admin client's configuration (client ids, quotas,
     * any setting the shared security settings do not cover). They never replace what the store depends on (the group, the
     * deserializers, manual commits, acks and idempotence). Their values never appear in logs. An invalid one does not fail
     * the startup: the clients are built on first use, so a processor reads FAILING (its `last_error` names the problem) and
     * subscribes again with backoff, and the outbox relay retries its publishes.
     */
    val clientProperties: Map<String, String> = emptyMap(),
    /** The most one call to the brokers waits (an admin call, a commit, the offsets a status refresh reads). */
    val adminTimeout: Duration = Duration.ofSeconds(10),
    /** How often a subscription refreshes the end offsets its lag is counted against. */
    val statusRefresh: Duration = Duration.ofSeconds(1),
    /** The most records one poll of a subscription takes from the brokers. */
    val maxPollRecords: Int = 100,
    /** `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` (the client's `security.protocol`); unset: the client's default. */
    val securityProtocol: String? = null,
    val sasl: Sasl = Sasl(),
    val tls: Tls = Tls(),
) {
    /** `snodra.messaging.kafka.sasl.*`: the client's `sasl.mechanism` and, from the user and password, its `sasl.jaas.config`. */
    data class Sasl(
        /** `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; needed with a user. */
        val mechanism: String? = null,
        val username: String? = null,
        /** Never logged, masked in the actuator's output; [passwordFile] wins over it. */
        val password: String? = null,
        /** A file holding the password, trimmed at both ends, read at startup; an unreadable or empty one fails it. */
        val passwordFile: Path? = null,
    ) {
        override fun toString(): String = "Sasl(mechanism=$mechanism, username=$username, password=<hidden>, passwordFile=$passwordFile)"
    }

    /** `snodra.messaging.kafka.tls.*`: PEM files, as the client's `ssl.truststore.*` and `ssl.keystore.*` settings. */
    data class Tls(
        /** The brokers' CA certificates. */
        val caFile: Path? = null,
        /** The client certificate (chain, leaf first); needs [clientKeyFile]. */
        val clientCertFile: Path? = null,
        /** The client certificate's private key, unencrypted PKCS#8; needs [clientCertFile]. */
        val clientKeyFile: Path? = null,
    )

    init {
        require(securityProtocol.isNullOrBlank() || securityProtocol.trim().uppercase() in PROTOCOLS) {
            "$PROTOCOL_SETTING is '$securityProtocol': one of ${PROTOCOLS.joinToString(", ")}"
        }
        require(sasl.mechanism.isNullOrBlank() || sasl.mechanism.trim().uppercase() in MECHANISMS) {
            "$MECHANISM_SETTING is '${sasl.mechanism}': one of ${MECHANISMS.joinToString(", ")}"
        }
        val user = !sasl.username.isNullOrBlank()
        val password = !sasl.password.isNullOrEmpty() || sasl.passwordFile != null
        require(user == password) {
            if (user) "$USERNAME_SETTING is set but neither $PASSWORD_SETTING nor $PASSWORD_FILE_SETTING is: a SASL user needs its password"
            else "$PASSWORD_SETTING / $PASSWORD_FILE_SETTING is set but $USERNAME_SETTING is not: a SASL password needs its user"
        }
        require(!user || !sasl.mechanism.isNullOrBlank()) {
            "$USERNAME_SETTING is set but $MECHANISM_SETTING is not: name the mechanism (${MECHANISMS.joinToString(", ")})"
        }
        require((tls.clientCertFile == null) == (tls.clientKeyFile == null)) {
            if (tls.clientCertFile != null) "$CERT_SETTING is set but $KEY_SETTING is not: a client certificate needs its key"
            else "$KEY_SETTING is set but $CERT_SETTING is not: a client key needs its certificate"
        }
        val doubled = subsetSet().flatMap { (setting, keys) -> keys.filter { it in clientProperties }.map { setting to it } }
        require(doubled.isEmpty()) {
            doubled.joinToString("; ") { (setting, key) ->
                "$setting and snodra.messaging.kafka.client-properties[$key] are both set: set the client setting once"
            }
        }
    }

    /** The shared security settings that are set, each with the client keys it stands for. */
    private fun subsetSet(): List<Pair<String, List<String>>> = listOfNotNull(
        (PROTOCOL_SETTING to listOf("security.protocol")).takeIf { !securityProtocol.isNullOrBlank() },
        (MECHANISM_SETTING to listOf("sasl.mechanism")).takeIf { !sasl.mechanism.isNullOrBlank() },
        (USERNAME_SETTING to listOf("sasl.jaas.config")).takeIf { !sasl.username.isNullOrBlank() },
        (CA_SETTING to TRUSTSTORE_KEYS).takeIf { tls.caFile != null },
        (CERT_SETTING to KEYSTORE_KEYS).takeIf { tls.clientCertFile != null },
    )

    /** The event store's settings: [clientProperties] with the shared security settings mapped onto the client's keys. */
    fun toSettings() = KafkaEventStoreSettings(bootstrapServers, clientProperties + security(), adminTimeout, statusRefresh, maxPollRecords)

    /** The client settings [securityProtocol], [sasl] and [tls] stand for; files are read here, so a bad one fails the startup. */
    private fun security(): Map<String, String> = buildMap {
        securityProtocol?.takeIf { it.isNotBlank() }?.let { put("security.protocol", it.trim().uppercase()) }
        val mechanism = sasl.mechanism?.takeIf { it.isNotBlank() }?.trim()?.uppercase()
        mechanism?.let { put("sasl.mechanism", it) }
        sasl.username?.takeIf { it.isNotBlank() }?.let { user ->
            val password = sasl.passwordFile?.let { read(it, PASSWORD_FILE_SETTING) } ?: sasl.password.orEmpty()
            val module = if (mechanism == "PLAIN") PLAIN_MODULE else SCRAM_MODULE
            put("sasl.jaas.config", "$module required username=\"${jaas(user.trim())}\" password=\"${jaas(password)}\";")
        }
        tls.caFile?.let {
            put("ssl.truststore.type", "PEM")
            put("ssl.truststore.location", it.toString())
        }
        if (tls.clientCertFile != null && tls.clientKeyFile != null) {
            put("ssl.keystore.type", "PEM")
            put("ssl.keystore.certificate.chain", read(tls.clientCertFile, CERT_SETTING))
            put("ssl.keystore.key", read(tls.clientKeyFile, KEY_SETTING))
        }
    }

    /** Never prints [clientProperties]' values (a `sasl.jaas.config` holds a secret): only their names. */
    override fun toString(): String =
        "KafkaProperties(bootstrapServers=$bootstrapServers, clientProperties=${clientProperties.keys}, adminTimeout=$adminTimeout, " +
            "statusRefresh=$statusRefresh, maxPollRecords=$maxPollRecords, securityProtocol=$securityProtocol, sasl=$sasl, tls=$tls)"

    private companion object {
        val PROTOCOLS = listOf("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
        val MECHANISMS = listOf("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
        const val PLAIN_MODULE = "org.apache.kafka.common.security.plain.PlainLoginModule"
        const val SCRAM_MODULE = "org.apache.kafka.common.security.scram.ScramLoginModule"
        val TRUSTSTORE_KEYS = listOf("ssl.truststore.location", "ssl.truststore.certificates", "ssl.truststore.type")
        val KEYSTORE_KEYS = listOf("ssl.keystore.location", "ssl.keystore.certificate.chain", "ssl.keystore.key", "ssl.keystore.type")

        const val P = "snodra.messaging.kafka."
        const val PROTOCOL_SETTING = "${P}security-protocol (SNODRA_KAFKA_SECURITY_PROTOCOL)"
        const val MECHANISM_SETTING = "${P}sasl.mechanism (SNODRA_KAFKA_SASL_MECHANISM)"
        const val USERNAME_SETTING = "${P}sasl.username (SNODRA_KAFKA_SASL_USERNAME)"
        const val PASSWORD_SETTING = "${P}sasl.password (SNODRA_KAFKA_SASL_PASSWORD)"
        const val PASSWORD_FILE_SETTING = "${P}sasl.password-file (SNODRA_KAFKA_SASL_PASSWORD_FILE)"
        const val CA_SETTING = "${P}tls.ca-file (SNODRA_KAFKA_TLS_CA_FILE)"
        const val CERT_SETTING = "${P}tls.client-cert-file (SNODRA_KAFKA_TLS_CLIENT_CERT_FILE)"
        const val KEY_SETTING = "${P}tls.client-key-file (SNODRA_KAFKA_TLS_CLIENT_KEY_FILE)"

        fun jaas(value: String) = value.replace("\\", "\\\\").replace("\"", "\\\"")

        /** [file]'s content trimmed; a missing, unreadable or empty one fails naming [setting] and the file, never the content. */
        fun read(file: Path, setting: String): String {
            val content = try {
                Files.readString(file).trim()
            } catch (e: IOException) {
                throw IllegalStateException("$setting $file cannot be read: ${e.javaClass.simpleName}", e)
            }
            check(content.isNotEmpty()) { "$setting $file is empty" }
            return content
        }
    }
}

/** The Kafka add-on's rows of the shared configuration (the library authors' configuration page). */
class KafkaSharedVariables : SharedVariables {
    override fun variables(): List<SharedVariable> = listOf(
        SharedVariable("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "snodra.messaging.kafka.bootstrap-servers", SharedVariable.Kind.STRING),
        SharedVariable(
            "SNODRA_KAFKA_SECURITY_PROTOCOL", "snodra.messaging.kafka.security-protocol", SharedVariable.Kind.ENUM,
            values = listOf("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"),
        ),
        SharedVariable(
            "SNODRA_KAFKA_SASL_MECHANISM", "snodra.messaging.kafka.sasl.mechanism", SharedVariable.Kind.ENUM,
            values = listOf("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"),
        ),
        SharedVariable("SNODRA_KAFKA_SASL_USERNAME", "snodra.messaging.kafka.sasl.username", SharedVariable.Kind.STRING),
        SharedVariable("SNODRA_KAFKA_SASL_PASSWORD", "snodra.messaging.kafka.sasl.password", SharedVariable.Kind.STRING, secret = true),
        SharedVariable("SNODRA_KAFKA_SASL_PASSWORD_FILE", "snodra.messaging.kafka.sasl.password-file", SharedVariable.Kind.PATH),
        SharedVariable("SNODRA_KAFKA_TLS_CA_FILE", "snodra.messaging.kafka.tls.ca-file", SharedVariable.Kind.PATH),
        SharedVariable("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "snodra.messaging.kafka.tls.client-cert-file", SharedVariable.Kind.PATH),
        SharedVariable("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "snodra.messaging.kafka.tls.client-key-file", SharedVariable.Kind.PATH),
        SharedVariable("SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "snodra.messaging.kafka.admin-timeout", SharedVariable.Kind.DURATION),
        SharedVariable("SNODRA_KAFKA_STATUS_REFRESH_MS", "snodra.messaging.kafka.status-refresh", SharedVariable.Kind.DURATION),
        SharedVariable("SNODRA_KAFKA_MAX_POLL_RECORDS", "snodra.messaging.kafka.max-poll-records", SharedVariable.Kind.INTEGER),
    )
}

/** `snodra.messaging.external.kafka.*`: partner Kafka topics read into local snodra events ([KafkaExternalSource]). */
@ConfigurationProperties("snodra.messaging.external.kafka")
data class KafkaExternalProperties(
    /**
     * Partner Kafka topics consumed into local events, by source name. Each source needs an `ExternalRecordTranslator` bean
     * named like it (a missing one fails the startup naming the source).
     */
    val sources: Map<String, Source> = emptyMap(),
) {
    /** One partner topic, `external.kafka.sources.<name>`. */
    data class Source(
        /** Bootstrap servers of the partner's cluster; defaults to `snodra.messaging.kafka.bootstrap-servers`. */
        val bootstrapServers: String? = null,
        /** The partner's topic. */
        val topic: String,
        /** Consumer group; defaults to `<service-name>.external.<name>`. */
        val groupId: String? = null,
        /** Extra consumer properties (for example `security.protocol`); bootstrap servers, group id, deserializers and auto-commit are not overridable. */
        val properties: Map<String, String> = emptyMap(),
    ) {
        init {
            require(topic.isNotBlank()) { "the topic of an external Kafka source must not be blank" }
        }

        /** Never prints [properties]' values (a `sasl.jaas.config` holds a secret): only their names. */
        override fun toString(): String =
            "Source(bootstrapServers=$bootstrapServers, topic=$topic, groupId=$groupId, properties=${properties.keys})"
    }
}
