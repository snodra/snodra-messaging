package com.damoreira.snodra.messaging.config

import org.springframework.boot.EnvironmentPostProcessor
import org.springframework.boot.SpringApplication
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor
import org.springframework.boot.context.properties.ConfigurationPropertiesBindHandlerAdvisor
import org.springframework.boot.context.properties.bind.AbstractBindHandler
import org.springframework.boot.context.properties.bind.BindContext
import org.springframework.boot.context.properties.bind.BindException
import org.springframework.boot.context.properties.bind.BindHandler
import org.springframework.boot.context.properties.bind.Bindable
import org.springframework.boot.context.properties.bind.Binder
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver
import org.springframework.boot.context.properties.source.ConfigurationPropertyName
import org.springframework.boot.context.properties.source.ConfigurationPropertySources
import org.springframework.boot.env.OriginTrackedMapPropertySource
import org.springframework.boot.origin.Origin
import org.springframework.boot.origin.OriginLookup
import org.springframework.boot.origin.OriginTrackedValue
import org.springframework.core.env.Environment
import org.springframework.core.Ordered
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import org.springframework.core.io.support.SpringFactoriesLoader
import java.time.Duration

/**
 * One environment variable every official library reads (the library authors' configuration page), and the property it sets:
 * a `snodra.messaging.*` property, or the `spring.*` one Kotlin takes from Spring Boot. A [Kind.DURATION] variable ends in
 * `_MS` (integer milliseconds) and has a unit form, the name without `_MS` (`200ms`, `5s`, `2m`, `1h`, `7d`, a bare
 * integer being milliseconds). A [secret]'s value never appears in a message.
 */
data class SharedVariable(
    val variable: String,
    val property: String,
    val kind: Kind,
    val secret: Boolean = false,
    /** The values of a [Kind.ENUM], as written in the configuration page. */
    val values: List<String> = emptyList(),
) {
    enum class Kind { STRING, INTEGER, LONG, NUMBER, BOOLEAN, DURATION, PATH, LIST, MAP, INTEGER_MAP, ENUM }

    init {
        require(kind != Kind.DURATION || variable.endsWith("_MS")) { "$variable: a duration's variable ends in _MS" }
        require(kind != Kind.ENUM || values.isNotEmpty()) { "$variable: an enum lists its values" }
    }

    /** The duration's variable without `_MS`; null for any other kind. */
    val unitForm: String? get() = if (kind == Kind.DURATION) variable.removeSuffix("_MS") else null
}

/**
 * The rows a module adds to the alias table: the core's ([CoreSharedVariables]) and each add-on's, registered under this
 * interface's name in the module's `META-INF/spring.factories`. For the library's own modules.
 */
fun interface SharedVariables {
    fun variables(): List<SharedVariable>
}

/**
 * Reads the shared environment variables (the same in Kotlin, Rust, Go, Python and TypeScript) onto the Spring properties of
 * the alias table ([SharedVariables]): a Kotlin service runs on those variables alone, with no `snodra.messaging.*` property.
 * The converted values go into the property source [NAME], first. The Spring properties stay Kotlin's own form
 * (`application.yaml`, `SNODRA_MESSAGING_*` through relaxed binding), with every format Spring's binding accepts.
 *
 * Refused at startup, every problem in one [IllegalStateException] naming the variables:
 * - an old name ([OLD_NAMES]) set, alone or with its replacement: an old name is never read;
 * - a duration set in both forms, even to one value;
 * - a shared variable and its Spring property set to different values (compared after parsing);
 * - a value that does not parse: a boolean other than `true`/`false`/`on`/`off`/`yes`/`no`/`1`/`0` (any case), a unit form other
 *   than an integer and `ms`/`s`/`m`/`h`/`d` (`PT5S` is Spring's form, not the shared one), a map entry without `=`, an enum value
 *   not listed.
 *
 * A blank variable is unset. Runs right after Boot loads the application's configuration files, so their properties are
 * compared, and before [com.damoreira.snodra.messaging.metrics.MetricsDefaults], which reads the service name and instance id.
 */
class SharedEnvironment : EnvironmentPostProcessor, Ordered {
    override fun getOrder(): Int = ORDER

    override fun postProcessEnvironment(environment: ConfigurableEnvironment, application: SpringApplication) {
        val classLoader = application.classLoader ?: javaClass.classLoader
        environment.propertySources.remove(NAME)
        val variables = environment.propertySources.filterIsInstance<SystemEnvironmentPropertySource>()
        fun variable(name: String): String? = variables.firstNotNullOfOrNull { it.getProperty(name)?.toString() }?.takeIf { it.isNotBlank() }

        val problems = mutableListOf<String>()
        OLD_NAMES.forEach { (old, replacement) ->
            if (variable(old) != null) problems += "$old is no longer read, use $replacement"
        }
        val binder = binderWithoutDefaults(environment)
        val values = LinkedHashMap<String, Any>()
        for (row in names(classLoader)) {
            val canonical = variable(row.variable)
            val unit = row.unitForm?.let { variable(it) }
            if (canonical != null && unit != null) {
                problems += "${row.variable} and ${row.unitForm} are both set: a duration is set once, in one of its forms"
                continue
            }
            val (name, raw) = when {
                canonical != null -> row.variable to canonical
                unit != null -> row.unitForm!! to unit
                else -> continue
            }
            val parsed = try {
                parse(row, name, raw.trim())
            } catch (e: IllegalArgumentException) {
                problems += e.message.orEmpty()
                continue
            }
            conflict(binder, row, name, parsed)?.let { problems += it }
            val origin = VariableOrigin(name)
            when (parsed) {
                is Map<*, *> -> parsed.forEach { (key, value) -> values["${row.property}[$key]"] = OriginTrackedValue.of(value.toString(), origin)!! }
                is Duration -> values[row.property] = OriginTrackedValue.of("${parsed.toMillis()}ms", origin)!!
                else -> values[row.property] = OriginTrackedValue.of(parsed.toString(), origin)!!
            }
        }
        check(problems.isEmpty()) { problems.joinToString("; ") }
        if (values.isNotEmpty()) environment.propertySources.addFirst(OriginTrackedMapPropertySource(NAME, values, true))
    }

    /**
     * The properties as they stand without this source and without the application's defaults (`SpringApplication.setDefaultProperties`):
     * a default yields to a shared variable, as it yields to any other setting.
     */
    private fun binderWithoutDefaults(environment: ConfigurableEnvironment): Binder {
        val sources = environment.propertySources.filter {
            it.name != NAME && it.name != DEFAULT_PROPERTIES && !ConfigurationPropertySources.isAttachedConfigurationPropertySource(it)
        }
        return Binder(ConfigurationPropertySources.from(sources), PropertySourcesPlaceholdersResolver(environment))
    }

    /** [raw], set as [name], as the value the property gets: a [Duration], a [Map], a [Boolean], or a string. */
    private fun parse(row: SharedVariable, name: String, raw: String): Any {
        fun refuse(why: String): Nothing =
            throw IllegalArgumentException(if (row.secret) "$name $why" else "$name is '$raw': $why")
        return when (row.kind) {
            SharedVariable.Kind.STRING, SharedVariable.Kind.PATH -> raw
            SharedVariable.Kind.INTEGER -> raw.takeIf { INTEGER.matches(it) }?.toIntOrNull() ?: refuse("not a whole number")
            SharedVariable.Kind.LONG -> raw.takeIf { INTEGER.matches(it) }?.toLongOrNull() ?: refuse("not a whole number")
            SharedVariable.Kind.NUMBER -> raw.takeIf { NUMBER.matches(it) }?.toDouble() ?: refuse("not a decimal number")
            SharedVariable.Kind.BOOLEAN -> when (raw.lowercase()) {
                "true", "on", "yes", "1" -> true
                "false", "off", "no", "0" -> false
                else -> refuse("not a boolean (true/false, on/off, yes/no, 1/0)")
            }
            SharedVariable.Kind.DURATION -> if (name == row.variable) {
                raw.takeIf { WHOLE.matches(it) }?.toLongOrNull()?.let { Duration.ofMillis(it) }
                    ?: refuse("not a whole number of milliseconds (the unit form is ${row.unitForm})")
            } else {
                unitDuration(raw) ?: refuse("not a duration: an integer with ms, s, m, h or d (a bare integer is milliseconds)")
            }
            SharedVariable.Kind.LIST -> raw.split(',').map(String::trim).filter(String::isNotEmpty).joinToString(",")
            SharedVariable.Kind.MAP, SharedVariable.Kind.INTEGER_MAP -> {
                val entries = LinkedHashMap<String, Any>()
                for (entry in raw.split(',').map(String::trim).filter(String::isNotEmpty)) {
                    val at = entry.indexOf('=')
                    val key = if (at < 0) "" else entry.substring(0, at).trim()
                    if (key.isEmpty()) throw IllegalArgumentException("$name: the entry '$entry' is not key=value")
                    val value = entry.substring(at + 1).trim()
                    entries[key] = if (row.kind == SharedVariable.Kind.MAP) {
                        value
                    } else {
                        value.takeIf { INTEGER.matches(it) }?.toIntOrNull()
                            ?: throw IllegalArgumentException("$name: the entry '$entry' has no whole number after =")
                    }
                }
                entries
            }
            SharedVariable.Kind.ENUM -> {
                if (row.variable == DEAD_LETTER_MODE && raw.equals("topic", ignoreCase = true)) {
                    throw IllegalArgumentException("$name=topic was removed, use event-store")
                }
                row.values.firstOrNull { it.equals(raw, ignoreCase = true) } ?: refuse("one of ${row.values.joinToString(", ")}")
            }
        }
    }

    /** The refusal when [row]'s property is set elsewhere (configuration files, relaxed variables) to another value; null when it agrees or is unset. */
    private fun conflict(binder: Binder, row: SharedVariable, name: String, parsed: Any): String? {
        val existing: Any = try {
            when (row.kind) {
                SharedVariable.Kind.MAP -> binder.bind(row.property, Bindable.mapOf(String::class.java, String::class.java)).orElse(null)
                    ?.mapValues { it.value.trim() }?.takeIf { it.isNotEmpty() }
                SharedVariable.Kind.INTEGER_MAP -> binder.bind(row.property, Bindable.mapOf(String::class.java, Int::class.javaObjectType)).orElse(null)
                    ?.takeIf { it.isNotEmpty() }
                SharedVariable.Kind.LIST -> binder.bind(row.property, Bindable.listOf(String::class.java)).orElse(null)
                    ?.flatMap { it.split(',') }?.map(String::trim)?.filter(String::isNotEmpty)?.joinToString(",")
                SharedVariable.Kind.INTEGER -> binder.bind(row.property, Int::class.javaObjectType).orElse(null)
                SharedVariable.Kind.LONG -> binder.bind(row.property, Long::class.javaObjectType).orElse(null)
                SharedVariable.Kind.NUMBER -> binder.bind(row.property, Double::class.javaObjectType).orElse(null)
                SharedVariable.Kind.BOOLEAN -> binder.bind(row.property, Boolean::class.javaObjectType).orElse(null)
                SharedVariable.Kind.DURATION -> binder.bind(row.property, Duration::class.java).orElse(null)
                SharedVariable.Kind.ENUM -> binder.bind(row.property, String::class.java).orElse(null)?.let(::enumForm)
                SharedVariable.Kind.STRING, SharedVariable.Kind.PATH -> binder.bind(row.property, String::class.java).orElse(null)?.trim()
            }
        } catch (_: RuntimeException) {
            null // a property that does not bind fails the startup with Spring's own message
        } ?: return null
        val mine = if (row.kind == SharedVariable.Kind.ENUM) enumForm(parsed.toString()) else parsed
        if (existing == mine) return null
        val values = if (row.secret) "" else " ($name=${show(parsed)}, ${row.property}=${show(existing)})"
        return "$name and ${row.property} are both set, to different values$values: set it once"
    }

    private fun show(value: Any): String = when (value) {
        is Duration -> "${value.toMillis()}ms"
        is Map<*, *> -> value.entries.joinToString(",") { "${it.key}=${it.value}" }
        else -> value.toString()
    }

    private fun enumForm(value: String) = value.trim().lowercase().replace('_', '-')

    private fun unitDuration(raw: String): Duration? {
        val match = UNIT_DURATION.matchEntire(raw) ?: return null
        val amount = match.groupValues[1].toLongOrNull() ?: return null
        return try {
            when (match.groupValues[2]) {
                "", "ms" -> Duration.ofMillis(amount)
                "s" -> Duration.ofSeconds(amount)
                "m" -> Duration.ofMinutes(amount)
                "h" -> Duration.ofHours(amount)
                "d" -> Duration.ofDays(amount)
                else -> null
            }?.also { it.toMillis() }
        } catch (_: ArithmeticException) {
            null
        }
    }

    /** Where a property of [NAME] comes from: `environment variable SNODRA_SERVER_LOAD_FACTOR`. */
    private class VariableOrigin(val variable: String) : Origin {
        override fun toString() = "environment variable $variable"
        override fun equals(other: Any?) = other is VariableOrigin && other.variable == variable
        override fun hashCode() = variable.hashCode()
    }

    companion object {
        /** The property source of the converted values. */
        const val NAME = "snodraSharedEnvironment"

        private const val DEFAULT_PROPERTIES = "defaultProperties"

        /** The shared variable that set [property] in [environment] (its own value or a key of its map), or null. */
        fun variableOf(environment: Environment?, property: String): String? {
            val source = (environment as? ConfigurableEnvironment)?.propertySources?.get(NAME) as? OriginLookup<*> ?: return null
            @Suppress("UNCHECKED_CAST")
            val lookup = source as OriginLookup<String>
            val names = (source as OriginTrackedMapPropertySource).propertyNames
            val key = names.firstOrNull { it == property } ?: names.firstOrNull { it.startsWith("$property[") } ?: return null
            return (lookup.getOrigin(key) as? VariableOrigin)?.variable
        }

        /**
         * [message] with every property it names that a shared variable set followed by that variable:
         * `snodra.messaging.hub.load-factor (environment variable SNODRA_SERVER_LOAD_FACTOR) must not be negative`.
         */
        fun explain(environment: Environment?, message: String): String {
            val source = (environment as? ConfigurableEnvironment)?.propertySources?.get(NAME) as? OriginTrackedMapPropertySource ?: return message
            val properties = source.propertyNames.map { it.substringBefore('[') }.distinct().sortedByDescending { it.length }
            var result = message
            for (property in properties) {
                val variable = variableOf(environment, property) ?: continue
                val pattern = Regex(Regex.escape(property) + "(?![A-Za-z0-9.\\[-])(?! \\()")
                result = pattern.replace(result) { "${it.value} (environment variable $variable)" }
            }
            return result
        }

        /** Runs [block], rethrowing a failure whose message names a property a shared variable set with that variable named. */
        fun <T> explaining(environment: Environment?, block: () -> T): T = try {
            block()
        } catch (e: IllegalArgumentException) {
            throw rethrown(environment, e)
        } catch (e: IllegalStateException) {
            throw rethrown(environment, e)
        }

        private fun rethrown(environment: Environment?, e: RuntimeException): RuntimeException {
            val message = e.message ?: return e
            val explained = explain(environment, message)
            return if (explained == message) e else SharedVariableException(explained, e)
        }

        /** Right after the application's configuration files are loaded. */
        const val ORDER = ConfigDataEnvironmentPostProcessor.ORDER + 1

        private const val DEAD_LETTER_MODE = "SNODRA_EVENTS_DEAD_LETTER_MODE"
        private val WHOLE = Regex("[0-9]+")
        private val INTEGER = Regex("[+-]?[0-9]+")
        private val NUMBER = Regex("[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)")
        private val UNIT_DURATION = Regex("([0-9]+)(ms|s|m|h|d)?")

        /** The old and removed variables, refused naming their replacement whatever the new name holds. */
        val OLD_NAMES: Map<String, String> = linkedMapOf(
            "SNODRA_RECONNECT_BACKOFF_MIN_MS" to "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
            "SNODRA_RECONNECT_BACKOFF_MAX_MS" to "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
            "SNODRA_MAX_CONCURRENT_HANDLERS" to "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
            "SNODRA_SERVER_TLS" to "SNODRA_SERVER_TLS_ENABLED",
            "SNODRA_SERVER_TLS_CA" to "SNODRA_SERVER_TLS_CA_FILE",
            "SNODRA_SERVER_TLS_CLIENT_CERT" to "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
            "SNODRA_SERVER_TLS_CLIENT_KEY" to "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
            "SNODRA_SERVER_OAUTH2_CA" to "SNODRA_SERVER_OAUTH2_CA_FILE",
            "SNODRA_CONSUMER_ENABLED" to "SNODRA_EVENTS_CONSUMER_ENABLED",
            "SNODRA_CONSUMER_MAX_ATTEMPTS" to "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS",
            "SNODRA_FORWARD_JWT" to "SNODRA_SECURITY_FORWARD_JWT",
            "SNODRA_KAFKA_BOOTSTRAP" to "SNODRA_KAFKA_BOOTSTRAP_SERVERS",
            "SNODRA_STORE_SQL_DRIVER" to "SNODRA_STORE_SQL_DIALECT",
            "SNODRA_KAFKA_TOPIC" to "SNODRA_EVENTS_SOURCE",
            "SNODRA_KAFKA_DEAD_LETTER_MODE" to "SNODRA_EVENTS_DEAD_LETTER_MODE",
            "SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS" to "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS",
        )

        /** Every row of the alias table on [classLoader]'s classpath: the core's and those of the add-ons present. */
        fun names(classLoader: ClassLoader?): List<SharedVariable> =
            SpringFactoriesLoader.forDefaultResourceLocation(classLoader).load(SharedVariables::class.java).flatMap { it.variables() }
    }
}

/**
 * A startup failure that names the shared variable behind the setting it is about. The original failure is kept as a suppressed
 * exception, not as the cause: Boot's failure report prints the innermost cause, which must be this message.
 */
class SharedVariableException(message: String, original: Throwable) : IllegalStateException(message) {
    init {
        addSuppressed(original)
    }
}

/**
 * Names the shared variable in a binding failure of a property it set: the conversion of a malformed value, or a constraint a
 * properties class checks when it is built (`snodra.messaging.hub.load-factor must not be negative` from `SNODRA_SERVER_LOAD_FACTOR=-1`).
 */
class SharedVariableBindHandlerAdvisor(private val environment: Environment) : ConfigurationPropertiesBindHandlerAdvisor {
    override fun apply(bindHandler: BindHandler): BindHandler = object : AbstractBindHandler(bindHandler) {
        override fun onFailure(name: ConfigurationPropertyName, target: Bindable<*>, context: BindContext, error: Exception): Any? {
            if (error is BindException || generateSequence<Throwable>(error) { it.cause }.any { it is SharedVariableException }) {
                return super.onFailure(name, target, context, error)
            }
            val property = name.toString()
            // A constructor's own message is in a cause ("Failed to instantiate ...: Constructor threw exception" around it).
            for (message in generateSequence<Throwable>(error) { it.cause }.mapNotNull { it.message }) {
                val explained = SharedEnvironment.explain(environment, message)
                if (explained != message) throw SharedVariableException(explained, error)
            }
            val message = error.message.orEmpty()
            val variable = SharedEnvironment.variableOf(environment, property)
                ?: return super.onFailure(name, target, context, error)
            throw SharedVariableException("$property (environment variable $variable): $message", error)
        }
    }
}

/** The core's rows of the configuration page. */
class CoreSharedVariables : SharedVariables {
    override fun variables(): List<SharedVariable> = ROWS

    companion object {
        /** The shared variable that sets the core's [property]. */
        fun variableOf(property: String): String = ROWS.first { it.property == property }.variable


        private const val M = "snodra.messaging."
        private val S = SharedVariable.Kind.STRING
        private val I = SharedVariable.Kind.INTEGER
        private val B = SharedVariable.Kind.BOOLEAN
        private val D = SharedVariable.Kind.DURATION
        private val P = SharedVariable.Kind.PATH

        private val ROWS = listOf(
            SharedVariable("SNODRA_SERVICE_NAME", "${M}service-name", S),
            SharedVariable("SNODRA_INSTANCE_ID", "${M}instance-id", S),
            SharedVariable("SNODRA_SERVER_ENABLED", "${M}hub.enabled", B),
            SharedVariable("SNODRA_SERVER_ADDRESS", "${M}hub.address", S),
            SharedVariable("SNODRA_SERVER_STATUS_INTERVAL_MS", "${M}hub.status-interval", D),
            SharedVariable("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "${M}hub.request-timeout", D),
            SharedVariable("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "${M}hub.reconnect-backoff.min", D),
            SharedVariable("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "${M}hub.reconnect-backoff.max", D),
            SharedVariable("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "${M}hub.max-concurrent-handlers", I),
            SharedVariable("SNODRA_SERVER_LOAD_FACTOR", "${M}hub.load-factor", I),
            SharedVariable("SNODRA_SERVER_TAGS", "${M}hub.tags", SharedVariable.Kind.MAP),
            SharedVariable("SNODRA_SERVER_PRIORITIES", "${M}hub.priorities", SharedVariable.Kind.INTEGER_MAP),
            SharedVariable("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "${M}hub.stream-credit-timeout", D),
            SharedVariable("SNODRA_SERVER_MAX_SUBSCRIPTIONS", "${M}hub.max-subscriptions", I),
            SharedVariable("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "${M}hub.always-route-through-hub", B),
            SharedVariable("SNODRA_SERVER_RETRY_ENABLED", "${M}hub.retry.enabled", B),
            SharedVariable("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "${M}hub.retry.max-attempts", I),
            SharedVariable("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", "${M}hub.retry.initial-backoff", D),
            SharedVariable("SNODRA_SERVER_RETRY_MULTIPLIER", "${M}hub.retry.multiplier", SharedVariable.Kind.NUMBER),
            SharedVariable("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", "${M}hub.retry.max-backoff", D),
            SharedVariable("SNODRA_SERVER_TOKEN", "${M}hub.token", S, secret = true),
            SharedVariable("SNODRA_SERVER_TOKEN_FILE", "${M}hub.token-file", P),
            SharedVariable("SNODRA_SERVER_TLS_ENABLED", "${M}hub.tls.enabled", B),
            SharedVariable("SNODRA_SERVER_TLS_CA_FILE", "${M}hub.tls.ca-file", P),
            SharedVariable("SNODRA_SERVER_TLS_SERVER_NAME", "${M}hub.tls.server-name", S),
            SharedVariable("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", "${M}hub.tls.client-cert-file", P),
            SharedVariable("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", "${M}hub.tls.client-key-file", P),
            SharedVariable("SNODRA_SERVER_OAUTH2_TOKEN_URI", "${M}hub.oauth2.token-uri", S),
            SharedVariable("SNODRA_SERVER_OAUTH2_CLIENT_ID", "${M}hub.oauth2.client-id", S),
            SharedVariable("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "${M}hub.oauth2.client-secret", S, secret = true),
            SharedVariable("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE", "${M}hub.oauth2.client-secret-file", P),
            SharedVariable("SNODRA_SERVER_OAUTH2_SCOPE", "${M}hub.oauth2.scope", S),
            SharedVariable("SNODRA_SERVER_OAUTH2_CA_FILE", "${M}hub.oauth2.ca-file", P),
            SharedVariable("SNODRA_STORE_INIT_SCHEMA", "${M}store.init-schema", B),
            SharedVariable("SNODRA_EVENTS_SOURCE", "${M}events.source", S),
            SharedVariable("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", "${M}events.subscription-prefix", S),
            SharedVariable("SNODRA_EVENTS_CONSUMER_ENABLED", "${M}events.consumer.enabled", B),
            SharedVariable("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "${M}events.consumer.max-attempts", I),
            SharedVariable(
                "SNODRA_EVENTS_DEAD_LETTER_MODE", "${M}events.dead-letter.mode", SharedVariable.Kind.ENUM,
                values = listOf("collection", "event-store", "log"),
            ),
            SharedVariable("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "${M}events.dead-letter.retention", D),
            SharedVariable("SNODRA_OUTBOX_ENABLED", "${M}outbox.enabled", B),
            SharedVariable("SNODRA_OUTBOX_POLL_INTERVAL_MS", "${M}outbox.poll-interval", D),
            SharedVariable("SNODRA_OUTBOX_BATCH_SIZE", "${M}outbox.batch-size", I),
            SharedVariable("SNODRA_OUTBOX_RETENTION_MS", "${M}outbox.retention", D),
            SharedVariable("SNODRA_OUTBOX_MAX_ATTEMPTS", "${M}outbox.max-attempts", I),
            SharedVariable("SNODRA_OUTBOX_LEASE_MS", "${M}outbox.lease", D),
            SharedVariable("SNODRA_IDEMPOTENCY_RETENTION_MS", "${M}idempotency.retention", D),
            SharedVariable("SNODRA_SECURITY_FORWARD_JWT", "${M}security.forward-jwt", B),
            SharedVariable("SNODRA_SECURITY_ROLES_CLAIM", "${M}security.roles-claim", S),
            SharedVariable("SNODRA_JWKS_URL", "spring.security.oauth2.resourceserver.jwt.jwk-set-uri", S),
            SharedVariable("SNODRA_ISSUER", "spring.security.oauth2.resourceserver.jwt.issuer-uri", S),
            SharedVariable("SNODRA_SAGAS_ENABLED", "${M}sagas.enabled", B),
            SharedVariable("SNODRA_SAGAS_MAX_ATTEMPTS", "${M}sagas.max-attempts", I),
            SharedVariable("SNODRA_SAGAS_ENDED_RETENTION_MS", "${M}sagas.ended-retention", D),
            SharedVariable("SNODRA_SAGAS_DISPATCH_RETENTION_MS", "${M}sagas.dispatch-retention", D),
            SharedVariable("SNODRA_SAGAS_FAILED_RETENTION_MS", "${M}sagas.failed-retention", D),
            SharedVariable("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "${M}sagas.relay.poll-interval", D),
            SharedVariable("SNODRA_SAGAS_RELAY_LEASE_MS", "${M}sagas.relay.lease", D),
            SharedVariable("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "${M}sagas.relay.max-attempts", I),
            SharedVariable("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "${M}sagas.relay.initial-backoff", D),
            SharedVariable("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "${M}sagas.relay.max-backoff", D),
            SharedVariable("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "${M}sagas.relay.send-timeout", D),
            SharedVariable("SNODRA_DEADLINES_POLL_INTERVAL_MS", "${M}deadlines.poll-interval", D),
            SharedVariable("SNODRA_DEADLINES_LEASE_MS", "${M}deadlines.lease", D),
            SharedVariable("SNODRA_DEADLINES_RETENTION_MS", "${M}deadlines.retention", D),
            SharedVariable("SNODRA_EXTERNAL_CALLS_LEASE_MS", "${M}external.calls.lease", D),
            SharedVariable("SNODRA_EXTERNAL_CALLS_RETENTION_MS", "${M}external.calls.retention", D),
        )
    }
}
