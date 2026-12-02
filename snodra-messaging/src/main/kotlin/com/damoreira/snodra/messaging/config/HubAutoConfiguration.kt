package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.CommandBus
import com.damoreira.snodra.messaging.QueryBus
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.codec.SchemaGenerator
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.hub.HubClientMetrics
import com.damoreira.snodra.messaging.hub.HubBus
import com.damoreira.snodra.messaging.hub.DefaultHubChannelFactory
import com.damoreira.snodra.messaging.hub.HubChannelFactory
import com.damoreira.snodra.messaging.hub.HubClientCertificate
import com.damoreira.snodra.messaging.hub.HubTls
import com.damoreira.snodra.messaging.hub.HubToken
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.messaging.hub.HubOAuth2
import com.damoreira.snodra.messaging.hub.HubTokenProvider
import com.damoreira.snodra.messaging.hub.TokenEndpoint
import com.damoreira.snodra.messaging.hub.HubSettings
import com.damoreira.snodra.messaging.hub.HubTargets
import com.damoreira.snodra.messaging.hub.InboundRequestDispatcher
import com.damoreira.snodra.messaging.hub.SubscriptionRegistry
import com.damoreira.snodra.messaging.hub.Declared
import com.damoreira.snodra.messaging.hub.declaredBy
import com.damoreira.snodra.messaging.handler.HandlerMethod
import com.damoreira.snodra.messaging.saga.SagaStage
import com.damoreira.snodra.messaging.events.ProcessorStatusSource
import com.damoreira.snodra.messaging.metrics.MessagingMetrics
import com.damoreira.snodra.messaging.metrics.NoopMessagingMetrics
import com.damoreira.snodra.messaging.control.ProcessorControl
import com.damoreira.snodra.messaging.hub.NO_PROCESSOR_CONTROL
import com.damoreira.snodra.messaging.security.ForwardedIdentityResolver
import com.damoreira.snodra.messaging.tracing.TraceHeaders
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.SmartLifecycle
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.Environment
import org.springframework.core.io.ResourceLoader
import java.time.Duration
import java.util.concurrent.Executors
import java.net.URI
import java.nio.file.Path

/**
 * The hub transport: [HubConnections] (one [com.damoreira.snodra.messaging.hub.HubConnection] per hub named by
 * `snodra.messaging.hub.address`), started by [HubLifecycle] once the context is refreshed, and [HubBus] as the default
 * [CommandBus] and [QueryBus]. Off with `snodra.messaging.hub.enabled=false` ([LocalBusAutoConfiguration] provides the buses then).
 *
 * Channels are built by the `snodraHubChannelFactory` bean ([HubChannelFactory], target -> channel), called once per
 * connection attempt; define a bean with that name to override it (tests point it at in-process hubs).
 */
@AutoConfiguration(after = [SnodraMessagingAutoConfiguration::class])
@ConditionalOnProperty(prefix = "snodra.messaging.hub", name = ["enabled"], havingValue = "true", matchIfMissing = true)
class HubAutoConfiguration {

    /**
     * The client certificate of `hub.tls.client-cert-file` / `client-key-file` (mTLS), or null without them: read and checked here, so a
     * file that cannot be used, a key that does not match, a certificate that does not name this service, or a static token or OAuth2 next
     * to it fails the startup naming the settings. One instance, shared by the channel factory (which presents it) and the connections (which
     * roll over to a renewed pair).
     */
    @Bean
    @ConditionalOnMissingBean
    fun snodraHubClientCertificate(properties: SnodraMessagingProperties, environment: Environment): HubClientCertificate? {
        val tls = properties.hub.tls
        val certFile = tls.clientCertFile ?: return null
        val keyFile = checkNotNull(tls.clientKeyFile) { "snodra.messaging.hub.tls.client-key-file is not set" }
        // Setting the certificate implies TLS; saying "no TLS" next to it is a contradiction that would otherwise be resolved silently.
        if (environment.getProperty("snodra.messaging.hub.tls.enabled")?.trim().equals("false", ignoreCase = true)) {
            throw IllegalStateException(
                "snodra.messaging.hub.tls.client-cert-file is set but snodra.messaging.hub.tls.enabled is false: a client certificate is presented over TLS, " +
                    "remove tls.enabled or set it to true",
            )
        }
        rejectOtherCredentials(properties.hub, environment)
        return HubClientCertificate(certFile, keyFile, properties.serviceName)
    }

    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean(name = [CHANNEL_FACTORY])
    fun snodraHubChannelFactory(properties: SnodraMessagingProperties, certificate: ObjectProvider<HubClientCertificate>): HubChannelFactory {
        val tls = properties.hub.tls
        val clientCertificate = certificate.getIfAvailable()
        if (!tls.enabled && clientCertificate == null && (tls.caFile != null || tls.serverName != null)) {
            log.warn("snodra.messaging.hub.tls.ca-file / server-name are set but snodra.messaging.hub.tls.enabled is false: talking plain text to the hub")
        }
        // A bad CA file fails the startup here, with the setting's name, instead of failing every connection attempt.
        return DefaultHubChannelFactory(HubTls(tls.enabled, tls.caFile, tls.serverName, clientCertificate)).also { it.validate() }
    }

    @Bean
    @ConditionalOnMissingBean
    fun inboundRequestDispatcher(invoker: HandlerInvoker, identities: ForwardedIdentityResolver, codec: JsonCodec) =
        InboundRequestDispatcher(invoker, identities, codec)

    @Bean
    @ConditionalOnMissingBean
    fun hubLifecycle(
        properties: SnodraMessagingProperties,
        @Qualifier(CHANNEL_FACTORY) channelFactory: HubChannelFactory,
        dispatcher: InboundRequestDispatcher,
        registry: HandlerRegistry,
        subscriptions: SubscriptionRegistry,
        environment: Environment,
        certificate: ObjectProvider<HubClientCertificate>,
        processorStatus: ObjectProvider<ProcessorStatusSource>,
        processorControl: ObjectProvider<ProcessorControl>,
        codec: JsonCodec,
        typeResolver: MessageTypeResolver,
        sagaStages: ObjectProvider<SagaStage>,
        resourceLoader: ResourceLoader,
    ): HubLifecycle {
        val hub = properties.hub
        // First: a client certificate next to a token or OAuth2 fails with that message, before any token file is read.
        val clientCertificate = certificate.getIfAvailable()
        // The connect loop, stream collector and heartbeats stay on Default; handlers get virtual threads (see HubConnection).
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("snodra-server"))
        val token = hubToken(hub, environment)
        // One provider for every hub connection: N hubs, one access token (a failure here is a startup error, before any thread runs).
        val provider = hubOAuth2(properties, environment, token)?.let { HubTokenProvider(TokenEndpoint(it), scope) }
        val settings = HubSettings(
            hub.requestTimeout, hub.reconnectBackoff.min, hub.reconnectBackoff.max, hub.streamCreditTimeout, token, provider,
            clientCertificate,
        )
        val handlerDispatcher = Executors.newVirtualThreadPerTaskExecutor().asCoroutineDispatcher()
        val connections = HubConnections(
            targets = HubTargets.parse(hub.address),
            channelFactory = channelFactory,
            serviceName = properties.serviceName,
            instanceId = properties.instanceId,
            settings = settings,
            inbound = dispatcher::dispatch,
            scope = scope,
            handlerDispatcher = handlerDispatcher,
            maxConcurrentHandlers = hub.maxConcurrentHandlers,
            loadFactor = hub.loadFactor,
            tags = hub.tags,
            statusInterval = hub.statusInterval,
            inboundStream = dispatcher::dispatchStream,
            subscriptions = subscriptions,
            inboundSubscription = dispatcher::dispatchSubscription,
            // Looked up per report: the event processors (EventsAutoConfiguration) may not exist, or not yet.
            processors = { processorStatus.getIfAvailable()?.processorStatuses().orEmpty() },
            // Looked up per request, as the status: an instance without event processors answers UNKNOWN_PROCESSOR.
            control = { request, reply -> (processorControl.getIfAvailable() ?: NO_PROCESSOR_CONTROL).handle(request, reply) },
        )
        // The documents come from the application's codec: the property names a schema declares are the ones its mapper writes.
        val contracts = MessageContracts(typeResolver, SchemaGenerator(typeResolver, codec.mapper), resourceLoader.classLoader ?: HubLifecycle::class.java.classLoader)
        return HubLifecycle(
            connections, registry, scope, handlerDispatcher, subscriptions = subscriptions,
            declare = { handlers -> declaredBy(handlers, sagaStages.orderedStream().toList(), contracts) },
        )
    }

    @Bean
    fun hubConnections(lifecycle: HubLifecycle): HubConnections = lifecycle.connections

    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean
    fun hubBus(
        connections: HubConnections,
        registry: HandlerRegistry,
        invoker: HandlerInvoker,
        codec: JsonCodec,
        typeResolver: MessageTypeResolver,
        traceHeaders: TraceHeaders,
        properties: SnodraMessagingProperties,
        metrics: ObjectProvider<MessagingMetrics>,
    ) = HubBus(
        connections, registry, invoker, codec, typeResolver,
        forwardJwt = properties.security.forwardJwt,
        traceHeaders = traceHeaders,
        requestTimeout = properties.hub.requestTimeout,
        priorities = properties.hub.priorities,
        retry = properties.hub.retry.policy(),
        metrics = metrics.getIfAvailable { NoopMessagingMetrics },
        alwaysThroughHub = properties.hub.alwaysRouteThroughHub,
    )

    // Facades delegate instead of returning hubBus itself: an object implementing both interfaces would make each
    // facade bean a by-type match for the other one and clash with a user bean that overrides only one of them.
    @Bean
    @ConditionalOnMissingBean(CommandBus::class)
    fun commandBus(@Qualifier("hubBus") hubBus: HubBus): CommandBus = object : CommandBus by hubBus {}

    @Bean
    @ConditionalOnMissingBean(QueryBus::class)
    fun queryBus(@Qualifier("hubBus") hubBus: HubBus): QueryBus = object : QueryBus by hubBus {}

    /** The hub connection meters, when Micrometer's `MeterBinder` is on the classpath (Boot binds the bean to its registry). */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = ["io.micrometer.core.instrument.binder.MeterBinder"])
    class HubClientMetricsConfiguration {
        @Bean
        @ConditionalOnMissingBean
        fun snodraHubClientMetrics(connections: HubConnections): HubClientMetrics = HubClientMetrics(connections)
    }

    private val log = LoggerFactory.getLogger(HubAutoConfiguration::class.java)

    /** A client certificate is the service's one credential: a static token or OAuth2 next to it would be refused by the hub. */
    private fun rejectOtherCredentials(hub: SnodraMessagingProperties.Hub, environment: Environment) {
        fun env(name: String) = environment.getProperty(name)?.takeIf { it.isNotBlank() }
        val other = listOfNotNull(
            "snodra.messaging.hub.token".takeIf { !hub.token.isNullOrBlank() },
            "snodra.messaging.hub.token-file".takeIf { hub.tokenFile != null },
            TOKEN_ENV.takeIf { env(it) != null },
            TOKEN_FILE_ENV.takeIf { env(it) != null },
            "snodra.messaging.hub.oauth2.token-uri".takeIf { hub.oauth2.tokenUri != null },
            OAUTH2_TOKEN_URI_ENV.takeIf { env(it) != null },
        )
        if (other.isNotEmpty()) {
            throw IllegalStateException(
                "snodra.messaging.hub.tls.client-cert-file and ${other.joinToString(", ")} are both set: a service authenticates with one credential kind " +
                    "(a certificate, a static token or OAuth2), remove one",
            )
        }
    }

    /**
     * The hub token: `hub.token-file` (the only source when set, re-read on every reconnect), else `hub.token`; each falls
     * back to the plain environment variable `SNODRA_SERVER_TOKEN_FILE` / `SNODRA_SERVER_TOKEN` (the name the hub's own
     * documentation uses; relaxed binding alone only maps `SNODRA_MESSAGING_HUB_TOKEN`) when its property is unset.
     */
    private fun hubToken(hub: SnodraMessagingProperties.Hub, environment: Environment): HubToken {
        val file = hub.tokenFile ?: environment.getProperty(TOKEN_FILE_ENV)?.takeIf { it.isNotBlank() }?.let { Path.of(it) }
        val inline = hub.token ?: environment.getProperty(TOKEN_ENV)
        if (file != null && !inline.isNullOrBlank()) {
            log.info("Both a hub token and a hub token file are configured: using the token file {}", file)
        }
        return HubToken.of(inline, file)
    }

    /**
     * The OAuth2 client-credentials settings: `hub.oauth2.*`, each falling back to the plain `SNODRA_SERVER_OAUTH2_*` variable
     * when its property is unset; null when no token URI is set. Checked here so a mistake fails the startup naming the setting:
     * a static token as well, an OAuth2 setting without a token URI, no secret, a secret file that cannot be read, a CA file that cannot be used, a URI that is not http(s).
     */
    private fun hubOAuth2(properties: SnodraMessagingProperties, environment: Environment, token: HubToken): HubOAuth2? {
        val o = properties.hub.oauth2
        fun env(name: String) = environment.getProperty(name)?.takeIf { it.isNotBlank() }
        val tokenUri = o.tokenUri ?: env(OAUTH2_TOKEN_URI_ENV)?.let {
            try { URI.create(it.trim()) } catch (e: IllegalArgumentException) { throw IllegalStateException("$OAUTH2_TOKEN_URI_ENV is not a URI: ${e.message}", e) }
        }
        val secret = o.clientSecret?.takeIf { it.isNotBlank() } ?: env(OAUTH2_CLIENT_SECRET_ENV)
        val secretFile = o.clientSecretFile ?: env(OAUTH2_CLIENT_SECRET_FILE_ENV)?.let { Path.of(it.trim()) }
        if (tokenUri == null) {
            // A stray setting is a misconfigured service that would run unauthenticated, so it fails the startup.
            val stray = listOfNotNull(
                "snodra.messaging.hub.oauth2.client-id".takeIf { !o.clientId.isNullOrBlank() },
                "snodra.messaging.hub.oauth2.client-secret".takeIf { !o.clientSecret.isNullOrBlank() },
                "snodra.messaging.hub.oauth2.client-secret-file".takeIf { o.clientSecretFile != null },
                "snodra.messaging.hub.oauth2.scope".takeIf { !o.scope.isNullOrBlank() },
                "snodra.messaging.hub.oauth2.ca-file".takeIf { o.caFile != null },
                OAUTH2_CLIENT_ID_ENV.takeIf { env(it) != null },
                OAUTH2_CLIENT_SECRET_ENV.takeIf { env(it) != null },
                OAUTH2_CLIENT_SECRET_FILE_ENV.takeIf { env(it) != null },
                OAUTH2_SCOPE_ENV.takeIf { env(it) != null },
                OAUTH2_CA_ENV.takeIf { env(it) != null },
            )
            if (stray.isNotEmpty()) {
                throw IllegalStateException(
                    "${stray.joinToString(", ")} set but neither snodra.messaging.hub.oauth2.token-uri nor $OAUTH2_TOKEN_URI_ENV is: " +
                        "set the token URI to authenticate with a JWT, or remove the OAuth2 settings",
                )
            }
            return null
        }
        if (token !== HubToken.NONE) {
            throw IllegalStateException(
                "snodra.messaging.hub.oauth2.token-uri and a static hub token (snodra.messaging.hub.token / token-file, " +
                    "SNODRA_SERVER_TOKEN / SNODRA_SERVER_TOKEN_FILE) are both set: a service authenticates with one of them, remove one",
            )
        }
        if (secret == null && secretFile == null) {
            throw IllegalStateException("snodra.messaging.hub.oauth2.token-uri is set but neither snodra.messaging.hub.oauth2.client-secret nor client-secret-file is")
        }
        val source = HubOAuth2.secretSource(secret, secretFile)
        try {
            source() // an unreadable or empty secret file fails the startup, not every token fetch
        } catch (e: java.io.IOException) {
            throw IllegalStateException("snodra.messaging.hub.oauth2.client-secret-file: ${e.message}", e)
        }
        val oauth2 = try {
            HubOAuth2(tokenUri, o.clientId ?: env(OAUTH2_CLIENT_ID_ENV) ?: properties.serviceName, source, o.scope ?: env(OAUTH2_SCOPE_ENV),
                o.caFile ?: env(OAUTH2_CA_ENV)?.let { Path.of(it.trim()) })
        } catch (e: IllegalArgumentException) {
            throw IllegalStateException("snodra.messaging.hub.oauth2: ${e.message}", e)
        }
        if (tokenUri.scheme == "http" && !isLocalName(tokenUri.host)) {
            log.warn(
                "The OAuth2 token endpoint {} is plain http over a routed name: the client secret and the access token cross the network in the clear. Use https unless this is a trusted compose network",
                "http://${tokenUri.host}",
            )
        }
        return oauth2
    }

    /** Loopback or a single-label name (a compose service): no dot in it, or `localhost`, `127.x`, `::1`. */
    private fun isLocalName(host: String): Boolean =
        '.' !in host && ':' !in host || host == "localhost" || host.startsWith("127.") || host == "::1" || host == "[::1]"

    companion object {
        const val CHANNEL_FACTORY = "snodraHubChannelFactory"
        const val TOKEN_ENV = "SNODRA_SERVER_TOKEN"
        const val TOKEN_FILE_ENV = "SNODRA_SERVER_TOKEN_FILE"
        const val OAUTH2_TOKEN_URI_ENV = "SNODRA_SERVER_OAUTH2_TOKEN_URI"
        const val OAUTH2_CLIENT_ID_ENV = "SNODRA_SERVER_OAUTH2_CLIENT_ID"
        const val OAUTH2_CLIENT_SECRET_ENV = "SNODRA_SERVER_OAUTH2_CLIENT_SECRET"
        const val OAUTH2_CLIENT_SECRET_FILE_ENV = "SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE"
        const val OAUTH2_SCOPE_ENV = "SNODRA_SERVER_OAUTH2_SCOPE"
        const val OAUTH2_CA_ENV = "SNODRA_SERVER_OAUTH2_CA"
    }
}

/**
 * Starts the [connections] after every singleton is initialised (so every handler bean is in the registry), announcing
 * the registry's command, exclusive query and shared query types with the contract of each and of every consumed event
 * type ([declare], applied to one snapshot of the registry's handlers, so the lists and the contracts always agree), and
 * re-announcing them whenever handlers are added later.
 *
 * The contracts are computed before the first announce and before any connection opens: a schema that cannot be generated, a
 * version below 1 or two handlers of one event type that disagree fail the startup there, naming the type. After the start the
 * same check runs on the handlers of a bean about to be added ([HandlerRegistry.beforeAdd]), so a bean whose contract is invalid
 * fails its own creation and leaves nothing of it registered, announced or declared.
 *
 * Phase [PHASE] is below the web server's start/stop phase (`WebServerApplicationContext.START_STOP_LIFECYCLE_PHASE`,
 * `DEFAULT_PHASE - 2048` in Boot 4.1), so the hub connection starts before the server accepts traffic and stops only
 * after the graceful HTTP drain (`GRACEFUL_SHUTDOWN_PHASE`, `DEFAULT_PHASE - 1024`) and the server stop.
 *
 * On stop it first announces an empty registration so the hubs stop routing to this instance, then ends every
 * subscription it serves with a clean `ReplyEnd` ([subscriptions], best effort: the hub treats it as that target's emitter
 * completing), waits up to [drainTimeout] for incoming handlers still running, then closes the stream, cancels [scope]
 * and closes [handlerDispatcher].
 */
class HubLifecycle(
    val connections: HubConnections,
    private val registry: HandlerRegistry,
    private val scope: CoroutineScope,
    private val handlerDispatcher: ExecutorCoroutineDispatcher? = null,
    private val drainTimeout: Duration = Duration.ofSeconds(5),
    private val subscriptions: SubscriptionRegistry? = null,
    private val declare: (List<HandlerMethod>) -> Declared = Declared::listsOf,
) : SmartLifecycle {
    private val log = LoggerFactory.getLogger(HubLifecycle::class.java)
    @Volatile private var running = false

    @Synchronized
    override fun start() {
        if (running) return
        val declared = try {
            declare(registry.handlers())
        } catch (e: RuntimeException) {
            scope.cancel() // nothing was started: no connection is opened, nothing is announced
            handlerDispatcher?.close()
            throw e
        }
        running = true // before the first announce: announce() is a no-op once stopped
        announce(declared)
        // A handler added later is checked with everything registered already; a bad one is refused before it is added.
        registry.beforeAdd { added -> declare(registry.handlers() + added) }
        registry.onChange { if (running) announce(declare(registry.handlers())) }
        connections.start()
    }

    @Synchronized
    override fun stop() {
        if (!running) return
        running = false
        try {
            runBlocking {
                connections.register(emptySet(), emptySet())
                val deregistered = runCatching { connections.awaitRegistered(Duration.ofSeconds(1)) }.getOrDefault(false)
                if (!deregistered) log.debug("Not every hub confirmed the empty registration before shutdown")
                // Subscribers are told now, not after a slow handler drained; stopping the connections writes the ends before it closes the stream.
                subscriptions?.endAll()
                if (!connections.awaitHandlersIdle(drainTimeout)) {
                    log.warn("{} incoming hub request(s) still running after {}; stopping anyway", connections.inFlightHandlers.value, drainTimeout)
                }
                connections.stop()
            }
        } finally {
            scope.cancel()
            handlerDispatcher?.close()
        }
    }

    override fun isRunning(): Boolean = running
    override fun getPhase(): Int = PHASE

    private fun announce(declared: Declared) {
        if (running) {
            connections.register(
                declared.commandTypes, declared.exclusiveQueryTypes, declared.sharedQueryTypes, declared.subscriptionQueryTypes,
                declared.contracts, declared.eventContracts,
            )
        }
    }

    companion object {
        /** `WebServerApplicationContext.START_STOP_LIFECYCLE_PHASE - 1` (the class is not on the starter's classpath). */
        const val PHASE = SmartLifecycle.DEFAULT_PHASE - 2049
    }
}
