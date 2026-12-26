package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.DurationText
import com.damoreira.snodra.server.v1.ErrorCode
import com.damoreira.snodra.server.v1.EventContract
import com.damoreira.snodra.server.v1.MessageContract
import com.damoreira.snodra.server.v1.ProcessorStatus
import com.damoreira.snodra.server.v1.Reply
import com.damoreira.snodra.server.v1.ReplyPart
import com.damoreira.snodra.server.v1.Request
import com.damoreira.snodra.server.v1.ServerMessage
import com.damoreira.snodra.messaging.HubRegistrationRejectedException
import com.damoreira.snodra.messaging.HubUnavailableException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import java.net.InetAddress
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * This instance's connections to every hub (multi-hub HA): one [HubConnection] (one `Connect` stream, with its
 * own handshake, heartbeat and reconnect backoff) per hub target, all sending the identical
 * registration. With a single target it behaves like that one connection.
 *
 * - **Targets**: [HubTargets.Static] connects to each listed target; [HubTargets.Dns] resolves the name every
 *   [dnsRefresh] (one address family, [HubTargets.pickAddresses]), connects to new addresses, and closes a vanished one
 *   once idle (it first announces an empty registration, then waits up to [dnsRefresh] for its requests and handlers).
 *   An address resolved again while its connection is still draining revives that connection (its registration is
 *   announced again) instead of opening a second stream. A failed or empty resolution keeps the current connections.
 * - **Dedupe**: a hub is its `RegisterAck.hub_id`. The first target to acknowledge an id
 *   owns it for as long as that target is kept, live or reconnecting: the hub keeps one session per instance id, so a
 *   second target of the same hub (an alias) replaces the owner's session with its `Register`, and the owner's stream
 *   ends before the alias's ack arrives. A target that acknowledges an owned id is therefore closed and parked
 *   (logged once), never made the owner; the owner reconnects. A parked target is retried only once its owner is gone
 *   (no longer resolved, or answering another id); with DNS it is dropped when no longer resolved.
 * - **Live hubs**: the kept connections whose stream completed its handshake ([liveHubIds]).
 * - **Routing**: a request with a routing key goes to the live hub chosen by [Rendezvous] over (key, hub id); any other
 *   round-robin over the live hubs. Replies to incoming requests go on the stream they arrived on ([HubConnection]).
 * - **Failover**: a request that its hub could not take before writing it (the stream closed, or broke with the
 *   request still queued) goes to another live hub; when none is left the call waits for the set of live hubs to change.
 *   Waiting for a hub and trying the hubs is bounded by the request's `timeout_ms` when set (the caller's
 *   `SendOptions.timeout` or `request-timeout`), else `requestTimeout`, else 5 s; it ends there with
 *   [HubUnavailableException]. A request sent again keeps its id and carries its `timeout_ms` unchanged (each hop is guarded
 *   by the full bound). One whose stream broke while it was still queued moves at most [MAX_UNWRITTEN_MOVES] times; the next
 *   such loss fails it as never sent ([HubUnavailableException]). A request already written fails with
 *   `HubConnectionLostException`.
 * - **Scatter-gather**: one gather goes to one live hub, round-robin like an unkeyed request. A gather not yet written
 *   fails over like a request; once written, a broken stream fails it with `HubConnectionLostException` (the parts
 *   already received are not asked again).
 * - **Streaming**: a streaming query goes to one live hub, chosen and failed over exactly like a gather. Its
 *   `timeout_ms` is the idle timeout and is sent whole, as every request's; a collector exception (`StreamCollectorException`)
 *   is never a reason to fail over.
 * - **Subscriptions**: a subscription goes to one live hub, chosen and failed over like a gather. `timeout_ms`
 *   bounds the initial request and is sent whole, as for a unary request. Instances
 *   serve subscriptions from every hub they are connected to through one shared [SubscriptionRegistry].
 * - **Permits**: a stream announces `ceil(maxConcurrentHandlers / N)` initial permits, N = 1 (itself) + the other kept
 *   hubs that are live or still on their first connect attempt. Whenever that set changes, every live hub's stream is
 *   topped up to `ceil(maxConcurrentHandlers / N)` with N = the kept hubs that are live or on their first attempt:
 *   `Permits{count = max(0, ceil(max / N) - offered), grant = ceil(max / N)}`, offered = what the stream announced plus
 *   its earlier top-ups; the grant raises the hub's permit cap on the session (otherwise `initial_permits`). So the
 *   survivors of an outage (or of a hub that failed its first attempt) serve at full capacity, flaps never add up, a
 *   hub that joins or returns gets `ceil(max / N)` on its new stream, and nothing is ever revoked. One [HandlerGate] keeps the local bound at [maxConcurrentHandlers] over all hubs.
 * - **Client certificate rotation**: with [HubSettings.clientCertificate], every [certificateCheckInterval] the files are
 *   read ([HubClientCertificate.refresh]); when a renewed, valid pair was adopted, the instance first waits a random delay (uniform in
 *   [0, min([rolloverMaxDelay], 10 % of what is left of the pair its streams present)], once per pair, so replicas that see the same renewed
 *   file do not all deregister at once), reads the files again, and rolls the connections whose stream presents an older pair over
 *   **one hub at a time** ([HubConnection.rollOver]): the hub is told this instance is stopping, the work in flight on its stream is awaited
 *   ([rolloverDrainTimeout]; the streams and subscriptions this instance itself consumes are not: they have no end of their own and are cut by
 *   the roll), the stream is closed gracefully and a new one registers with the new pair ([rolloverReconnectTimeout]); only then the next hub.
 *   A hub with another live hub leaves routing at once; the only hub leaves it after its work in flight finished (from then until its new stream
 *   registers, up to the drain plus the reconnect, a sender of this instance waits within its call's deadline and other services get
 *   `NO_HANDLER`). Open subscriptions of the rolled stream end (the hub tells their subscribers `HANDLER_DISCONNECTED`). A roll that does not
 *   complete stops the rollover for that pair (one ERROR); the remaining hubs keep the old pair until the files change again. An unexpected
 *   exception in a check is logged once and the next tick checks again.
 * - **Status**: every [statusInterval], and whenever the live set changes (a handshake, a stream lost, a roll, a DNS target no
 *   longer resolved), each live hub gets an `InstanceStatus` with the
 *   ids of the live hubs, the handlers in flight and the event processors ([processors]).
 */
class HubConnections(
    private val targets: HubTargets,
    private val channelFactory: HubChannelFactory,
    private val serviceName: String,
    val instanceId: String,
    private val settings: HubSettings,
    private val inbound: suspend (Request) -> Reply,
    private val scope: CoroutineScope,
    private val handlerDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val maxConcurrentHandlers: Int = 256,
    private val loadFactor: Int = 100,
    private val tags: Map<String, String> = emptyMap(),
    private val statusInterval: Duration = HubProtocol.STATUS_INTERVAL,
    private val dnsRefresh: Duration = HubProtocol.DNS_REFRESH,
    private val resolver: suspend (String) -> List<InetAddress> = { host ->
        withContext(Dispatchers.IO) { InetAddress.getAllByName(host).toList() }
    },
    /** Serves `mode = STREAMING` requests; see [HubConnection]. */
    private val inboundStream: StreamingInbound = NO_STREAMING_HANDLERS,
    /** The subscriptions this instance serves over every hub; see [HubConnection]. */
    private val subscriptions: SubscriptionRegistry = SubscriptionRegistry(),
    /** Admits `mode = SUBSCRIPTION` requests; see [HubConnection]. */
    private val inboundSubscription: SubscriptionInbound = NO_SUBSCRIPTION_HANDLERS,
    /** How often the client certificate files are read for a renewed pair: the hub's heartbeat period, the tick of the other file checks. */
    private val certificateCheckInterval: Duration = HubProtocol.CERTIFICATE_CHECK_INTERVAL,
    /** The longest a rollover waits, per hub, for the work in flight on the old stream before it closes it anyway. */
    private val rolloverDrainTimeout: Duration = HubProtocol.ROLLOVER_DRAIN_TIMEOUT,
    /** The longest a rollover waits, per hub, for the new stream to register before it leaves the other hubs on the old pair until the next tick. */
    private val rolloverReconnectTimeout: Duration = HubProtocol.ROLLOVER_RECONNECT_TIMEOUT,
    /**
     * The longest this instance waits after it first sees a renewed pair before it starts rolling the hubs onto it: the wait is uniform
     * in [0, min([rolloverMaxDelay], 10 % of the remaining validity of the pair the streams present)], so replicas that see the same renewed
     * file within one tick do not all deregister at once. Zero for no wait (tests).
     */
    private val rolloverMaxDelay: Duration = HubProtocol.ROLLOVER_MAX_DELAY,
    /** The random source of the wait before a rollover: a value in [0, 1). Replaced in tests. */
    private val rolloverRandom: () -> Double = { ThreadLocalRandom.current().nextDouble() },
    /**
     * The status of this instance's event processors, read once per report and sent to every live hub. Must
     * return at once from in-memory state; one that throws sends the report without processors.
     */
    private val processors: () -> List<ProcessorStatus> = { emptyList() },
    /** Serves the `ControlRequest`s of every hub; see [HubConnection]. */
    private val control: ControlInbound = NO_PROCESSOR_CONTROL,
    /** Stamps [HubRejection.at] (display only: refusals are ordered by when they were recorded, whatever the clock does). */
    private val clock: Clock = Clock.systemUTC(),
    /** The listeners every hub notice goes to, read per notice; see [HubConnection]. */
    private val noticeListeners: () -> List<HubNoticeListener> = { emptyList() },
) : HubTransport {
    private val log = LoggerFactory.getLogger(HubConnections::class.java)

    private val gate = HandlerGate(maxConcurrentHandlers)

    init {
        require(!statusInterval.isZero && !statusInterval.isNegative) { "statusInterval must be positive, was ${DurationText.of(statusInterval)}" }
    }

    private class Member(val connection: HubConnection, val watcher: Job)

    private val lock = Any() // guards everything below except the flows
    private val active = LinkedHashMap<String, Member>() // target -> member, in configuration or resolution order
    private val draining = mutableListOf<Member>()
    private val owners = HashMap<String, HubConnection>() // hub id -> the kept connection that answered it first
    private val parked = HashMap<String, String>() // target closed as a duplicate -> the hub id it answered
    private var resolvedTargets: List<String> = emptyList() // latest DNS answer (DNS targets only)
    private class Types(
        val commands: Set<String>,
        val queries: Set<String>,
        val shared: Set<String>,
        val subscriptions: Set<String>,
        val contracts: List<MessageContract>,
        val events: List<EventContract>,
    )
    private var types: Types? = null
    private var started = false
    private var stopped = false
    private val jobs = mutableListOf<Job>()

    private val live = MutableStateFlow<List<HubConnection>>(emptyList())
    private val shuttingDown = MutableStateFlow(false)
    private val anyLive = MutableStateFlow(false)
    private val roundRobin = AtomicInteger()

    /** True while at least one hub is live. */
    val connected: StateFlow<Boolean> = anyLive.asStateFlow()

    private val latest = MutableStateFlow<HubRejection?>(null)

    /**
     * The newest refusal of this instance's registration by any hub (`ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
     * `UNAUTHENTICATED`, `PERMISSION_DENIED`): set on every refusal, replaced only by a newer one, never cleared by a later acceptance (nor when its
     * hub leaves the targets); null while no hub ever refused. "Newer" is the order the refusals were recorded in, never the
     * clock's (a clock stepped back does not hide a later refusal). The client's own check of an expired client certificate sets it
     * too (`UNAUTHENTICATED`, see [HubRejection]). A failure to get an access token is not a hub's refusal and is not kept here
     * ([awaitRegistered] and [authStatus] report it).
     */
    val latestRejection: StateFlow<HubRejection?> = latest.asStateFlow()

    /** The [REJECTION_SEQ] of [latest]; guarded by [latest]'s monitor. */
    private var latestSeq = -1L

    /** Keeps [rejection] unless a refusal recorded after it is kept already: by [seq], never by [HubRejection.at] (a clock may step back). */
    private fun keepNewer(seq: Long, rejection: HubRejection) = synchronized(latest) {
        if (seq > latestSeq) {
            latestSeq = seq
            latest.value = rejection
        }
    }

    /** Incoming requests of every hub currently being handled (or waiting for a handler permit). */
    val inFlightHandlers: StateFlow<Int> get() = gate.inFlightHandlers

    /**
     * Test hook: runs after a hub is chosen for a request and before the request (as it will be sent) is handed to it. A
     * [HubUnavailableException] it throws counts as that hub not taking the request.
     */
    internal var beforeWrite: (suspend (HubConnection, Request) -> Unit)? = null

    /** Ids of the live hubs, in target order. */
    fun liveHubIds(): List<String> = live.value.mapNotNull { it.hubId }

    /**
     * How this instance authenticates to the hubs and the health of its credential: the kind, a JWT's expiry, the last
     * token fetch error, fetch counts by result and refreshes sent. Read-only and cheap; safe to call from a health indicator.
     */
    fun authStatus(): HubAuthStatus {
        val provider = settings.tokenProvider
        val certificate = settings.clientCertificate
        val kind = when {
            certificate != null -> HubAuthKind.CERTIFICATE
            provider != null -> HubAuthKind.JWT
            settings.token.current() != null -> HubAuthKind.TOKEN
            else -> HubAuthKind.NONE
        }
        return HubAuthStatus(
            kind = kind,
            tokenExpiresAt = provider?.usable()?.expiresAt,
            lastTokenError = provider?.lastError?.value,
            tokenFetches = provider?.let { p -> TokenFetchResult.entries.associate { it.label to p.fetches(it) } }.orEmpty(),
            credentialsRefreshesSent = refreshesSent.get(),
            certificateFingerprint = certificate?.current?.fingerprint,
            certificateService = certificate?.current?.service,
            certificateExpiresAt = certificate?.current?.notAfter,
            certificateRotations = certificate?.rotations ?: 0,
        )
    }

    /**
     * `ClientMessage.credentials` written since this client started, over every connection it ever had. One shared counter, not a sum
     * over the live connections: a connection that goes away must not make the Prometheus counter drop.
     */
    private val refreshesSent = java.util.concurrent.atomic.AtomicLong()

    internal fun credentialsRefreshesSent(): Double = refreshesSent.get().toDouble()

    /** Hub notices received since this client started, by (kind label, type): `snodra_hub_client_notices_total{kind,type}`. */
    private val noticeCounts = ConcurrentHashMap<Pair<String, String>, AtomicLong>()

    /**
     * Called with every (kind label, type) seen for the first time: each registry [HubClientMetrics] is bound to registers its counter.
     * Every [HubClientMetrics.bindTo] adds one hook, kept for as long as this client lives (as the registry's meters are).
     */
    internal val onNewNoticeKey = java.util.concurrent.CopyOnWriteArrayList<(Pair<String, String>) -> Unit>()

    /** The (kind label, type) pairs counted so far. */
    internal fun noticeKeys(): Set<Pair<String, String>> = noticeCounts.keys.toSet()

    internal fun noticesReceived(key: Pair<String, String>): Double = noticeCounts[key]?.get()?.toDouble() ?: 0.0

    /** The notices not yet handed to the listeners, in arrival order over every hub. */
    private val notices = Channel<HubNotice>(Channel.UNLIMITED)

    /** On a connection's read loop: counts [notice] and queues it for the listeners' lane. */
    private fun noticeReceived(notice: HubNotice) {
        val key = notice.kind.label to notice.type
        var added = false
        noticeCounts.computeIfAbsent(key) { added = true; AtomicLong() }.incrementAndGet()
        if (added) onNewNoticeKey.forEach { register -> runCatching { register(key) }.onFailure { log.warn("Registering the notice counter for {} failed: {}", key, it.toString()) } }
        notices.trySend(notice)
    }

    /** The listeners' lane, once started; awaited (bounded) by [stop]. */
    private var noticeLane: Job? = null

    /** Guards [noticesStopped] and [noticeInCall]: a listener call starts only while the lane is not stopped, in one step. */
    private val noticeLock = Any()

    /** Set by [stop] once it stopped waiting for the lane: no listener call starts any more. */
    @Volatile private var noticesStopped = false

    /** True while a listener call runs on the lane. */
    private var noticeInCall = false

    /**
     * The listeners' lane: one notice at a time, in arrival order, never on a read loop; a listener that throws is logged and skipped.
     * Ends when [stop] closed the queue and it is empty, or when [stop] gave up waiting ([noticesStopped]).
     */
    private suspend fun deliverNotices() {
        for (notice in notices) {
            if (noticesStopped) return
            val listeners = runCatching(noticeListeners).getOrElse {
                log.warn("Looking up the hub notice listeners failed: {}", it.toString())
                emptyList()
            }
            for (listener in listeners) {
                synchronized(noticeLock) {
                    if (noticesStopped) return
                    noticeInCall = true
                }
                try {
                    listener.onNotice(notice)
                } catch (e: Throwable) {
                    // Only the lane's own cancellation ends it: a listener's CancellationException is a failure like any other.
                    if (e is CancellationException && !currentCoroutineContext().isActive) throw e
                    // Any Throwable, an Error too: the lane must outlive every listener, or the notices behind it pile up unseen.
                    log.warn("Hub notice listener {} failed on the {} notice for {}", listener::class.java.name, notice.kind.label, notice.type, e)
                } finally {
                    synchronized(noticeLock) { noticeInCall = false }
                }
            }
        }
    }

    /**
     * No notice is queued after this; the queued ones get at most [NOTICE_DRAIN_TIMEOUT] to reach the listeners. Past it no listener
     * call starts any more (one already running is not interrupted) and the notices left are dropped, logged at debug with their count.
     */
    private suspend fun stopNotices() {
        notices.close()
        val lane = synchronized(lock) { noticeLane } ?: return
        if (withTimeoutOrNull(NOTICE_DRAIN_TIMEOUT.toMillis()) { lane.join() } != null) return
        val running = synchronized(noticeLock) {
            noticesStopped = true
            noticeInCall
        }
        var dropped = 0
        while (notices.tryReceive().isSuccess) dropped++
        log.debug(
            "Hub notice listeners not done within {}: {} hub notice(s) dropped, their listeners not called{}",
            DurationText.of(NOTICE_DRAIN_TIMEOUT), dropped, if (running) " (one listener call still running)" else "",
        )
    }

    /** The kept connections (live or reconnecting), in target order; duplicates and drained targets excluded. */
    fun connections(): List<HubConnection> = synchronized(lock) { active.values.map { it.connection } }

    /** Connects to the configured hubs (resolving a DNS target first) and starts the status reports. */
    fun start() {
        synchronized(lock) {
            check(!started) { "HubConnections already started" }
            started = true
            when (targets) {
                is HubTargets.Static -> Unit
                is HubTargets.Dns -> jobs += scope.launch { resolveLoop(targets) }
            }
            jobs += scope.launch {
                while (true) {
                    delay(statusInterval.toMillis())
                    reportStatus()
                }
            }
            settings.clientCertificate?.let { certificate -> jobs += scope.launch { certificateLoop(certificate) } }
            // Not in [jobs]: [stop] lets it finish the queued notices (bounded) instead of cancelling it.
            noticeLane = scope.launch(handlerDispatcher) { deliverNotices() }
        }
        if (targets is HubTargets.Static) add(targets.targets)
    }

    /**
     * Replaces the announced handler types and their contracts (see [HubConnection.register]) on every hub; re-sent on every
     * reconnect, to hubs added later and to a drained target that comes back.
     */
    fun register(
        commandTypes: Set<String>,
        queryTypes: Set<String>,
        sharedQueryTypes: Set<String> = emptySet(),
        subscriptionQueryTypes: Set<String> = emptySet(),
        contracts: List<MessageContract> = emptyList(),
        eventContracts: List<EventContract> = emptyList(),
    ) {
        val connections = synchronized(lock) {
            types = Types(commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes, contracts, eventContracts)
            active.values.map { it.connection }
        }
        connections.forEach { it.register(commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes, contracts, eventContracts) }
    }

    /**
     * True once **every** kept hub connection confirmed the most recent [register] call, false if [timeout] passes first.
     * One hub being enough to serve is not enough here: while a configured hub is down this returns false at [timeout]
     * although the instance is already reachable through the others ([connected], [liveHubIds] tell that). Parked
     * duplicates and drained DNS targets are not kept, so they are not waited for.
     *
     * @throws HubRegistrationRejectedException if a hub rejects the registration while waiting
     */
    suspend fun awaitRegistered(timeout: Duration): Boolean = withTimeoutOrNull(timeout.toMillis()) {
        while (!allRegistered()) delay(20)
        true
    } ?: false

    private fun allRegistered(): Boolean {
        val connections = connections()
        val waiting = connections.filterNot { it.registered }
        for (c in waiting) {
            val status = c.lastRejection.value ?: continue
            throw HubRegistrationRejectedException(
                if (status.cause is HubTokenException) "no access token for $serviceName ($instanceId), not connecting to ${c.target}: ${status.cause?.message}"
                else "hub ${c.target} rejected the registration of $serviceName ($instanceId): " +
                    status.code.name + (status.description?.let { " ($it)" } ?: ""),
            )
        }
        return connections.isNotEmpty() && waiting.isEmpty()
    }

    /** True once no incoming request of any hub is being handled, false if [timeout] passes first. */
    suspend fun awaitHandlersIdle(timeout: Duration): Boolean =
        withTimeoutOrNull(timeout.toMillis()) { gate.inFlightHandlers.first { it == 0 } } != null

    /**
     * Sends [request] through one live hub (see the class comment for the choice and the failover) and returns its
     * `Reply` or `Error`, with [HubConnection.send]'s exceptions.
     */
    override suspend fun send(request: Request): ServerMessage =
        route(request, declined = { it.hasError() && it.error.code == ErrorCode.NO_HANDLER }) { connection, outgoing ->
            connection.send(outgoing, awaitStream = false)
        }

    /**
     * Sends [request] as a scatter-gather through one live hub (see the class comment), with [HubConnection.gather]'s parts,
     * result and exceptions.
     */
    override suspend fun gather(request: Request, onPart: suspend (ReplyPart) -> Unit): ServerMessage =
        route(request) { connection, outgoing ->
            connection.gather(outgoing, awaitStream = false, onPart)
        }

    /**
     * Sends [request] as a streaming query through one live hub (see the class comment), with [HubConnection.stream]'s
     * parts, result and exceptions.
     */
    override suspend fun stream(request: Request, onPart: suspend (ReplyPart) -> Unit): ServerMessage =
        route(request) { connection, outgoing ->
            connection.stream(outgoing, awaitStream = false, onPart)
        }

    /**
     * Sends [request] as a subscription query through one live hub (see the class comment), with [HubConnection.subscribe]'s
     * result and exceptions. `timeout_ms` bounds the initial request and is sent unchanged to whichever hub takes it, as for [send].
     */
    override suspend fun subscribe(request: Request): SubscribeResult =
        route(request) { connection, outgoing ->
            connection.subscribe(outgoing, awaitStream = false)
        }

    /**
     * The hub choice and failover of [send], [gather], [stream] and [subscribe]. A positive `timeout_ms` (else `request-timeout`,
     * else 5 s) bounds how long the call waits for a hub and goes on trying hubs that did not take the request. The request is
     * always sent with its own `timeout_ms`, also when it moves to another hub: each hop is guarded by the full bound. A request
     * whose stream broke while it was still queued (never written) moves at most [MAX_UNWRITTEN_MOVES] times; the next such loss
     * fails it with [HubUnavailableException]. A hub whose answer is [declined] (`NO_HANDLER` for a unary request) is skipped like
     * one that could not take the request; when every live hub declined, the last answer is returned at once.
     */
    private suspend fun <T> route(
        request: Request,
        declined: (T) -> Boolean = { false },
        call: suspend (HubConnection, Request) -> T,
    ): T {
        // How long the call waits for a hub to take it, and the latest a hop starts: the caller's timeout (timeout_ms), else
        // request-timeout, else 5 s. The same rule bounds the whole call (callBound), which the saga relay waits for.
        val wait = HubProtocol.hubWait(request.timeoutMs, settings.requestTimeout)
        if (shuttingDown.value) throw shuttingDown(request)
        val deadline = System.nanoTime() + wait.toNanos()
        val tried = HashSet<HubConnection>()
        var moves = 0
        var lastDeclined: T? = null
        while (true) {
            val hubs = live.value
            val connection = choose(request, hubs.filter { it !in tried })
            // Every live hub answered that it has no handler (see [declined]): that is the answer, not a reason to wait for a hub to appear.
            if (connection == null && lastDeclined != null) return lastDeclined
            val leftMs = (deadline - System.nanoTime()) / 1_000_000
            if (connection == null || leftMs <= 0) {
                val changed = connection == null && leftMs > 0 &&
                    withTimeoutOrNull(leftMs) { combine(live, shuttingDown) { now, stopping -> now != hubs || stopping }.first { it } } != null
                if (shuttingDown.value) throw shuttingDown(request)
                if (!changed) {
                    throw HubUnavailableException(
                        if (tried.isEmpty()) "no hub connected within ${DurationText.of(wait)}" else "no hub took the request within ${DurationText.of(wait)}",
                    )
                }
                tried.clear() // the live hubs changed: a hub that failed before may have a new stream
                continue
            }
            try {
                beforeWrite?.invoke(connection, request)
                val result = call(connection, request)
                if (!declined(result)) return result
                // This hub has no owner of the type right now (the owner is connected to another hub only, or is being rolled over onto a
                // renewed client certificate here); nothing was delivered, so another hub may still have one.
                log.debug("Hub {} has no handler for request {}; trying another hub", connection.target, request.id)
                lastDeclined = result
                tried += connection
            } catch (e: HubUnavailableException) {
                // Only the hub not taking the request: a collector's HubUnavailableException arrives wrapped in a
                // StreamCollectorException (the request was written; it is never re-sent).
                if (e.lostWhileQueued && ++moves > MAX_UNWRITTEN_MOVES) {
                    throw HubUnavailableException("'${request.type}' not written: $moves hub streams lost before it was")
                }
                log.debug("Request {} not taken by hub {}: {}; trying another hub", request.id, connection.target, e.message)
                tried += connection
            }
        }
    }

    /**
     * The longest one call of [type] sent with [timeoutMs] can take: [route] starts no new hop once [HubProtocol.hubWait] has passed
     * since the call began, and a hop it starts just before carries `timeout_ms` whole, guarded by the hub's deadline bound for it plus
     * [HubProtocol.LOCAL_GUARD_MARGIN]. So: `hubWait(timeoutMs) + hubDeadlineBound(type, timeoutMs) + 1 s` — with a chosen timeout T
     * (no per-type override below it) about `2 × T + 1 s`.
     */
    override fun callBound(type: String, timeoutMs: Int): Duration =
        HubProtocol.hubWait(timeoutMs, settings.requestTimeout).plus(hubDeadlineBound(type, timeoutMs)).plus(HubProtocol.LOCAL_GUARD_MARGIN)

    /** The deadline rules of the first live hub (the hubs of a deployment are configured alike). */
    override fun hubTimeoutFor(type: String): Duration =
        live.value.firstOrNull()?.hubTimeoutFor(type) ?: HubProtocol.DEFAULT_REQUEST_TIMEOUT

    /** The longest deadline any live hub may give a request (a request goes to one of them); see [HubConnection.hubDeadlineBound]. */
    override fun hubDeadlineBound(type: String, timeoutMs: Int): Duration =
        live.value.maxOfOrNull { it.hubDeadlineBound(type, timeoutMs) }
            ?: Duration.ofMillis(HubProtocol.hubDeadlineBoundMs(timeoutMs, type, com.damoreira.snodra.server.v1.RegisterAck.getDefaultInstance()))

    /**
     * The application began to shut down: from now on a call fails before anything is sent, as never sent, with
     * `'<type>' not sent: the app is shutting down`, and so does one still waiting for a hub. Requests already written are
     * left to finish (or to [stop]).
     */
    fun beginShutdown() {
        shuttingDown.value = true
    }

    private fun shuttingDown(request: Request) = HubUnavailableException("'${request.type}' not sent: the app is shutting down")

    /**
     * Closes every stream, stops reconnecting and resolving, and fails every request in flight. The hub notices already queued get at
     * most [NOTICE_DRAIN_TIMEOUT] to reach the listeners: when this returns, a listener call has either started or never runs.
     */
    suspend fun stop() {
        beginShutdown()
        notices.close()
        val members = synchronized(lock) {
            stopped = true
            jobs.forEach { it.cancel() }
            val all = active.values.toList() + draining
            active.clear()
            draining.clear()
            refreshLive()
            all
        }
        for (member in members) {
            member.watcher.cancel()
            member.connection.stop()
        }
        stopNotices()
    }

    private fun choose(request: Request, candidates: List<HubConnection>): HubConnection? = when {
        candidates.isEmpty() -> null
        request.routingKey.isNotEmpty() -> Rendezvous.choose(request.routingKey, candidates) { it.hubId ?: it.target }
        else -> candidates[Math.floorMod(roundRobin.getAndIncrement(), candidates.size)]
    }

    private fun add(newTargets: List<String>) {
        var revived: List<HubConnection> = emptyList()
        val added = synchronized(lock) {
            if (stopped) return
            // A target still draining is revived, never dialed again: a second stream with this instance id would make
            // the hub end the draining one, failing the requests it still serves.
            revived = newTargets.filter { it !in active && it !in parked }.mapNotNull { target ->
                draining.firstOrNull { it.connection.target == target }?.also { member ->
                    draining.remove(member)
                    active[target] = member
                }?.connection
            }
            newTargets.filter { it !in active && it !in parked }.map { target ->
                lateinit var self: HubConnection
                val connection = HubConnection(
                    channelFactory = { channelFactory.channel(target) },
                    serviceName = serviceName,
                    instanceId = instanceId,
                    settings = settings,
                    inbound = inbound,
                    scope = scope,
                    handlerDispatcher = handlerDispatcher,
                    maxConcurrentHandlers = maxConcurrentHandlers,
                    loadFactor = loadFactor,
                    tags = tags,
                    target = target,
                    gate = gate,
                    initialPermits = { HubProtocol.initialPermits(maxConcurrentHandlers, hubsFor(self)) },
                    inboundStream = inboundStream,
                    subscriptions = subscriptions,
                    inboundSubscription = inboundSubscription,
                    onCredentialsRefreshSent = { refreshesSent.incrementAndGet() },
                    onRejected = ::keepNewer,
                    clock = clock,
                    control = control,
                    onNotice = ::noticeReceived,
                )
                self = connection
                types?.let { connection.register(it.commands, it.queries, it.shared, it.subscriptions, it.contracts, it.events) }
                val watcher = scope.launch(start = CoroutineStart.LAZY) {
                    merge(connection.ack, connection.firstAttemptOver).collect { onHandshake(connection) }
                }
                active[target] = Member(connection, watcher)
                connection to watcher
            }
        }
        for (connection in revived) {
            log.info("Hub target {} is resolved again; keeping its connection", connection.target)
            val announced = synchronized(lock) { types }
            // Replaces the empty registration it announced while draining.
            connection.register(
                announced?.commands.orEmpty(), announced?.queries.orEmpty(), announced?.shared.orEmpty(), announced?.subscriptions.orEmpty(),
                announced?.contracts.orEmpty(), announced?.events.orEmpty(),
            )
            onHandshake(connection) // dedupe and the live hubs, as for a fresh handshake
        }
        // Every new target is counted before any of them opens a stream, so each gets its share of the permits.
        for ((connection, watcher) in added) {
            watcher.start()
            connection.start()
        }
    }

    /**
     * N for the permit split of a stream [connection] opens: the other kept hubs that
     * are live or still on their first connect attempt, plus [connection] itself. A hub that is down after having
     * failed is not counted, so the hubs that are up are not starved by it.
     */
    private fun hubsFor(connection: HubConnection): Int = synchronized(lock) {
        val live = live.value
        1 + active.values.count { m -> m.connection !== connection && (m.connection in live || m.connection.onFirstAttempt) }
    }

    /** A connection's handshake changed (a stream completed it, or ended): dedupe, then refresh the live hubs. */
    private fun onHandshake(connection: HubConnection) {
        var duplicateOf: HubConnection? = null
        var member: Member? = null
        var retry: List<String> = emptyList()
        synchronized(lock) {
            member = active[connection.target]?.takeIf { it.connection === connection } ?: return
            val id = connection.hubId
            if (id != null) {
                // A connection now answering another id (its target reached another hub) gives up the id it owned.
                owners.entries.removeIf { (owned, c) -> c === connection && owned != id }
                // The owner keeps the id while it is kept, even while its stream is down: that stream may just have been
                // replaced by this one's Register (one session per instance id on the hub), so taking the id over here
                // would make the owner's reconnect replace this one in turn, back and forth.
                val owner = owners[id]
                if (owner != null && owner !== connection && active[owner.target]?.connection === owner) {
                    duplicateOf = owner
                    active.remove(connection.target)
                    parked[connection.target] = id
                } else {
                    owners[id] = connection
                }
            }
            retry = refreshLive()
        }
        duplicateOf?.let { owner ->
            log.warn(
                "Hub targets {} and {} answer the same hub id {}: one hub; keeping {}, closing {}",
                owner.target, connection.target, connection.hubId, owner.target, connection.target,
            )
            val closing = member!!
            scope.launch {
                closing.connection.stop()
                closing.watcher.cancel()
            }
        }
        if (retry.isNotEmpty()) add(retry)
        reportStatus()
    }

    /**
     * Recomputes the live hubs. Returns the parked targets whose owner is gone (to connect again: a static target, or a
     * DNS target still resolved). Caller holds [lock].
     */
    private fun refreshLive(): List<String> {
        owners.values.retainAll { c -> active[c.target]?.connection === c }
        val now = active.values.map { it.connection }.filter { c -> !c.rolling && c.hubId?.let { owners[it] === c } == true }
        live.value = now
        anyLive.value = now.isNotEmpty()
        topUp(now)
        val orphaned = parked.filterValues { id -> id !in owners }.keys.toList()
        orphaned.forEach { parked.remove(it) }
        return if (stopped) emptyList() else when (targets) {
            is HubTargets.Static -> orphaned
            is HubTargets.Dns -> orphaned.filter { it in resolvedTargets }
        }
    }

    /** Tops every live hub's stream up to its current share of the permits (see the class comment). Caller holds [lock]. */
    private fun topUp(live: List<HubConnection>) {
        val n = active.values.count { m -> m.connection in live || m.connection.onFirstAttempt }
        if (n < 1) return
        val share = HubProtocol.initialPermits(maxConcurrentHandlers, n)
        for (connection in live) {
            val extra = connection.topUpPermits(share)
            if (extra > 0) log.debug("Hub {}: {} more permits (share {} of {} over {} hubs)", connection.target, extra, share, maxConcurrentHandlers, n)
        }
    }

    private fun reportStatus() {
        val hubs = live.value
        if (hubs.isEmpty()) return
        val ids = hubs.mapNotNull { it.hubId }.distinct()
        val handlers = gate.inFlightHandlers.value
        val processors = try {
            processors()
        } catch (e: Exception) {
            log.debug("Could not build the processor status: {}", e.toString())
            emptyList()
        }
        hubs.forEach { it.reportStatus(ids, handlers, processors) }
    }

    private suspend fun resolveLoop(dns: HubTargets.Dns) {
        while (true) {
            val resolved = try {
                HubTargets.pickAddresses(resolver(dns.host)).map { HubTargets.target(it, dns.port) }.distinct()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log.warn("Resolving hub address {} failed: {}", dns.host, e.toString())
                emptyList()
            }
            if (resolved.isEmpty()) {
                log.warn("Hub address {} resolved to no address; keeping the current hub connections", dns.host)
            } else {
                reconcile(resolved)
            }
            delay(dnsRefresh.toMillis())
        }
    }

    private fun reconcile(resolved: List<String>) {
        var liveChanged = false
        val gone = synchronized(lock) {
            if (stopped) return
            resolvedTargets = resolved
            // A parked duplicate is forgotten once its address is no longer resolved (refreshLive frees it when its owner goes).
            parked.keys.retainAll(resolved.toSet())
            val vanished = active.keys.filter { it !in resolved }.map { active.remove(it)!! }
            draining += vanished
            val before = live.value
            refreshLive()
            liveChanged = live.value != before
            vanished
        }
        // The remaining hubs learn the new set of live hubs now, as for any other change of it (not at the next status interval).
        if (liveChanged) reportStatus()
        for (member in gone) {
            log.info("Hub target {} is no longer resolved; closing it once idle", member.connection.target)
            scope.launch { drain(member) }
        }
        add(resolved)
    }

    /** The generation of the pair this instance already waited its random delay for (once per pair, not per hub). */
    private var delayedGeneration = -1L

    /**
     * The wait before the roll to a newly seen pair starts: uniform in [0, min([rolloverMaxDelay], 10 % of what is left of the shortest-lived
     * pair the [stale] streams present)], zero when that pair has ended (the hub closes such a session anyway).
     */
    private fun rolloverDelay(certificate: HubClientCertificate, stale: List<HubConnection>): Duration {
        val now = certificate.now()
        val left = stale.mapNotNull { it.certificatePresented?.let { presented -> Duration.between(now, presented.notAfter) } }.minOrNull()
        val bound = if (left == null) rolloverMaxDelay else minOf(rolloverMaxDelay, left.dividedBy(10))
        if (bound.isNegative || bound.isZero) return Duration.ZERO
        return Duration.ofMillis((bound.toMillis() * rolloverRandom().coerceIn(0.0, 1.0)).toLong())
    }

    /** The generation of the pair whose roll did not complete: not tried again until the files change (ERROR logged once). */
    private var abandonedGeneration = -1L

    /**
     * The check tick of a client certificate: read the files, then roll over the hubs whose stream presents an older pair, one at a
     * time in target order. A hub with no live stream is skipped (its next attempt reads the files anyway). A hub with another live hub leaves
     * routing at once; the only hub leaves it after its work in flight finished (a sender then waits for the new stream, within its deadline).
     * A roll that does not complete (the new stream does not register in time) ends the rollover for that pair with one ERROR: the other hubs
     * keep the old pair until the files change again.
     */
    private suspend fun certificateLoop(certificate: HubClientCertificate) {
        var reported: String? = null // the unexpected problem logged at ERROR and not seen to clear since
        while (true) {
            delay(certificateCheckInterval.toMillis())
            try {
                if (!checkCertificate(certificate)) return
                reported = null
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Anything unexpected (a JCA provider exception on a key it cannot parse, say) must not end the rotation for the life of the
                // process: log it once per distinct problem and check again on the next tick.
                val problem = "${e.javaClass.name}: ${e.message}"
                if (problem != reported) {
                    reported = problem
                    log.error("The client certificate check failed, rotation continues with the next check: {}", problem, e)
                }
            }
        }
    }

    /** One tick of [certificateLoop]; false when this instance was stopped meanwhile. */
    private suspend fun checkCertificate(certificate: HubClientCertificate): Boolean {
        certificate.refresh()
        if (certificate.generation == abandonedGeneration) return true
        if (certificate.generation != delayedGeneration) {
            val stale = connections().filter { it.connected.value && it.certificateGeneration < certificate.generation }
            if (stale.isNotEmpty()) {
                val wait = rolloverDelay(certificate, stale)
                if (!wait.isZero) {
                    log.info("Renewed client certificate {} seen: starting the roll of {} hub(s) in {} (spreads the replicas of this service)", certificate.current.fingerprint, stale.size, DurationText.of(wait))
                    delay(wait.toMillis())
                    // The files may have changed again meanwhile: roll to the pair that is current now, with no second wait.
                    certificate.refresh()
                    if (certificate.generation == abandonedGeneration) return true
                }
                delayedGeneration = certificate.generation
            }
        }
        for (connection in connections()) {
            if (stopped) return false
            if (!connection.connected.value || connection.certificateGeneration >= certificate.generation) continue
            if (synchronized(lock) { live.value.any { it !== connection } }) takeOutOfRouting(connection)
            val rolled = try {
                connection.rollOver(rolloverDrainTimeout, rolloverReconnectTimeout, onDrained = { takeOutOfRouting(connection) })
            } finally {
                connection.rolling = false
            }
            onHandshake(connection) // back in, if its new stream is registered
            if (!rolled && !stopped) {
                abandonedGeneration = certificate.generation
                log.error(
                    "The roll of hub {} onto the renewed client certificate {} did not complete within {}; the other hubs keep the old pair until the files change again",
                    connection.target, certificate.current.fingerprint, DurationText.of(rolloverReconnectTimeout),
                )
                break
            }
        }
        return true
    }

    /** A hub being rolled takes no new request from this instance's senders: out of the live hubs (a sender picks another hub, or waits for this one's new stream). */
    private fun takeOutOfRouting(connection: HubConnection) {
        if (connection.rolling) return
        connection.rolling = true
        onHandshake(connection)
    }

    companion object {
        /**
         * How often one request moves to another hub because the stream it was queued on broke before it was written. The
         * next such loss fails the call with [HubUnavailableException] ("'<type>' not written: 9 hub streams lost before it
         * was"). A hub that was not live when chosen, or a stream that closed before the request could be queued, is no move.
         */
        const val MAX_UNWRITTEN_MOVES = 8

        /** How long [stop] waits for the listeners of the hub notices still queued. */
        val NOTICE_DRAIN_TIMEOUT: Duration = Duration.ofSeconds(1)
    }

    private suspend fun drain(member: Member) {
        val connection = member.connection
        connection.register(emptySet(), emptySet()) // the hub stops routing to this instance
        withTimeoutOrNull(dnsRefresh.toMillis()) {
            while (!connection.idle && synchronized(lock) { member in draining }) delay(50)
        }
        // Resolved again meanwhile: add() revived it, it stays open.
        if (!synchronized(lock) { draining.remove(member) }) return
        member.watcher.cancel()
        connection.stop()
    }
}

/**
 * A hub's refusal of this instance's registration ([HubConnections.latestRejection]): the [hub] (its id when it registered this
 * instance before, else the target dialled, `host:port`: a refused `Register` carries no hub id), the gRPC status [code]'s name
 * (`PERMISSION_DENIED`), the hub's [description] (null when it gave none) and when it was refused ([at], display only).
 *
 * The client's own check of an expired client certificate (mTLS) is recorded the same way, `UNAUTHENTICATED` with the
 * certificate's fingerprint and end: the hub would refuse it, so the stream is not even opened.
 */
data class HubRejection(val hub: String, val code: String, val description: String?, val at: Instant)

/** The order refusals were recorded in, over every connection of the process: what "newer" means for [HubConnections.latestRejection]. */
internal val REJECTION_SEQ = java.util.concurrent.atomic.AtomicLong()

/** The credential a service presents to the hub: nothing, a static token, an OAuth2 access token or a client certificate. */
enum class HubAuthKind { NONE, TOKEN, JWT, CERTIFICATE }

/**
 * [HubConnections.authStatus]: [kind]; for a JWT the [tokenExpiresAt] of the current access token (null before the first fetch
 * and while a hub refused it until it is renewed), the
 * [lastTokenError] (null when the last fetch worked), [tokenFetches] by result (`ok`, `http_error`, `oauth_error`, `io_error`,
 * `bad_response`: the `result` label of `snodra_hub_client_token_fetches_total`) and [credentialsRefreshesSent]
 * (`snodra_hub_client_credentials_refreshes_sent_total`). For a client certificate: the [certificateService] it names, the [certificateFingerprint] (first 8 hex characters of
 * the leaf's SHA-256, what the hub shows too), its end ([certificateExpiresAt], `notAfter`) and the pairs adopted since start
 * ([certificateRotations], `snodra_hub_client_certificate_rotations_total`). Holds no token and no key.
 */
data class HubAuthStatus(
    val kind: HubAuthKind,
    val tokenExpiresAt: java.time.Instant?,
    val lastTokenError: String?,
    val tokenFetches: Map<String, Long>,
    val credentialsRefreshesSent: Long,
    val certificateService: String? = null,
    val certificateFingerprint: String? = null,
    val certificateExpiresAt: java.time.Instant? = null,
    val certificateRotations: Long = 0,
)
