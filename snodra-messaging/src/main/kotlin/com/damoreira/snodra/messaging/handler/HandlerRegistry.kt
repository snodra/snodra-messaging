package com.damoreira.snodra.messaging.handler

import com.damoreira.snodra.messaging.DuplicateHandlerException
import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.api.StreamingQuery
import com.damoreira.snodra.messaging.api.SubscriptionQuery
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.control.ResetContext
import com.damoreira.snodra.messaging.external.IdempotentHandler
import com.damoreira.snodra.messaging.external.IdempotentHandlers
import kotlinx.coroutines.flow.Flow
import org.slf4j.LoggerFactory
import org.springframework.aop.support.AopUtils
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.reflect.KClass
import kotlin.reflect.KFunction
import kotlin.reflect.full.findAnnotation
import kotlin.reflect.full.isSubclassOf
import kotlin.reflect.full.memberFunctions

/** Collects `@EventHandler`, `@CommandHandler` and `@QueryHandler` methods from beans. */
class HandlerRegistry(private val typeResolver: MessageTypeResolver) {
    private val log = LoggerFactory.getLogger(HandlerRegistry::class.java)
    private val events = ConcurrentHashMap<String, CopyOnWriteArrayList<HandlerMethod>>()
    private val commands = ConcurrentHashMap<String, HandlerMethod>()
    private val queries = ConcurrentHashMap<String, HandlerMethod>()
    private val resets = CopyOnWriteArrayList<ResetHandlerMethod>()
    private val registered: MutableSet<Any> = Collections.newSetFromMap(IdentityHashMap())
    private val listeners = CopyOnWriteArrayList<() -> Unit>()
    private val validators = CopyOnWriteArrayList<(List<HandlerMethod>) -> Unit>()

    /** Registers the handlers of [bean] (scanned via its target class); returns those added. Idempotent per instance. */
    fun register(bean: Any): List<HandlerMethod> {
        val added = synchronized(this) {
            if (!registered.add(bean)) return emptyList()
            val found = scan(bean)
            val foundResets = scanResets(bean) // after scan: an invalid @ProcessingGroup fails there first, naming an event handler
            // A validator that refuses the bean's handlers leaves nothing of the bean registered.
            try {
                checkEventVersions(found)
                validators.forEach { it(found) }
            } catch (e: Exception) {
                registered.remove(bean)
                throw e
            }
            resets += foundResets
            found.also { it.forEach(::add) }
        }
        if (added.isNotEmpty()) listeners.forEach { it() }
        return added
    }

    /**
     * The handlers of one event type in one processor consume one version of it: a record names one version, and the processor
     * skips the others. Two handler classes of the type with different versions fail the registration, hub or not.
     */
    private fun checkEventVersions(found: List<HandlerMethod>) {
        val byKey = LinkedHashMap<Pair<String, String>, MutableList<HandlerMethod>>()
        for (handler in events.values.flatten() + found) {
            if (handler.kind == HandlerKind.EVENT) byKey.getOrPut(handler.typeName to handler.processor) { mutableListOf() } += handler
        }
        for ((key, handlers) in byKey) {
            if (handlers.none { it in found }) continue
            val versions = handlers.map { it to eventVersionOf(it) }
            val (first, firstVersion) = versions.first()
            val (other, otherVersion) = versions.firstOrNull { it.second != firstVersion } ?: continue
            throw InvalidContractException(
                "The event type '${key.first}' is handled in processor '${key.second}' by ${first.label} (version $firstVersion) and ${other.label} " +
                    "(version $otherVersion): a processor consumes one version of an event type, so its handlers must declare the same version",
            )
        }
    }

    private fun eventVersionOf(handler: HandlerMethod): Int = try {
        typeResolver.versionOf(handler.messageClass)
    } catch (_: InvalidContractException) {
        1
    }

    /** Every registered handler marked `@IdempotentHandler`: what [HandlerInvoker.verifyIdempotency] checks at startup. */
    fun idempotentHandlers(): List<HandlerMethod> =
        (events.values.flatten() + commands.values + queries.values).filter { it.idempotency != null }

    /** Every registered handler, events first, then commands and queries. */
    fun handlers(): List<HandlerMethod> = events.values.flatten() + commands.values + queries.values

    /** The event handlers of [type] in every processor. */
    fun eventHandlers(type: String): List<HandlerMethod> = events[type]?.toList().orEmpty()

    /** The event handlers of [type] in [processor]. */
    fun eventHandlers(type: String, processor: String): List<HandlerMethod> = eventHandlers(type).filter { it.processor == processor }

    /**
     * The version of the event type [type] as [processor]'s handlers consume it: the version of the class of its first handler of
     * the type (they all share one, which the hub catalogue enforces across processors and sagas), null without a handler. A
     * version below 1 reads as 1 here: it is refused where the contracts are declared, not on every record.
     */
    fun eventVersion(type: String, processor: String): Int? =
        eventHandlers(type, processor).firstOrNull()?.let { handler ->
            try {
                typeResolver.versionOf(handler.messageClass)
            } catch (_: InvalidContractException) {
                1
            }
        }

    /** The `@ResetHandler`s of [processor], in registration order (beans as registered, then by method name). */
    fun resetHandlers(processor: String): List<ResetHandlerMethod> = resets.filter { it.processor == processor }

    /** Every `@ResetHandler`, in registration order. */
    fun resetHandlers(): List<ResetHandlerMethod> = resets.toList()

    /** The processors that have at least one event handler, `default` included when it has one. */
    fun processors(): Set<String> = events.values.flatten().mapTo(sortedSetOf()) { it.processor }

    /** The event types [processor] has handlers for. */
    fun eventTypes(processor: String): Set<String> =
        events.filterValues { handlers -> handlers.any { it.processor == processor } }.keys.toSet()
    fun commandHandler(type: String): HandlerMethod? = commands[type]
    fun queryHandler(type: String): HandlerMethod? = queries[type]
    fun commandTypes(): Set<String> = commands.keys.toSet()
    fun queryTypes(): Set<String> = queries.keys.toSet()

    /** Query types of `@QueryHandler(shared = true)` handlers (announced as `shared_query_types`). */
    fun sharedQueryTypes(): Set<String> = queries.filterValues { it.shared }.keys.toSet()

    /** Query types of exclusive `@QueryHandler`s (announced as `query_types`). */
    fun exclusiveQueryTypes(): Set<String> = queries.filterValues { !it.shared }.keys.toSet()

    /** Query types served by a subscription query handler (`SubscriptionQuery<I, U>`), shared or exclusive. */
    fun subscriptionQueryTypes(): Set<String> = queries.filterValues { it.subscription }.keys.toSet()
    fun eventTypes(): Set<String> = events.keys.toSet()

    /**
     * Registers a check run by every later [register] on the handlers it found, before any is added: when it throws, nothing of
     * the bean is registered and the exception propagates (a startup error for the bean being created).
     */
    fun beforeAdd(validator: (List<HandlerMethod>) -> Unit) {
        validators.add(validator)
    }

    /** Registers a listener called after each [register] that added handlers. */
    fun onChange(listener: () -> Unit) {
        listeners.add(listener)
    }

    private fun scan(bean: Any): List<HandlerMethod> {
        val klass = AopUtils.getTargetClass(bean).kotlin
        val processor = processorOf(klass)
        val found = mutableListOf<HandlerMethod>()
        val pending = mutableMapOf<String, HandlerMethod>() // "KIND:type" -> handler, for duplicates within this bean
        for (fn in klass.memberFunctions.sortedBy { it.name }) {
            val kind = kindOf(fn) ?: continue
            if (kind == HandlerKind.EVENT && processor == null) {
                val group = klass.findAnnotation<ProcessingGroup>()!!.value
                throw IllegalStateException(
                    "Handler ${labelOf(klass, fn)}: @ProcessingGroup(\"$group\") is not a valid processor name: it must match " +
                        "^[a-z0-9][a-z0-9-]{0,47}$ and must not be '${Processors.DEFAULT}' (leave the annotation out for the default processor)",
                )
            }
            val handler = toHandler(bean, klass, fn, kind, processor.takeIf { kind == HandlerKind.EVENT } ?: Processors.DEFAULT)
            val key = "$kind:${handler.typeName}"
            if (kind != HandlerKind.EVENT) {
                val existing = pending[key] ?: existingHandler(kind, handler.typeName)
                if (existing != null) {
                    if (existing.shared != handler.shared) {
                        val (exclusive, shared) = if (existing.shared) handler to existing else existing to handler
                        throw IllegalStateException(
                            "Query type '${handler.typeName}' is registered both exclusive and shared in one service " +
                                "(exclusive: ${labelOf(exclusive)}, shared: ${labelOf(shared)}); declare it one way",
                        )
                    }
                    throw DuplicateHandlerException(handler.typeName, labelOf(existing), labelOf(klass, fn))
                }
                pending[key] = handler
            }
            found += handler
        }
        return found
    }

    private fun scanResets(bean: Any): List<ResetHandlerMethod> {
        val klass = AopUtils.getTargetClass(bean).kotlin
        return klass.memberFunctions.sortedBy { it.name }.filter { it.findAnnotation<ResetHandler>() != null }.map { fn ->
            val processor = processorOf(klass) ?: throw IllegalStateException(
                "Reset handler ${labelOf(klass, fn)}: @ProcessingGroup(\"${klass.findAnnotation<ProcessingGroup>()!!.value}\") is not a valid processor name",
            )
            val params = fn.parameters.drop(1)
            val wantsContext = params.size == 1 && params[0].type.classifier == ResetContext::class
            if (!(params.isEmpty() || wantsContext)) {
                throw IllegalStateException("Reset handler ${labelOf(klass, fn)} must take no parameter or a ResetContext")
            }
            ResetHandlerMethod(bean, fn, processor, wantsContext)
        }
    }

    /** The class's processor: its `@ProcessingGroup` name, `default` without one, null when the name is invalid. */
    private fun processorOf(klass: KClass<*>): String? {
        val group = klass.findAnnotation<ProcessingGroup>() ?: return Processors.DEFAULT
        return group.value.takeIf { Processors.isValidName(it) }
    }

    private fun labelOf(handler: HandlerMethod) =
        "${AopUtils.getTargetClass(handler.bean).kotlin.simpleName}.${handler.function.name}"

    private fun labelOf(klass: KClass<*>, fn: KFunction<*>) = "${klass.simpleName}.${fn.name}"

    private fun existingHandler(kind: HandlerKind, type: String): HandlerMethod? =
        if (kind == HandlerKind.COMMAND) commands[type] else queries[type]

    private fun kindOf(fn: KFunction<*>): HandlerKind? = when {
        fn.findAnnotation<EventHandler>() != null -> HandlerKind.EVENT
        fn.findAnnotation<CommandHandler>() != null -> HandlerKind.COMMAND
        fn.findAnnotation<QueryHandler>() != null -> HandlerKind.QUERY
        else -> null
    }

    private fun toHandler(bean: Any, klass: KClass<*>, fn: KFunction<*>, kind: HandlerKind, processor: String): HandlerMethod {
        val params = fn.parameters.drop(1) // drop the receiver
        val wantsContext = params.size == 2 && params[1].type.classifier == MessageContext::class
        val messageClass = params.firstOrNull()?.type?.classifier as? KClass<*>
        if (messageClass == null || !(params.size == 1 || wantsContext)) {
            throw IllegalStateException("Handler ${klass.simpleName}.${fn.name} must take (message) or (message, MessageContext)")
        }
        val requires = fn.findAnnotation<RequiresAuthentication>()
        if (requires != null && kind == HandlerKind.EVENT) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)}: @RequiresAuthentication is not supported on @EventHandler")
        }
        val authorization = requires?.let { HandlerAuthorizations.compile(it.expression, labelOf(klass, fn)) }
        val shared = kind == HandlerKind.QUERY && fn.findAnnotation<QueryHandler>()!!.shared
        // A StreamingQuery<R> is served by a @QueryHandler returning Flow<R>; the hub routes it with mode STREAMING.
        val streaming = messageClass.isSubclassOf(StreamingQuery::class)
        if (streaming && kind != HandlerKind.QUERY) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)} takes a StreamingQuery: use @QueryHandler")
        }
        if (streaming && fn.returnType.classifier != Flow::class) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)} takes a StreamingQuery and must return kotlinx.coroutines.flow.Flow<R>")
        }
        // A SubscriptionQuery<I, U> is served by a @QueryHandler returning I (the initial result); the updates go
        // through the QueryUpdateEmitter, so a Flow would be a streaming handler's shape, never a subscription's.
        val subscription = messageClass.isSubclassOf(SubscriptionQuery::class)
        if (subscription && streaming) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)} takes a message that is both a StreamingQuery and a SubscriptionQuery: implement one of them")
        }
        if (subscription && kind != HandlerKind.QUERY) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)} takes a SubscriptionQuery: use @QueryHandler")
        }
        if (subscription && fn.returnType.classifier == Flow::class) {
            throw IllegalStateException("Handler ${labelOf(klass, fn)} takes a SubscriptionQuery and must return its initial result I, not a Flow (updates go through QueryUpdateEmitter)")
        }
        if (!streaming && kind == HandlerKind.QUERY && fn.returnType.classifier == Flow::class) {
            // A Flow is no reply: it would be JSON-encoded as an empty object. Only a streaming query is served part by part.
            throw IllegalStateException("Handler ${labelOf(klass, fn)} returns a Flow: its query must implement StreamingQuery<R>")
        }
        val idempotency = fn.findAnnotation<IdempotentHandler>()?.let {
            if (kind == HandlerKind.QUERY) {
                throw IllegalStateException("Handler ${labelOf(klass, fn)}: @IdempotentHandler is for command and event handlers, not queries")
            }
            if (fn.isSuspend) {
                throw IllegalStateException("Handler ${labelOf(klass, fn)}: an @IdempotentHandler must not be suspend (its bookkeeping runs in transactions that are bound to the thread)")
            }
            IdempotentHandlers.compile(it, labelOf(klass, fn))
        }
        val disallowReplay = fn.findAnnotation<DisallowReplay>() != null || klass.findAnnotation<DisallowReplay>() != null
        return HandlerMethod(
            bean, fn, kind, messageClass, typeResolver.typeNameOf(messageClass), wantsContext, authorization, shared, streaming, subscription,
            idempotency, processor, disallowReplay && kind == HandlerKind.EVENT,
        )
    }

    private fun add(handler: HandlerMethod) {
        handler.authorization?.let { log.info("handler {} requires authentication: {}", handler.label, it.source) }
        when (handler.kind) {
            HandlerKind.EVENT -> events.computeIfAbsent(handler.typeName) { CopyOnWriteArrayList() }.add(handler)
            HandlerKind.COMMAND -> commands[handler.typeName] = handler
            HandlerKind.QUERY -> queries[handler.typeName] = handler
        }
    }
}
