package com.damoreira.snodra.messaging.hub

import com.damoreira.snodra.messaging.InvalidContractException
import com.damoreira.snodra.messaging.codec.MessageContracts
import com.damoreira.snodra.messaging.handler.HandlerKind
import com.damoreira.snodra.messaging.handler.HandlerMethod
import com.damoreira.snodra.messaging.handler.HandlerRegistry
import com.damoreira.snodra.messaging.saga.SagaCommandFailed
import com.damoreira.snodra.messaging.saga.SagaStage
import com.damoreira.snodra.server.v1.ContractKind
import com.damoreira.snodra.server.v1.EventContract
import com.damoreira.snodra.server.v1.MessageContract
import com.google.protobuf.ByteString
import kotlin.reflect.KClass

/**
 * What a `Register` declares, taken from one snapshot of the handlers: the type lists and the contracts of exactly those types.
 * Built by [declaredBy].
 */
class Declared(
    val commandTypes: Set<String>,
    val exclusiveQueryTypes: Set<String>,
    val sharedQueryTypes: Set<String>,
    val subscriptionQueryTypes: Set<String>,
    val contracts: List<MessageContract>,
    val eventContracts: List<EventContract>,
) {
    companion object {
        /** The type lists of [handlers] with no contracts (a hub whose catalogue is off asks for none). */
        fun listsOf(handlers: List<HandlerMethod>): Declared {
            val queries = handlers.filter { it.kind == HandlerKind.QUERY }
            return Declared(
                commandTypes = handlers.filter { it.kind == HandlerKind.COMMAND }.mapTo(sortedSetOf()) { it.typeName },
                exclusiveQueryTypes = queries.filter { !it.shared }.mapTo(sortedSetOf()) { it.typeName },
                sharedQueryTypes = queries.filter { it.shared }.mapTo(sortedSetOf()) { it.typeName },
                subscriptionQueryTypes = queries.filter { it.subscription }.mapTo(sortedSetOf()) { it.typeName },
                contracts = emptyList(),
                eventContracts = emptyList(),
            )
        }
    }
}

/**
 * [Declared] for one snapshot of [handlers]: the lists and the contracts of the same handlers, so a handler added meanwhile can
 * never be in one and not in the other.
 *
 * @throws InvalidContractException as [contractsOf]
 */
fun declaredBy(handlers: List<HandlerMethod>, sagas: List<SagaStage>, contracts: MessageContracts): Declared {
    val lists = Declared.listsOf(handlers)
    val (messages, events) = contractsOf(handlers, sagas, contracts)
    return Declared(lists.commandTypes, lists.exclusiveQueryTypes, lists.sharedQueryTypes, lists.subscriptionQueryTypes, messages, events)
}

/**
 * The contracts a `Register` declares: one [MessageContract] per command or query type the [registry] handles (sorted by type
 * name) and one [EventContract] per event type consumed by an event handler or a saga of [sagas] (sorted by type name).
 *
 * A message contract carries the kind and the shared and subscription flags of the list its type is announced in, the versions and
 * schemas of [MessageContracts.payload] and [MessageContracts.response], and `schema_override` when either schema is a checked-in
 * one. The saga failure notice [SagaCommandFailed] is local to the instance (dispatched, never published): it has no event contract.
 * An event contract takes its version and schema from the event class of the handler; two handlers of one event type that
 * disagree on either fail with an [InvalidContractException] naming the type and both handlers.
 *
 * @throws InvalidContractException when a schema cannot be generated or breaks the hub's limits, a version is below 1, a handler
 *   takes a message that is no command or query, two handlers of one event type disagree, or a saga stage names an event type
 *   without saying which class it decodes
 */
fun contractsOf(
    registry: HandlerRegistry,
    sagas: List<SagaStage>,
    contracts: MessageContracts,
): Pair<List<MessageContract>, List<EventContract>> = contractsOf(registry.handlers(), sagas, contracts)

/** [contractsOf] for the snapshot [handlers] (what [HandlerRegistry.handlers] returned), so a caller can build the type lists from the same one. */
fun contractsOf(
    handlers: List<HandlerMethod>,
    sagas: List<SagaStage>,
    contracts: MessageContracts,
): Pair<List<MessageContract>, List<EventContract>> {
    val messages = handlers.filter { it.kind != HandlerKind.EVENT }.sortedBy { it.typeName }.map { messageContract(it, contracts) }
    return messages to eventContracts(handlers, sagas, contracts)
}

private fun messageContract(handler: HandlerMethod, contracts: MessageContracts): MessageContract {
    val kind = if (handler.kind == HandlerKind.COMMAND) ContractKind.CONTRACT_KIND_COMMAND else ContractKind.CONTRACT_KIND_QUERY
    val (payload, response) = try {
        contracts.payload(handler.messageClass) to contracts.response(handler.messageClass)
    } catch (e: IllegalArgumentException) {
        throw InvalidContractException("Handler ${handler.label} takes ${handler.messageClass.qualifiedName} for '${handler.typeName}': ${e.message}")
    }
    return MessageContract.newBuilder()
        .setType(handler.typeName)
        .setKind(kind)
        .setShared(handler.kind == HandlerKind.QUERY && handler.shared)
        .setSubscription(handler.kind == HandlerKind.QUERY && handler.subscription)
        .setPayloadVersion(payload.version)
        .setResponseVersion(response.version)
        .setPayloadSchema(ByteString.copyFromUtf8(payload.schema))
        .setResponseSchema(ByteString.copyFromUtf8(response.schema))
        .setSchemaOverride(payload.override || response.override)
        .build()
}

private class Consumer(val label: String, val klass: KClass<*>)

private fun eventContracts(handlers: List<HandlerMethod>, sagas: List<SagaStage>, contracts: MessageContracts): List<EventContract> {
    val consumers = sortedMapOf<String, MutableList<Consumer>>()
    // The saga failure notice is dispatched inside the instance and never published: the hub has nothing to catalogue for it.
    for (handler in handlers.filter { it.kind == HandlerKind.EVENT && it.messageClass != SagaCommandFailed::class }) {
        consumers.getOrPut(handler.typeName) { mutableListOf() } += Consumer(handler.label, handler.messageClass)
    }
    for (stage in sagas) {
        val classes = stage.eventClasses()
        stage.eventTypes().firstOrNull { it !in classes }?.let { type ->
            throw InvalidContractException(
                "The saga stage ${stage::class.qualifiedName} consumes the event type '$type' but does not say which class it decodes it to, " +
                    "so no contract can be declared for it",
            )
        }
        for ((type, list) in classes) {
            list.filter { it.klass != SagaCommandFailed::class }.forEach { consumers.getOrPut(type) { mutableListOf() } += Consumer("saga ${it.saga}.${it.handler}", it.klass) }
        }
    }
    return consumers.map { (type, list) ->
        val documents = list.map { consumer ->
            val document = try {
                contracts.payload(consumer.klass)
            } catch (e: IllegalArgumentException) {
                throw InvalidContractException("${consumer.label} consumes ${consumer.klass.qualifiedName} for the event type '$type': ${e.message}")
            }
            consumer to document
        }
        val (first, document) = documents.first()
        for ((other, otherDocument) in documents.drop(1)) {
            val sameVersion = otherDocument.version == document.version
            if (!sameVersion || MessageContracts.canonical(otherDocument.schema) != MessageContracts.canonical(document.schema)) {
                throw InvalidContractException(
                    "The event type '$type' is consumed by ${first.label} (version ${document.version}) and ${other.label} " +
                        "(version ${otherDocument.version}) with ${if (sameVersion) "different schemas" else "different versions"}: " +
                        "every handler of one event type must declare the same version and schema",
                )
            }
        }
        EventContract.newBuilder()
            .setType(type)
            .setPayloadVersion(document.version)
            .setPayloadSchema(ByteString.copyFromUtf8(document.schema))
            .setSchemaOverride(documents.any { it.second.override })
            .build()
    }
}
