package com.damoreira.snodra.messaging.e2e

import com.damoreira.snodra.messaging.hub.HubConnection
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.server.v1.ContractKind
import com.damoreira.snodra.server.v1.MessageContract
import com.google.protobuf.ByteString

/**
 * One minimal contract (version 1 of payload and response, an empty object schema) for each type a test announces by name: what a hub
 * with its catalogue on requires of a `Register`. A test that announces raw type names declares them with [registerTypes] instead of
 * turning the catalogue off; a test that serves real handlers declares the contracts the library generates (`contractsOf`).
 */
internal fun contractsForTypes(
    commandTypes: Set<String>,
    queryTypes: Set<String>,
    sharedQueryTypes: Set<String> = emptySet(),
    subscriptionQueryTypes: Set<String> = emptySet(),
): List<MessageContract> {
    val schema = ByteString.copyFromUtf8("""{"type":"object"}""")
    return (commandTypes + queryTypes + sharedQueryTypes).sorted().map { type ->
        MessageContract.newBuilder().setType(type)
            .setKind(if (type in commandTypes) ContractKind.CONTRACT_KIND_COMMAND else ContractKind.CONTRACT_KIND_QUERY)
            .setShared(type in sharedQueryTypes).setSubscription(type in subscriptionQueryTypes)
            .setPayloadVersion(1).setResponseVersion(1).setPayloadSchema(schema).setResponseSchema(schema).build()
    }
}

/** `register` for type names a test makes up: with the minimal contract of each, as a catalogue-on hub requires. */
internal fun HubConnection.registerTypes(
    commandTypes: Set<String>,
    queryTypes: Set<String>,
    sharedQueryTypes: Set<String> = emptySet(),
    subscriptionQueryTypes: Set<String> = emptySet(),
) = register(
    commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes,
    contractsForTypes(commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes),
)

/** [registerTypes] for the connections to several hubs. */
internal fun HubConnections.registerTypes(
    commandTypes: Set<String>,
    queryTypes: Set<String>,
    sharedQueryTypes: Set<String> = emptySet(),
    subscriptionQueryTypes: Set<String> = emptySet(),
) = register(
    commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes,
    contractsForTypes(commandTypes, queryTypes, sharedQueryTypes, subscriptionQueryTypes),
)
