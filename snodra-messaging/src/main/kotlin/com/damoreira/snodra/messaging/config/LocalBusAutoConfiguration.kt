package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.CommandBus
import com.damoreira.snodra.messaging.QueryBus
import com.damoreira.snodra.messaging.codec.JsonCodec
import com.damoreira.snodra.messaging.codec.MessageTypeResolver
import com.damoreira.snodra.messaging.handler.HandlerInvoker
import com.damoreira.snodra.messaging.hub.LocalBus
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.autoconfigure.AutoConfiguration
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean

/**
 * The [CommandBus] and [QueryBus] of a service without a hub (`snodra.messaging.hub.enabled=false`): [LocalBus], which answers every
 * command and point query of a type this service handles itself in-process (a shared query type too) and any other type with
 * `NoHandlerException`; a scatter-gather, a streaming query and a subscription query fail with `HubUnavailableException`, permanently.
 * As with the hub, each facade backs off when the application defines its own bean of that type.
 */
@AutoConfiguration(after = [SnodraMessagingAutoConfiguration::class])
@ConditionalOnProperty(prefix = "snodra.messaging.hub", name = ["enabled"], havingValue = "false")
class LocalBusAutoConfiguration {

    @Bean(defaultCandidate = false)
    @ConditionalOnMissingBean
    fun localBus(invoker: HandlerInvoker, codec: JsonCodec, typeResolver: MessageTypeResolver, properties: SnodraMessagingProperties) =
        LocalBus(invoker, codec, typeResolver, properties.security.forwardJwt)

    // Facades, as for the hub bus: an object implementing both interfaces would be a by-type match for each of them.
    @Bean
    @ConditionalOnMissingBean(CommandBus::class)
    fun commandBus(@Qualifier("localBus") localBus: LocalBus): CommandBus = object : CommandBus by localBus {}

    @Bean
    @ConditionalOnMissingBean(QueryBus::class)
    fun queryBus(@Qualifier("localBus") localBus: LocalBus): QueryBus = object : QueryBus by localBus {}
}
