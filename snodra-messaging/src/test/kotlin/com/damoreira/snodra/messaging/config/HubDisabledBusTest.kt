package com.damoreira.snodra.messaging.config

import com.damoreira.snodra.messaging.CommandBus
import com.damoreira.snodra.messaging.HubUnavailableException
import com.damoreira.snodra.messaging.InvalidMessageException
import com.damoreira.snodra.messaging.MessageContext
import com.damoreira.snodra.messaging.NoHandlerException
import com.damoreira.snodra.messaging.QueryBus
import com.damoreira.snodra.messaging.SendOptions
import com.damoreira.snodra.messaging.UnauthenticatedException
import com.damoreira.snodra.messaging.api.Command
import com.damoreira.snodra.messaging.api.MessageType
import com.damoreira.snodra.messaging.api.Query
import com.damoreira.snodra.messaging.config.e2escan.E2eCounter
import com.damoreira.snodra.messaging.config.e2escan.E2ePrintAdapter
import com.damoreira.snodra.messaging.config.e2escan.E2eScanConfig
import com.damoreira.snodra.messaging.events.LocalEventDispatcher
import com.damoreira.snodra.messaging.fixtures.Count
import com.damoreira.snodra.messaging.fixtures.ExportRows
import com.damoreira.snodra.messaging.fixtures.GetCount
import com.damoreira.snodra.messaging.fixtures.Ping
import com.damoreira.snodra.messaging.fixtures.Pong
import com.damoreira.snodra.messaging.fixtures.TestJwt
import com.damoreira.snodra.messaging.fixtures.WatchAccount
import com.damoreira.snodra.messaging.handler.CommandHandler
import com.damoreira.snodra.messaging.handler.QueryHandler
import com.damoreira.snodra.messaging.handler.RequiresAuthentication
import com.damoreira.snodra.messaging.hub.HubConnections
import com.damoreira.snodra.messaging.tracing.CorrelationContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.security.core.authority.SimpleGrantedAuthority
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@MessageType("test.CountEverywhere")
data class CountEverywhere(val key: String) : Query<Count>

@MessageType("test.NobodyHandles")
data class NobodyHandles(val x: Int) : Command<Unit>

@MessageType("test.AdminPing")
data class AdminPing(val text: String) : Command<Pong>

/** This service's own handlers: a command that records its caller, an exclusive and a shared query, a guarded command, a stream. */
class OwnHandlers {
    val seen = CopyOnWriteArrayList<MessageContext>()

    @CommandHandler fun handle(command: Ping, ctx: MessageContext): Pong {
        seen += ctx
        return Pong("own:${command.text}", Instant.EPOCH)
    }

    @QueryHandler fun handle(query: GetCount): Count = Count(query.key.length)

    @QueryHandler(shared = true) fun handle(query: CountEverywhere): Count = Count(100 + query.key.length)

    @CommandHandler @RequiresAuthentication("hasRole('snodra-admin')")
    fun handle(command: AdminPing): Pong = Pong("admin:${command.text}", Instant.EPOCH)

    @QueryHandler fun handle(query: ExportRows): Flow<com.damoreira.snodra.messaging.fixtures.Row> = flow { }

    @QueryHandler fun handle(query: OwnStream): Flow<Count> = flow { }
}

@Configuration(proxyBeanMethods = false)
class OwnHandlersConfig {
    @Bean fun ownHandlers() = OwnHandlers()
}

/**
 * A service with `snodra.messaging.hub.enabled=false`: its `CommandBus` and `QueryBus` answer every command and point query of a type it
 * handles itself in-process (a shared query type too), with the semantics of the in-process path through the hub; any other type is
 * `NoHandlerException`, and a scatter-gather, stream or subscription, which need a hub, fail with `HubUnavailableException`.
 */
class HubDisabledBusTest {
    private val runner = ApplicationContextRunner()
        .withConfiguration(
            AutoConfigurations.of(
                SnodraMessagingAutoConfiguration::class.java,
                HubAutoConfiguration::class.java,
                LocalBusAutoConfiguration::class.java,
                EventsAutoConfiguration::class.java,
            ),
        )
        .withPropertyValues(
            "snodra.messaging.service-name=orders",
            "snodra.messaging.type-prefix=test",
            "snodra.messaging.hub.enabled=false",
            "snodra.messaging.events.consumer.enabled=false",
            "snodra.messaging.outbox.enabled=false",
        )
        .withUserConfiguration(OwnHandlersConfig::class.java, JwtDecoderConfig::class.java)

    @AfterEach fun clear() = SecurityContextHolder.clearContext()

    private fun signIn(token: String) {
        val jwt = TestJwt.decoder().decode(token)
        SecurityContextHolder.getContext().authentication =
            JwtAuthenticationToken(jwt, (jwt.claims["roles"] as List<*>).map { SimpleGrantedAuthority("ROLE_$it") })
    }

    @Test fun `the buses exist without a hub, and no hub connection does`() {
        runner.run { context ->
            assertNull(context.startupFailure)
            assertTrue(context.getBeansOfType(HubConnections::class.java).isEmpty())
            assertEquals(setOf("commandBus"), context.getBeansOfType(CommandBus::class.java).keys - "localBus")
            assertEquals(setOf("queryBus"), context.getBeansOfType(QueryBus::class.java).keys - "localBus")
            assertTrue(context.getBean(QueryBus::class.java) !is CommandBus)
        }
    }

    @Test fun `an own command is answered in-process with the caller and the correlation id`() {
        runner.run { context ->
            val commands = context.getBean(CommandBus::class.java)
            val handlers = context.getBean(OwnHandlers::class.java)
            val token = TestJwt.token("u-1", listOf("snodra-user"))
            signIn(token)

            val pong = runBlocking {
                withContext(CorrelationContext("corr-1", null)) { commands.send(Ping("x"), SendOptions(routingKey = "k-1", headers = mapOf("tenant" to "t-1"))) }
            }

            assertEquals(Pong("own:x", Instant.EPOCH), pong)
            val ctx = handlers.seen.single()
            assertEquals("corr-1", ctx.correlationId)
            assertEquals("u-1", ctx.userId)
            assertEquals("Bearer $token", ctx.authorization)
            assertEquals("t-1", ctx.headers["tenant"])
            assertEquals("corr-1", ctx.headers["correlationId"])
        }
    }

    @Test fun `with forward-jwt off the own handler sees an anonymous caller, as through the hub`() {
        runner.withPropertyValues("snodra.messaging.security.forward-jwt=false").run { context ->
            val token = TestJwt.token("u-1", listOf("snodra-user"))
            signIn(token)
            runBlocking { context.getBean(CommandBus::class.java).send(Ping("x")) }
            val ctx = context.getBean(OwnHandlers::class.java).seen.single()
            assertNull(ctx.userId)
            assertNull(ctx.authorization)
        }
    }

    @Test fun `an own query and an own shared query are answered in-process`() {
        runner.run { context ->
            val queries = context.getBean(QueryBus::class.java)
            assertEquals(Count(3), runBlocking { queries.send(GetCount("abc")) })
            assertEquals(Count(102), runBlocking { queries.send(CountEverywhere("ab")) })
        }
    }

    @Test fun `a type without a local handler fails as no handler`() {
        runner.run { context ->
            val failure = assertFailsWith<NoHandlerException> { runBlocking { context.getBean(CommandBus::class.java).send(NobodyHandles(1)) } }
            assertEquals("test.NobodyHandles", failure.type)
            // A query type nobody here handles, too.
            assertFailsWith<NoHandlerException> { runBlocking { context.getBean(QueryBus::class.java).send(UnknownCount("x")) } }
        }
    }

    @Test fun `the guards and the mode answers apply as through the hub`() {
        runner.run { context ->
            assertFailsWith<UnauthenticatedException> { runBlocking { context.getBean(CommandBus::class.java).send(AdminPing("x")) } }
            signIn(TestJwt.token("u-2", listOf("snodra-admin")))
            assertEquals(Pong("admin:y", Instant.EPOCH), runBlocking { context.getBean(CommandBus::class.java).send(AdminPing("y")) })
            // A point query of an own streaming type gets the mode answer, as through the hub.
            val unary = assertFailsWith<InvalidMessageException> { runBlocking { context.getBean(QueryBus::class.java).send(OwnStreamAsPoint(1)) } }
            assertTrue("streaming query" in unary.message.orEmpty(), unary.message)
        }
    }

    @Test fun `a scatter-gather, a stream and a subscription need a hub`() {
        runner.run { context ->
            val queries = context.getBean(QueryBus::class.java)
            val gather = assertFailsWith<HubUnavailableException> { runBlocking { queries.scatterGather(GetCount("a")) } }
            // Permanent: a service without a hub never reaches one, so the retry rules never retry it.
            assertTrue(gather.withoutHub)
            assertFalse(com.damoreira.snodra.messaging.RetryClassification.isRetryable(com.damoreira.snodra.messaging.MessageKind.QUERY, gather))
            assertFailsWith<HubUnavailableException> { runBlocking { queries.scatterGatherFlow(GetCount("a")).toList() } }
            assertFailsWith<HubUnavailableException> { runBlocking { queries.stream(ExportRows(1)).toList() } }
            assertFailsWith<HubUnavailableException> { runBlocking { queries.subscribe(WatchAccount(1)) } }
        }
    }

    @Test fun `a user CommandBus bean replaces the local one`() {
        runner.withUserConfiguration(UserCommandBusConfig::class.java).run { context ->
            assertNull(context.startupFailure)
            assertTrue(context.getBean(CommandBus::class.java) is UserCommandBus)
            assertEquals(setOf("queryBus"), context.getBeansOfType(QueryBus::class.java).keys - "localBus")
        }
    }

    @Test fun `a saga's command to an own type is answered in-process`() {
        val counter = E2eCounter()
        ApplicationContextRunner()
            .withConfiguration(
                AutoConfigurations.of(
                    SnodraMessagingAutoConfiguration::class.java, MemoryStoresAutoConfiguration::class.java, HubAutoConfiguration::class.java,
                    LocalBusAutoConfiguration::class.java, EventsAutoConfiguration::class.java, SagaAutoConfiguration::class.java,
                    ExternalAutoConfiguration::class.java, TransactionAutoConfiguration::class.java,
                ),
            )
            .withUserConfiguration(E2eScanConfig::class.java)
            .withBean(E2eCounter::class.java, { counter })
            .withBean(E2ePrintAdapter::class.java, { E2ePrintAdapter(counter) })
            .withPropertyValues(
                "snodra.messaging.service-name=e2e",
                "snodra.messaging.type-prefix=e2e",
                "snodra.messaging.hub.enabled=false",
                "snodra.messaging.store.type=memory",
                "snodra.messaging.event-store=memory",
                "snodra.messaging.events.consumer.enabled=false",
                "snodra.messaging.sagas.relay.poll-interval=50ms",
                "snodra.messaging.deadlines.poll-interval=50ms",
            )
            .run { context ->
                assertNull(context.startupFailure)
                val ctx = MessageContext("evt-1", "e2e.Started", "corr-1", null, emptySet(), null, mapOf("id" to "evt-1"))
                context.getBean(LocalEventDispatcher::class.java).dispatch("evt-1", "e2e.Started", """{"jobId":"j1"}""".toByteArray(), ctx)
                await().atMost(Duration.ofSeconds(10)).until { counter.prints.get() == 1 }
            }
    }
}

/** An own streaming type of this test only. */
@MessageType("test.OwnStream")
data class OwnStream(val n: Int) : com.damoreira.snodra.messaging.api.StreamingQuery<Count>

/** `test.OwnStream` sent as a point query: the same wire name, a point-query class. */
@MessageType("test.OwnStream")
data class OwnStreamAsPoint(val n: Int) : Query<Count>

@MessageType("test.UnknownCount")
data class UnknownCount(val key: String) : Query<Count>
