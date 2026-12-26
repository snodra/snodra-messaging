<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="docs/assets/brand/svg/snodra-messaging.svg" width="160">
</p>

<h1 align="center">Snodra Messaging (Kotlin)</h1>

<p align="center">
  Commands, queries, events, sagas and event processors for Spring Boot services, routed by Snodra Server and stored in Kafka, RabbitMQ, MongoDB or SQL.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-messaging/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-messaging/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging"></a>
  <img alt="Kotlin" src="https://img.shields.io/badge/Kotlin-2.4.21-7F52FF?logo=kotlin&logoColor=white">
  <img alt="Spring Boot" src="https://img.shields.io/badge/Spring_Boot-4.1.2-6DB33F?logo=springboot&logoColor=white">
  <a href="https://snodra.damoreira.com/docs/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

One Spring Boot starter that gives a service everything it needs to take part in a Snodra system, and
nothing it does not: the buses, the handlers, the stores and the tests.

- **Commands and queries** through Snodra Server, with deadlines, retries and streaming queries. A command or point query
  of a type the service handles itself is answered in-process; a query of a shared type goes through the server whenever
  there is one. With the server turned off (`snodra.messaging.hub.enabled=false`) every command and point query of an
  own type, a shared one included, is answered in-process, any other type fails with `NoHandlerException`, and a gather,
  a streaming query and a subscription fail because they need the server.
  `snodra.messaging.hub.always-route-through-hub` sends every command and query through the server instead (it needs
  the server on).
- **Every query mode**: point, scatter-gather (`scatterGather`, `scatterGatherFlow`), streaming (a `Flow`) and
  subscription (`subscribe`, with a `QueryUpdateEmitter` on the handler's side).
- **Versioned contracts** in Snodra Server's schema catalogue: `@MessageType(version = n)`, a JSON Schema generated for
  every handled type and consumed event (or a checked-in one), and the version headers on every request and event.
- **Events** published through the outbox of a message store, never by a second write.
- **Event processors** that are idempotent by construction: processed-event markers in the same store. Each processor
  (`@ProcessingGroup`, else `default`) reads in its own subscription, `<prefix>.<processor>`, and fails on its own.
- **Dead letters and processor control**: a record that exhausts its attempts is parked in the message store, and
  `DeadLetters` lists, retries and discards it; the hub's dashboard, or `ProcessorControl` from code, pauses, resumes
  and resets a processor on every instance.
- **Sagas** with associations, deadlines and a relay that retries commands, with idempotent adapters
  (`@IdempotentHandler`, recorded in `external_calls`) and the partner's answer from its own Kafka topic, a verified
  webhook (`WebhookSignatureVerifier`, `ExternalEventIngress`) or polling.
- **Stores are add-ons**: Kafka or RabbitMQ Streams for events, MongoDB or SQL (PostgreSQL, MySQL) for state.
- **The hub connection**: registration, heartbeats, reconnects, flow control, timeouts and several hubs, with a static
  token, an OAuth2 client-credentials JWT or a client certificate (mTLS).
- **Metrics** through Micrometer, bound when the application has a `MeterRegistry`.
- **Testing kits** for event stores, message stores and handlers, with Testcontainers: `InMemoryBuses`,
  `@SnodraInMemory`, `InProcessHub` and `SagaTestFixture`.
- **Checked by tests anyone can run**: the 40 checks of the conformance runner against `examples/conformance-service`,
  the event-store and message-store kits on every store add-on, and end-to-end tests against the real hub image.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.14.2"

dependencies {
    implementation("com.damoreira.snodra:snodra-messaging:$snodraVersion")

    // One event store and one message store, when the service publishes or handles events:
    implementation("com.damoreira.snodra:snodra-messaging-kafka:$snodraVersion")    // Kafka event store, partner topics
    implementation("com.damoreira.snodra:snodra-messaging-rabbitmq:$snodraVersion") // RabbitMQ Streams event store
    implementation("com.damoreira.snodra:snodra-messaging-mongo:$snodraVersion")    // MongoDB message store
    implementation("com.damoreira.snodra:snodra-messaging-jdbc:$snodraVersion")     // SQL message store

    testImplementation("com.damoreira.snodra:snodra-messaging-test:$snodraVersion")
}

// A service's *-api module (its message types, for the services that call it) needs only:
// api("com.damoreira.snodra:snodra-messaging-api:$snodraVersion")
```

Everything is on Maven Central; no repository configuration beyond `mavenCentral()`. Every module of a
release has the same version. The modules are built for Java 25 and target Spring Boot 4 and Kotlin 2.4; each add-on
depends on the core of its version and on its own client, never the reverse, and the published POMs carry resolved
versions and import the Spring Boot BOM.

## Add-ons

| Add-on | Artifact | Holds |
|---|---|---|
| Kafka event store | [`snodra-messaging-kafka`](snodra-messaging-kafka/) | Events, in ordered partitions, with `replay`, `lag`, `native-dead-letter` and `browse`; it also reads a partner's topic |
| RabbitMQ Streams event store | [`snodra-messaging-rabbitmq`](snodra-messaging-rabbitmq/) | Events, in a partitioned super stream, with `browse`, `lag` and `native-dead-letter`, and `replay` with the management API |
| MongoDB message store | [`snodra-messaging-mongo`](snodra-messaging-mongo/) | Outbox, markers, dead letters, processor control, external calls and saga records, in the shared collections |
| SQL message store | [`snodra-messaging-jdbc`](snodra-messaging-jdbc/) | The same, on PostgreSQL or MySQL, in the shared V1 tables |

A service needs one event store and one message store: the add-ons on the classpath provide them. With two of a kind,
`snodra.messaging.event-store` and `snodra.messaging.store.type` choose; a store bean the application defines wins over
every add-on. The in-memory stores serve tests. [`snodra-messaging-api`](snodra-messaging-api/) holds the message
annotations and marker types, without Spring, and [`snodra-messaging-test`](snodra-messaging-test/) the testing kits.
The settings and guarantees are on <https://snodra.damoreira.com/docs/add-ons/>.

## A message type

```kotlin
/** Places an order. */
@MessageType("examples.orders.PlaceOrder")
data class PlaceOrder(val orderId: String, val item: String) : Command<OrderAccepted>

/** Reply to [PlaceOrder]. */
data class OrderAccepted(val orderId: String)

/** Published, through the outbox, in the transaction that stored the order. */
@MessageType("examples.orders.OrderPlaced")
data class OrderPlaced(val orderId: String, val item: String) : Event
```

A message is a Kotlin class that implements `Command<R>`, `Query<R>` or `Event` from `snodra-messaging-api`; its payload
is JSON, as Jackson writes it. `@MessageType` names it on the wire (without it, `<type-prefix>.<class name>`) and gives
the version of its contract, 1 unless it says otherwise (`@MessageType("orders.PlaceOrder", version = 2)`). The JSON
Schema is generated from the Kotlin type, or checked in as the classpath resource
`snodra/schemas/<type>.v<version>.schema.json`; a type the generator cannot describe fails the startup naming it.

Every request carries its version and the response version it expects (`snodra-schema-version` and
`snodra-response-schema-version`), and every published event carries `snodra-schema-version`. A processor skips and
acknowledges a record of another version of an event type than the one it consumes (never retried, never a dead
letter), so a service consumes one version of an event type at a time.

## A handler

```kotlin
@CommandHandler
fun place(command: PlaceOrder, ctx: MessageContext): OrderAccepted = transaction.execute {
    jdbc.sql("INSERT INTO orders (id, item, status) VALUES (:id, :item, 'PLACED')").param("id", command.orderId).param("item", command.item).update()
    events.publishBlocking(OrderPlaced(command.orderId, command.item), key = command.orderId)
    require(command.item.isNotBlank()) { "an order needs an item" }
    log.info("Placed order {} (correlationId {})", command.orderId, ctx.correlationId)
    OrderAccepted(command.orderId)
}
```

The starter finds it, registers the type on the server and runs it. The handler is a method of a Spring `@Component`
(here with a `JdbcClient`, the `EventBus` and a `TransactionTemplate`); it may also be `suspend`, and a `@Transactional`
one is a plain function. An exception is the caller's `RemoteHandlerException` (`HANDLER_ERROR`) with its message: the
`require` above fails after both writes, and neither commits. `@RequiresAuthentication(expression = …)` on a handler
checks the forwarded caller first (Spring Security SpEL, with `#message` and `#ctx`). A service is configured with the
environment variables every official library reads (`SNODRA_SERVICE_NAME`, `SNODRA_SERVER_ADDRESS`, `SNODRA_OUTBOX_LEASE_MS`
or `SNODRA_OUTBOX_LEASE=2m`, and the rest of the
[shared list](https://snodra.damoreira.com/docs/library-authors/configuration/)); the Spring properties under
`snodra.messaging.*` are Kotlin's own form of the same settings, for `application.yaml`.

Sending is `commandBus.send(PlaceOrder("o-1", "book"))` (or `sendBlocking` outside a coroutine) and
`queryBus.send(query)`, with `SendOptions` for the priority, the timeout, the routing key and the retry policy of one
call.

## An event

An event is a message type too. The handler above publishes `OrderPlaced` with the `EventBus` inside the transaction
that writes the order row, so the outbox entry and the row commit together. A handler in this service or any other
takes it in its processor:

```kotlin
@EventHandler
fun confirm(event: OrderPlaced) {
    jdbc.sql("UPDATE orders SET status = 'CONFIRMED' WHERE id = :id").param("id", event.orderId).update()
    log.info("Confirmed order {}", event.orderId)
}
```

The relay in every instance publishes what the outbox holds, at least once; the handler's writes and its
`processor:default:<eventId>` marker commit in one transaction of the message store (here the service's PostgreSQL,
through `snodra-messaging-jdbc`), so a redelivered event is skipped. The key is the order key: events with one key reach
a processor in publish order. A class annotated `@ProcessingGroup("orders")` runs its handlers in the processor
`orders` instead of `default`, which also runs the sagas.

The service's own code works the dead letters and the pause as the hub's dashboard does: in mode `collection` (the
default), `DeadLetters.retry(id)` returns a `RetryResult` (`Retried`, `Failed`, `Blocked` behind its key's head and so
on) and `ProcessorControl.pause("orders")` pauses the processor on every instance. It also works the parked saga
events, which the dashboard does not: `SagaFailures.retry(id)` applies a parked saga event once.

## Hub notices

A hub with the `snodra-catalog` add-on tells an instance when a contract it sends, serves or consumes is deprecated or
breaks its type's compatibility policy (`ServerMessage.notice`). The library logs each one at WARN, once per (kind, type,
payload version, response version, event) per stream session, naming the hub, the contract and the hub's message; counts it in
`snodra_hub_client_notices_total{kind,type}` (`kind` = `deprecated`, `incompatible`, or `unknown` for a kind a later hub
added); and hands it to every `HubNoticeListener` bean:

```kotlin
@Bean
fun deprecations() = HubNoticeListener { notice ->
    log.warn("{} v{} is {}: {} (retires {})", notice.type, notice.payloadVersion, notice.kind, notice.message, notice.retireAt)
}
```

Listeners run one notice at a time on a lane of their own, never on the stream's read loop; one that throws is logged
and the stream goes on. The shutdown waits at most 1 s for the notices still queued, after the streams closed; past it no
listener call starts (one already running is not interrupted) and the rest are dropped, logged at DEBUG with their
count. A notice never stops the instance: it keeps working.

## Documentation

The library needs **Snodra Server 0.8.0 or later**: it speaks the `hub.proto` of 0.10.0 (CI tests against 0.11.1),
whose additions since 0.8.0 an older hub never sends, and a 0.7 hub reports a dead-letter retry the library answers
`Skipped` as a failure. The hub's schema catalogue must be on
(the default): the library declares the contract of every handled type and consumed event. Kotlin generates its own
schemas and the generators of the libraries differ, so a service in another language that serves the same type must
declare the same checked-in schema as this one
([Services in different languages](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)).

- [Quick start](https://snodra.damoreira.com/docs/messaging/kotlin/quickstart/),
  [configuration](https://snodra.damoreira.com/docs/messaging/kotlin/configuration/) (the settings map and every hub
  credential), [API](https://snodra.damoreira.com/docs/messaging/kotlin/api/) (handlers, query modes, sagas, processors
  and dead letters), [testing](https://snodra.damoreira.com/docs/messaging/kotlin/testing/) (the in-memory harness, the
  in-process hub and Testcontainers) and [modules and build](https://snodra.damoreira.com/docs/messaging/kotlin/modules/):
  **<https://snodra.damoreira.com/docs/messaging/kotlin/>**.
- The add-ons: [Add-ons](https://snodra.damoreira.com/docs/add-ons/), and each module's README.
- Complete services: [`examples/orders-sql`](examples/orders-sql/) (the code above, on PostgreSQL) and the sandbox of
  [`examples/`](examples/README.md) (two services through the hub, a saga with a fake partner, processors and dead
  letters).
- Services written with any Snodra library speak the same protocol (`snodra.hub.v1`, `proto/README.md`) and share the
  event records and store layouts.
- Other languages: <https://snodra.damoreira.com/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

CI cuts every version from the commit types. Never push a tag. When every check passes on a push to
`main`, the commit subjects since the last `v*` tag decide:

- any `feat` is the next minor;
- otherwise any `fix` or `perf` is the next patch;
- anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`, `style`) releases nothing.

CI then builds the Maven Central bundle with that version and checks it. It tags the tested commit
`vX.Y.Z` and publishes every module to Maven Central and to the GitHub release. No file holds the version:
the build takes it from the tag, so there is no release commit. Once Maven Central has the version, the release
workflow writes it into the install lines of this README and of every module README (`scripts/readme-versions.sh`) and
pushes them to `main` as `docs: install lines at X.Y.Z`, which releases nothing. Pull before you push: `main` then
carries that commit. A run waiting in the queue meanwhile still releases its own commit: CI does not count those
commits as a newer push (`scripts/main-moved.sh`).

- Below 1.0.0, any `type!:` subject and any line starting `BREAKING CHANGE:` count as a minor, never a
  major. 1.0.0 is declared by hand.
- A revert (`Revert "feat: ..."`, `revert:`) is not a release reason. The reverted change stays in the last
  published version until the next `feat`, `fix` or `perf`.
- Only tags shaped `vN.N.N` count. The highest one reachable from `main` is the last release.
- `scripts/next-version.sh` holds the rule. `for t in scripts/*.test.sh; do sh "$t"; done` runs the tests
  of the release scripts.

A release needs every check green, the throughput floors included. If a check fails spuriously, use
**Re-run failed jobs**: the release follows when it passes.

If a release fails half way (the tag exists, Maven Central or the GitHub release does not have it), use
**Re-run failed jobs** on that run, or run the `release` workflow by hand with the existing tag. A version
Maven Central already shows is not uploaded again. After the upload itself succeeded, wait until the
version shows on Maven Central (it can take half an hour) before you re-run: until then a re-run uploads
it again, and Maven Central refuses it. The GitHub release stays a draft until the upload to Maven Central
succeeded. **Re-run all jobs** on a run that tagged does nothing, because its commit then carries the tag. The README
job is safe to re-run: it commits nothing when the install lines already name the version.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.
