<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging</h1>

<p align="center">
  The Spring Boot starter of the Snodra messaging suite: commands, queries, events, sagas and event processors,
  routed by Snodra Server.
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/kotlin/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The core of the Kotlin library: the `EventBus`, `CommandBus` and `QueryBus`, the handler annotations, the hub client,
the outbox, the event processors, the sagas and their auto-configuration. You write annotated methods on Spring beans;
the starter finds them, registers their types with every hub and keeps the streams, permits, retries and timeouts.

- **Every query mode**: commands and point queries, scatter-gather, streaming (a `Flow`) and subscription, with
  deadlines, retries and routing keys. A command or point query of a type the service handles itself is answered
  in-process; a query of a shared type goes through the server whenever there is one, and
  `snodra.messaging.hub.always-route-through-hub` sends every command and query through it.
- **Message contracts**: each handled and consumed type declares its version and a JSON Schema generated from the Kotlin
  type (or checked in), so Snodra Server's schema catalogue lists it.
- **Events through the outbox**, event processors with status and control, dead letters, sagas with deadlines and
  idempotent external calls, on the event store and the message store add-ons on the classpath (the in-memory ones
  serve tests).
- **The hub connection**: registration, heartbeats, reconnects, flow control and several hubs, with a static token, an
  OAuth2 client-credentials JWT or a client certificate, and guards on handlers (`@RequiresAuthentication`).
- **Checked by tests anyone can run**: the conformance runner's checks, and the event-store and message-store kits
  every store add-on passes.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.11.1"

dependencies {
    implementation("com.damoreira.snodra:snodra-messaging:$snodraVersion")
}
```

It needs Java 25, Spring Boot 4 and Kotlin 2.4, and brings `snodra-messaging-api`, kotlinx-coroutines and Spring's
transactions with it, and its own gRPC client as runtime dependencies (grpc-java with its shaded Netty transport,
grpc-kotlin and protobuf). The event stores, the message stores and the testing kits are separate modules of the same
version: [the add-ons](https://github.com/snodra/snodra-messaging#add-ons).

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

`@MessageType` names the type on the wire and gives its version, 1 unless it says otherwise; the payload is JSON.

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

A method of a Spring `@Component`, plain or `suspend`; an exception reaches the caller as `RemoteHandlerException`
with its message. Settings are the environment variables every official library reads (`SNODRA_SERVICE_NAME`,
`SNODRA_SERVER_ADDRESS`, ...), with the Spring properties under `snodra.messaging.*` as Kotlin's own form. A caller
sends with `commandBus.send(PlaceOrder("o-1", "book"))`, or `sendBlocking` outside a coroutine.

## An event

The handler above publishes `OrderPlaced` in the transaction that writes the order row, so the outbox entry and the row
commit together. A handler in this service or any other takes it in its processor:

```kotlin
@EventHandler
fun confirm(event: OrderPlaced) {
    jdbc.sql("UPDATE orders SET status = 'CONFIRMED' WHERE id = :id").param("id", event.orderId).update()
    log.info("Confirmed order {}", event.orderId)
}
```

The relay publishes the outbox at least once; the handler's writes and its processed-event marker commit together, so a
redelivered event is skipped. `@ProcessingGroup("orders")` on a class runs its handlers in a processor of their own.
`DeadLetters`, `SagaFailures` and `ProcessorControl` work the dead letters, the parked saga events and the pause from
the service's own code.

## Documentation

Quick start, configuration, API and testing: <https://snodra.damoreira.com/docs/messaging/kotlin/>. The hub must be
Snodra Server 0.8.0 or later. A complete service is
[`examples/orders-sql`](https://github.com/snodra/snodra-messaging/tree/main/examples/orders-sql), the code above on
PostgreSQL.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The module's tests start Kafka, MongoDB and the hub image through Testcontainers and need Docker; the end-to-end tests
skip without the hub image (`SNODRA_SERVER_IMAGE`):

```sh
./gradlew :snodra-messaging:test
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
