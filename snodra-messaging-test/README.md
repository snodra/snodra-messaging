<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-test</h1>

<p align="center">
  The testing kits of the Snodra messaging suite: in-memory buses and services, an in-process hub, a saga fixture, the
  store conformance kits and Testcontainers definitions.
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging-test"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging-test"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/kotlin/testing/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The test helpers of `snodra-messaging`, from a unit test without Docker to a service against the real hub image:

- `InMemoryBuses`: the `EventBus`, `CommandBus` and `QueryBus` in memory, for handler tests; messages still go through
  the JSON codec, and `published` lists the events.
- `@SnodraInMemory`: a `@SpringBootTest` of the whole service on the in-memory event and message stores, without a
  broker, a database or a hub; the `InMemoryEvents` bean publishes events to the service and reads back what it
  published, processed and dead-lettered.
- `SagaTestFixture`: drives one saga with events and time, in memory.
- `InProcessHub`: an in-JVM stand-in for the hub (flow control, every query mode, the schema catalogue, access control
  and processor control), for hub-client tests without a container.
- `EventStoreConformanceTest` and `MessageStoreConformanceTest`: the conformance kits every store add-on passes, a
  third party's included.
- `SnodraContainers`: unstarted Testcontainers definitions for Kafka (`kafkaBroker()`: Apache Kafka or Redpanda, as
  `SNODRA_KAFKA_TEST_FLAVOUR` and `SNODRA_KAFKA_TEST_IMAGE` say), MongoDB (a single-node replica set), PostgreSQL,
  MySQL and the hub image under test (`SNODRA_SERVER_IMAGE`, default `snodra-server:dev`), with access control, TLS, JWT
  and mTLS variants; `SnodraTestKafka` reads an event back from a topic.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.15.0"

dependencies {
    testImplementation("com.damoreira.snodra:snodra-messaging-test:$snodraVersion")
}
```

It depends on `snodra-messaging` of the same version and brings JUnit Jupiter's API, the Testcontainers modules for Kafka,
MongoDB, PostgreSQL and MySQL, and gRPC's in-process transport.

## Usage

A handler test on the in-memory buses:

```kotlin
@Test fun `SendGreeting is accepted with a fresh id and publishes GreetingDelivered keyed by name`() = runBlocking {
    val buses = buses()
    buses.register(GreetingHandlers(buses))

    val accepted = buses.send(SendGreeting("Ada"))

    assertEquals("Ada", accepted.name)
    assertTrue(accepted.id.isNotBlank())
    val published = buses.published.single()
    assertEquals("examples.GreetingDelivered", published.type) // explicit wire type, not "service-b.GreetingDelivered"
    assertEquals("Ada", published.key)
    val event = assertIs<GreetingDelivered>(published.event)
    assertEquals(accepted.id, event.id)
    assertEquals("Ada", event.name)
}
```

A saga test, events in and commands, events and deadlines out:

```kotlin
@Test fun `a printed postcard reported by webhook or topic ends the saga and cancels the timeout`() {
    saga().givenEvents(delivered("g1", "webhook-ada"))
        .whenEvent(PostcardPrinted("g1", "webhook-ada"))
        .expectSagaEnded()
        .expectNoScheduledDeadlines()
        .expectDispatchedCommands()
        .expectPublishedEvents()
}
```

`buses()` is `InMemoryBuses(typePrefix = "service-b")` and `saga()` is
`SagaTestFixture(GreetingDeliverySaga::class).givenCurrentTime(t0)`, both from
[`examples/service-b`](https://github.com/snodra/snodra-messaging/tree/main/examples/service-b/src/test/kotlin/com/damoreira/snodra/examples/b).

- `@SnodraInMemory` sets `snodra.messaging.store.type=memory`, `snodra.messaging.event-store=memory` and
  `snodra.messaging.hub.enabled=false`, and leaves out the Kafka add-on and Spring Boot's MongoDB auto-configurations
  (`exclude` keeps one the application needs). A request to another service's type then fails with
  `NoHandlerException`: a test that needs one declares `InMemoryBuses` or an `InProcessHub` connection.
- A store add-on proves itself by subclassing a kit in its own tests: `MessageStoreConformanceTest` with `store()`
  returning a store over empty state, `EventStoreConformanceTest` with `source`, `eventStore()` and `messageStore()`.
- A test against a real hub needs Snodra Server 0.8.0 or later with its catalogue on (the default);
  `SnodraContainers.hubImageAvailable()` tells it to skip when the hub image is not in the local Docker daemon.

## Documentation

Every helper and its options: <https://snodra.damoreira.com/docs/messaging/kotlin/testing/>; testing a saga:
<https://snodra.damoreira.com/docs/messaging/kotlin/api/#testing-a-saga>; what the kits check:
<https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#the-conformance-kit> and
<https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-conformance-kit>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/kotlin/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
