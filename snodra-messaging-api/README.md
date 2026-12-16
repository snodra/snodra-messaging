<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-api</h1>

<p align="center">
  The message annotations and marker types of the Snodra messaging suite, without Spring: what a service's own API
  module depends on.
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging-api"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging-api"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/kotlin/modules/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The types a message class is made of: `@MessageType` (the wire name and the version of the contract) and the marker
interfaces `Event`, `Command<R>`, `Query<R>`, `StreamingQuery<R>` and `SubscriptionQuery<I, U>`. Pure Kotlin: no
Spring, Kafka or gRPC. A service publishes its message classes in an API module of its own on this artifact alone, so
the services that call it get the types and nothing else; the starter, `snodra-messaging`, depends on it.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.13.2"

dependencies {
    api("com.damoreira.snodra:snodra-messaging-api:$snodraVersion")
}
```

It needs Java 25 and depends only on the Kotlin standard library.

## Usage

A service's API module holds its commands, queries, replies and events:

```kotlin
/** Command owned by service-c: upper-case the text. */
@MessageType("examples.Shout")
data class Shout(val text: String) : Command<Shouted>

data class Shouted(val text: String)

/** Query owned by service-c: reverse the text. */
@MessageType("examples.Reverse")
data class Reverse(val text: String) : Query<Reversed>

data class Reversed(val text: String)

/** Published by service-c while handling [Shout]. */
@MessageType("examples.TextShouted")
data class TextShouted(val text: String, val at: Instant) : Event
```

- `Command<R>` and `Query<R>` carry the reply type, which the starter reads from the type argument at runtime; a generic
  reply such as `List<X>` is erased, so wrap it in a reply class.
- `@MessageType(value, version = 1)` names the type on the wire; the name must not change within a major version, while
  the Kotlin class may be renamed or moved. Without it the starter names the type `<type-prefix>.<class name>`. Raise
  `version` when the shape changes in a way the services handling the old shape cannot read: the hub then routes each
  request by the versions it names. A reply type without `@MessageType` has version 1.
- A `StreamingQuery<R>` is answered by a stream of `R` under the sender's back-pressure, and a
  `SubscriptionQuery<I, U>` by an initial result `I` followed by the updates `U`; neither can be sent as a point query.

## Documentation

The modules and their coordinates: <https://snodra.damoreira.com/docs/messaging/kotlin/modules/>; message types and
contracts: <https://snodra.damoreira.com/docs/messaging/kotlin/api/#contracts>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/kotlin/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
