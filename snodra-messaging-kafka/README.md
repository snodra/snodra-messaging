<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-kafka</h1>

<p align="center">
  The Kafka event store for the Snodra messaging suite, and a reader of a partner's Kafka topic.
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging-kafka"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging-kafka"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/kafka-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The Kafka event-store add-on of `snodra-messaging`: `KafkaEventStore` implements the core's `EventStore` on Apache
Kafka, on the layout the published
[Kafka wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules) fix, so a
record any official Snodra library writes is read here and the other way round. It also reads a partner's own topic
into the service's events (`snodra.messaging.external.kafka.sources.<name>`), whatever the service's own event store is.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.15.0"

dependencies {
    implementation("com.damoreira.snodra:snodra-messaging:$snodraVersion")
    implementation("com.damoreira.snodra:snodra-messaging-kafka:$snodraVersion")
    implementation("com.damoreira.snodra:snodra-messaging-mongo:$snodraVersion") // or another message store
}
```

It depends on `snodra-messaging` of the same version and on the plain Kafka clients (`org.apache.kafka:kafka-clients`,
whose classes are on the service's compile classpath for its client properties).

## Usage

On the classpath, the add-on is the service's event store: the outbox relay publishes to it and every processor reads
from it. Nothing connects before the first publish or subscription.

```bash
SNODRA_KAFKA_BOOTSTRAP_SERVERS=kafka-0:9092,kafka-1:9092
SNODRA_KAFKA_SECURITY_PROTOCOL=SASL_SSL
SNODRA_KAFKA_SASL_MECHANISM=SCRAM-SHA-512
SNODRA_KAFKA_SASL_USERNAME=orders-service
SNODRA_KAFKA_SASL_PASSWORD_FILE=/run/secrets/kafka-password
```

These are the variables every official library reads
([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on)); the Spring properties
under `snodra.messaging.kafka.*` are Kotlin's own form of the same settings, for `application.yaml`.

With the RabbitMQ Streams add-on on the classpath too, `snodra.messaging.event-store=kafka` (or `rabbitmq-streams`)
chooses; without it the startup fails naming both. An `EventStore` bean the application defines wins over the add-on.

### Settings

| Variable | Property (`snodra.messaging.kafka.`) | Default | Meaning |
|---|---|---|---|
| `SNODRA_KAFKA_BOOTSTRAP_SERVERS` | `bootstrap-servers` | `broker:19092` | The Kafka bootstrap servers |
| `SNODRA_KAFKA_SECURITY_PROTOCOL` | `security-protocol` | the client's | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`: the client's `security.protocol` |
| `SNODRA_KAFKA_SASL_MECHANISM` | `sasl.mechanism` | the client's | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`: the client's `sasl.mechanism`; needed with a user |
| `SNODRA_KAFKA_SASL_USERNAME` / `_PASSWORD` / `_PASSWORD_FILE` | `sasl.username` / `password` / `password-file` | none | The SASL user and its password (the file wins, read at startup); together they are the client's `sasl.jaas.config`. The password is never logged and is masked in the actuator's `configprops` and `env` |
| `SNODRA_KAFKA_TLS_CA_FILE` | `tls.ca-file` | the client's | PEM CA certificates of the brokers (`ssl.truststore.*`, type `PEM`) |
| `SNODRA_KAFKA_TLS_CLIENT_CERT_FILE` / `_KEY_FILE` | `tls.client-cert-file` / `client-key-file` | none | PEM client certificate and its unencrypted PKCS#8 key, both or neither (`ssl.keystore.*`, type `PEM`) |
| `SNODRA_KAFKA_ADMIN_TIMEOUT_MS` (or `SNODRA_KAFKA_ADMIN_TIMEOUT=10s`) | `admin-timeout` | `10s` | The most one admin call, commit or offset read waits |
| `SNODRA_KAFKA_STATUS_REFRESH_MS` (or `SNODRA_KAFKA_STATUS_REFRESH=1s`) | `status-refresh` | `1s` | How often a subscription refreshes the end offsets it counts lag against |
| `SNODRA_KAFKA_MAX_POLL_RECORDS` | `max-poll-records` | `100` | The most records one poll of a subscription takes |
| — | `client-properties` | none | Any other Kafka client property for the producer, the consumers and the admin client (`client-properties[client.id]=orders`). They never replace what the store depends on (the group, the deserializers, manual commits, acks and idempotence); their values are never logged and are masked in the actuator's `configprops` and `env` |

The security settings have no defaults of their own: unset, the client's default applies, or what `client-properties` sets.
One of them together with the same client setting in `client-properties` (`SNODRA_KAFKA_SECURITY_PROTOCOL` and
`client-properties[security.protocol]`, the SASL user and `sasl.jaas.config`, a TLS file and its `ssl.*` keys) fails the
startup naming both, even when they agree; so does `security-protocol` with `client-properties[security.protocol]`.

The source topic, the subscriptions' prefix and the dead-letter mode are the core's (`snodra.messaging.events.*`). An
invalid client property does not fail the startup: the clients are built on first use, so a processor reads `FAILING`
with the problem in its last error, and the outbox relay retries its publishes.

### Guarantees

A source is a topic, a segment one of its partitions and a position an offset (both in decimal); a subscription's name
is its consumer group, `<prefix>.<processor>`.

- One record per event: the value is the event's JSON payload, the key the event's key, and every header a record
  header (UTF-8).
- The producer partitions keys with the Java client's default partitioner, so one key from any publisher lands on one
  partition and keeps its order there.
- The producer is idempotent with `acks=all`; one send takes at most 40 s. A record that is too large, a refused
  authorization or an invalid topic is given up at once; other failures are retried by the outbox relay.
- The committed offset is the next one to read, after the record was acknowledged; a new group starts at the earliest
  offset. Processed-event markers suppress the redeliveries.
- A redelivery only moves back: it seeks a partition back to an offset before the next one, changes nothing for the next
  one itself, and refuses one ahead of it (a seek forward would skip the records between) and an acknowledgement or a
  redelivery at or past the partition's head, as invalid.
- A dead letter goes to `<topic>.dlt` in mode `event-store`. The store never creates or changes a topic: create the
  topic and its `.dlt` first, or turn broker auto-creation on.

The store declares all four capabilities: `replay` (a reset moves a group's offsets through an `Admin` client), `lag`
(the end offsets against the committed ones), `native-dead-letter` and `browse` (the event browser, a separate program,
can read the topics).

### A partner's topic

When a partner produces to its own topic, a source of that name reads it, and a bean named like the source translates
each record into one of the service's events:

```yaml
snodra:
  messaging:
    external:
      kafka:
        sources:
          printer:                       # the source's name
            topic: printer.events
            # bootstrap-servers: partner-kafka:9092   # default: snodra.messaging.kafka.bootstrap-servers
            # group-id: ...                           # default: <service-name>.external.printer
            # properties: { security.protocol: SSL }  # extra consumer properties
```

```kotlin
@Component("printer")
class PrinterTranslator(private val codec: JsonCodec) : ExternalRecordTranslator {
    override fun translate(record: ExternalRecord): TranslatedEvent {
        val notification = codec.decode(record.payload, PrinterNotification::class)
        return TranslatedEvent(PostcardPrinted(notification.jobId, notification.name), dedupeKey = notification.deliveryId)
    }
}
```

One consumer per source, in its own group, from the earliest offset for a new group. Each record is translated and
dispatched locally to the service's event handlers and sagas, never republished, once per dedupe key (the partner's own
id; without it `<name>:<partition>:<offset>`), and its offset is committed after the dispatch. A translator that returns
`null` ignores the record; one that keeps throwing is retried `events.consumer.max-attempts` times, then logged and
skipped: never a dead letter, never a stopped source. `properties` cannot set the servers, the group, the deserializers
or auto-commit (such an entry fails the startup, naming it), a partner's topic is never created, and the source names
`processor`, `saga`, `ingress` and `failed` are reserved, also as the first `:`-separated part of a name (`failed:x`).

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; the event-store
contract and the wire rules: <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/>; partner topics:
<https://snodra.damoreira.com/docs/messaging/kotlin/api/#hearing-from-the-partner-a-topic-of-its-own>; the library's
pages: <https://snodra.damoreira.com/docs/messaging/kotlin/>. A service with a partner topic is
[`examples/service-b`](https://github.com/snodra/snodra-messaging/tree/main/examples/service-b).

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start Apache Kafka through Testcontainers and run the event-store conformance kit against it; they need
Docker:

```sh
./gradlew :snodra-messaging-kafka:test
```

`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs them against Redpanda instead (`apache`, the default, is Apache Kafka), and
`SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned image. The `kafka-compat` workflow runs them against both on
every push to `main` and weekly; the results: <https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
