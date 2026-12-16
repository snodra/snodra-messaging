<p align="center">
  <img alt="Snodra Messaging for Kotlin mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-mongo</h1>

<p align="center">
  The MongoDB message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/com.damoreira.snodra/snodra-messaging-mongo"><img alt="maven central" src="https://img.shields.io/maven-central/v/com.damoreira.snodra/snodra-messaging-mongo"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The MongoDB message-store add-on of `snodra-messaging`: `MongoMessageStore` keeps the outbox, the processed-event
markers, the dead letters, the processor control, the idempotent external calls and the sagas in the service's own
MongoDB database, in the collections and documents of the shared
[MongoDB layout](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/) that every Snodra library reads and
writes. The outbox entry joins the transaction of the service's own document writes, so the state change and the event
commit together.

## Install

```gradle-kotlin-dsl
val snodraVersion = "0.13.1"

dependencies {
    implementation("com.damoreira.snodra:snodra-messaging:$snodraVersion")
    implementation("com.damoreira.snodra:snodra-messaging-mongo:$snodraVersion")
    implementation("com.damoreira.snodra:snodra-messaging-kafka:$snodraVersion") // or another event store
}
```

It depends on `snodra-messaging` of the same version and brings Spring Boot's Data MongoDB starter. The database must be
a **replica set** (a single-node one is enough): the store needs MongoDB transactions.

## Usage

With a `MongoTemplate` in the application (Boot's `spring.mongodb.uri`) the store is created, its indexes are made at
startup and the service's `@Transactional` methods run in MongoDB transactions:

```bash
SNODRA_STORE_MONGO_URI=mongodb://mongo:27017/orders?replicaSet=rs0   # sets spring.mongodb.uri, the Spring Boot 4 key
SNODRA_STORE_MONGO_DATABASE=orders                                   # optional: sets spring.mongodb.database
```

The add-on provides a `MongoTransactionManager` (unless the application declares one): it is the store's, and it also
backs the application's `@Transactional` methods, so business writes, outbox entries and markers commit together. Its
commit reports a write conflict as a transient failure, which the saga runtime retries; an application's own
`MongoTransactionManager` is kept as it is, without that mapping.

### Settings

Each variable is one every official library reads ([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#sql-and-mongodb-add-ons));
the property is Kotlin's own form of it.

| Variable | Property | Default | Meaning |
|---|---|---|---|
| — | `snodra.messaging.store.type` | the only one | `mongo` chooses this store when another store add-on is on the classpath too; naming another (`jdbc`, `memory`) makes this one step back. Two store add-ons without the setting fail the startup, naming both. A `MessageStore` bean the application defines itself wins over every add-on |
| `SNODRA_STORE_INIT_SCHEMA` | `snodra.messaging.store.init-schema` | `true` | Create the indexes at startup (idempotent); `false` when the service creates them itself: the startup then checks every index by name, with its keys, uniqueness, partial filter and TTL, and fails naming what differs |
| `SNODRA_OUTBOX_RETENTION_MS` | `snodra.messaging.outbox.retention` | `7d` | Sent outbox entries are deleted after this |
| `SNODRA_IDEMPOTENCY_RETENTION_MS` | `snodra.messaging.idempotency.retention` | `30d` | Processed-event markers |
| `SNODRA_EXTERNAL_CALLS_RETENTION_MS` | `snodra.messaging.external.calls.retention` | `30d` | External-call records, after their last update |
| `SNODRA_SAGAS_ENDED_RETENTION_MS` | `snodra.messaging.sagas.ended-retention` | `30d` | Ended sagas |
| `SNODRA_SAGAS_DISPATCH_RETENTION_MS` | `snodra.messaging.sagas.dispatch-retention` | `7d` | Dispatched saga entries |
| `SNODRA_DEADLINES_RETENTION_MS` | `snodra.messaging.deadlines.retention` | `7d` | Fired or cancelled deadlines |
| `SNODRA_SAGAS_FAILED_RETENTION_MS` | `snodra.messaging.sagas.failed-retention` | `30d` | What failed for good: saga dispatch entries given up on and parked saga events |
| `SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS` | `snodra.messaging.events.dead-letter.retention` | `30d` | Dead letters (each carries its `expireAt`) |

The retentions are TTL indexes, so MongoDB's TTL monitor (about every 60 seconds) does the deleting. Give every
instance sharing a database the same retentions. A TTL index takes whole seconds and MongoDB's `expireAfterSeconds` is a
32-bit integer: a retention above `2147483647s` fails the startup naming the setting. Every dead-letter read leaves out a
letter whose `expireAt` passed, whenever the TTL monitor gets to it, so an expired letter never blocks its key.

### Guarantees

- **Transactions, not a side write.** Writes that belong with the service's (an outbox entry, a marker, the saga state)
  join the transaction through the `MongoTemplate`'s session; what must commit on its own (dead letters, processor
  control) is written outside it. A rollback leaves no event and no marker. A transaction that is not the store's own
  (another MongoDB store's, another database's, a JDBC or JPA manager's) is refused with an error, never written around.
- **The shared layout.** The collections `outbox`, `processed_events`, `dead_letters`, `processor_control`,
  `external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines` and `saga_failures`, with no `_class`
  field: a Kotlin, Rust, Go, Python or TypeScript instance can share one database.
- **One database per logical service.** Instances share it; two different services keep separate databases, because
  markers and claims carry no service name.
- **Every port**: the outbox, the processed-event markers, the dead letters, the processor control, the external calls
  and the sagas with their dispatch, deadlines and failures. Times are stamped with the application's clock.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/>; every
collection, field and index: <https://snodra.damoreira.com/docs/library-authors/mongodb-layout/>; the message-store
contract: <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/kotlin/>. The sandbox services of
[`examples/`](https://github.com/snodra/snodra-messaging/tree/main/examples) run on it.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start a MongoDB replica set through Testcontainers and run the message-store conformance kit against it; they
need Docker:

```sh
./gradlew :snodra-messaging-mongo:test
```

## Releases

Released with every module of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
