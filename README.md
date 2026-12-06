# Kafka Encrypting Serde

[![CI](https://github.com/tomasselnekovic/kafka-encrypting-serde/actions/workflows/ci.yml/badge.svg)](https://github.com/tomasselnekovic/kafka-encrypting-serde/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

End-to-end encryption of Kafka record values with keys that only the client holds.

The library wraps the `Serializer`, `Deserializer`, `Serde` or Kafka Connect `Converter` you already use
(Confluent Avro, JSON Schema, Protobuf, Apicurio, Kafka built-ins, your own) and encrypts the bytes it produces:

```
producer:  value ──► your serializer ──► bytes ──► AES-256-GCM ──► Kafka
consumer:  Kafka ──► AES-256-GCM ──► bytes ──► your deserializer ──► value
```

Brokers, replication, backups, Connect workers that just move bytes, and the people operating the cluster
only ever see ciphertext. Your serializer is not modified, patched or proxied: it is called exactly as
before, and the wrapper encrypts what comes out of it.

* **No runtime dependencies.** `kafka-clients` comes from your application (`provided`); your serdes are
  loaded by class name from your class path, in your versions. Crypto comes from the JDK.
* **Java 8+, kafka-clients 2.1+, Kafka Connect 2.4+.** CI runs the tests against kafka-clients 2.8, 3.9 and 4.0.
* **One jar** for producers, consumers, Kafka Streams and Kafka Connect.

## Contents

- [Install](#install)
- [Producer and consumer](#producer-and-consumer)
- [Keys](#keys)
- [Kafka Streams](#kafka-streams)
- [Kafka Connect](#kafka-connect)
- [Configuration reference](#configuration-reference)
- [Schema Registry, replication and the schema id](#schema-registry-replication-and-the-schema-id)
- [Cryptography and wire format](#cryptography-and-wire-format)
- [What this does not protect](#what-this-does-not-protect)
- [Examples](#examples)
- [Building and releasing](#building-and-releasing)

## Install

The library is distributed through [GitHub Releases](https://github.com/tomasselnekovic/kafka-encrypting-serde/releases),
not Maven Central. Download the release JAR and install it into your local Maven repository:

```bash
mvn install:install-file -Dfile=kafka-encrypting-serde-YOUR_VERSION.jar
```

Alternatively, build and install from source with `mvn -f core/pom.xml install`, or upload the release JAR to
your own repository manager. Then add the dependency using the corresponding version:

```xml
<dependency>
    <groupId>org.apache.kafka.connect.converters.payloadcrypto</groupId>
    <artifactId>kafka-encrypting-serde</artifactId>
    <version>YOUR_VERSION</version>
</dependency>
```

```groovy
implementation 'org.apache.kafka.connect.converters.payloadcrypto:kafka-encrypting-serde:YOUR_VERSION'
```

GitHub Releases also includes sources, javadoc, a Kafka Connect plugin zip and `SHA256SUMS`.

That is the only dependency to add. Nothing else is pulled in.

The Java package is `org.apache.kafka.connect.converters.payloadcrypto`; this project is not part of Apache Kafka.
This namespace allows Kafka Connect to load the converter through its isolated plugin class loader.
The package and Maven group rename is unreleased. Build the current source or use a release containing these
changes. When upgrading, update the Maven group, Java imports and configured class names, including custom key
providers. The encrypted record format is unchanged. The example Avro schema names have changed, so existing
example data and registered schemas may require migration.

## Producer and consumer

Two changes per client: the wrapper becomes the value (de)serializer, and your real (de)serializer moves into
`payload.encryption.inner.*`. All other settings, such as `schema.registry.url`, reach your serializer unchanged.

```properties
# producer
value.serializer=org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer
payload.encryption.inner.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
payload.encryption.static.keys.file=/etc/kafka-keys/payload.keys
schema.registry.url=https://schema-registry:8081
```

```properties
# consumer
value.deserializer=org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer
payload.encryption.inner.deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer
payload.encryption.static.keys.file=/etc/kafka-keys/payload.keys
schema.registry.url=https://schema-registry:8081
```

The consumer needs no key id: every record names the key it was encrypted with. A record that fails
authentication (wrong key, tampering) or names an unknown key raises a `SerializationException`, which the
consumer surfaces as `RecordDeserializationException` with topic, partition and offset, so you decide whether to
skip or stop.

Programmatic use works too:

```java
import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.KeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;

KeyProvider keys = StaticKeyProvider.single("k-2026-12", base64Key);
Serializer<Payment> serializer = new EncryptingSerializer<>(configuredAvroSerializer, keys);
Deserializer<Payment> deserializer = new DecryptingDeserializer<>(configuredAvroDeserializer, keys);
```

Only record **values** are encrypted. Record keys and headers stay in clear, so partitioning, compaction and
header-based routing keep working. Don't put sensitive data into keys.

## Keys

A key is 32 random bytes with an id. Generate one with the bundled tool or with OpenSSL:

```bash
java -cp kafka-encrypting-serde-YOUR_VERSION.jar org.apache.kafka.connect.converters.payloadcrypto.tools.GenerateKey k-2026-12
# k-2026-12:<44 base64 characters>

echo "k-2026-12:$(openssl rand -base64 32)"
```

Put the lines into a key file (one `id:BASE64` per line, `#` for comments) and mount it from a secret store the
**data owner** controls, such as a Kubernetes Secret in your namespace or your own Vault. Never put keys into
Git, connector configs or application properties. Kafka logs unknown config names but not their values;
use a file anyway.

**Rotation.** Add the new key to the file, roll it out to all consumers first, then switch producers with
`payload.encryption.static.active.key.id`. Keep the old key while records encrypted with it can still be read:
until the topic's retention has passed, or forever on compacted topics unless you re-produce.

**Loss.** There is no recovery. Back keys up in a second place you control, and make sure they exist
where your consumers run after a disaster-recovery failover.

**Other key sources.** Implement `KeyProvider` (for your own KMS or Vault) and set
`payload.encryption.key.provider.class`.

## Kafka Streams

Kafka Streams does not call `configure` on serdes passed to `Consumed`, `Produced` or `Materialized`.
Configure the inner serde yourself and wrap it:

```java
import org.apache.kafka.connect.converters.payloadcrypto.EncryptedSerde;
import org.apache.kafka.connect.converters.payloadcrypto.KeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;

KeyProvider keys = new StaticKeyProvider();
keys.configure(Map.of("payload.encryption.static.keys.file", "/etc/kafka-keys/payload.keys"));

SpecificAvroSerde<Payment> avro = new SpecificAvroSerde<>();
avro.configure(Map.of("schema.registry.url", schemaRegistryUrl), false);
Serde<Payment> payments = new EncryptedSerde<>(avro, keys);

builder.stream("payments.encrypted", Consumed.with(Serdes.String(), payments))
       .mapValues(processor::process)
       .to("payments.processed.encrypted", Produced.with(Serdes.String(), processedSerde));
```

Use encrypted serdes for **every** topic and state store downstream of encrypted data: outputs, `Grouped`,
`Materialized`, `Repartitioned`. A plain serde there writes plaintext back to Kafka. Changelog and repartition
topics written through an `EncryptedSerde` are encrypted. To skip records that cannot be decrypted instead of
stopping, use `LogAndContinueExceptionHandler`. For `default.value.serde`, the no-arg `EncryptedSerde` reads
`payload.encryption.inner.serde`.

Full example: [`examples/streams`](examples/streams).

## Kafka Connect

`EncryptedConverter` wraps any Connect `Converter`. Sink connectors decrypt, source connectors encrypt, with the
same wire format as the serde, so connectors and applications can be mixed freely.

```properties
value.converter=org.apache.kafka.connect.converters.payloadcrypto.connect.EncryptedConverter
value.converter.payload.encryption.inner.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://schema-registry:8081
value.converter.payload.encryption.static.keys=${file:/opt/kafka/secrets/payload.properties:keys}
```

**Installation.** Unpack `kafka-encrypting-serde-<version>-connect-plugin.zip` into a directory on the worker's
`plugin.path`. The wrapped converter must be in **the same plugin directory**, because it is loaded by this
plugin's class loader. The Apache Kafka built-in converters are always visible. With Strimzi, list both
artifacts under the same `plugins[].name`:

```yaml
spec:
  build:
    plugins:
      - name: payload-encryption          # one plugin directory = one class loader
        artifacts:
          - type: zip
            url: https://github.com/tomasselnekovic/kafka-encrypting-serde/releases/download/vYOUR_VERSION/kafka-encrypting-serde-YOUR_VERSION-connect-plugin.zip
          - type: zip
            url: <Confluent AvroConverter zip>
```

**Where the key goes.**

| Option | Verdict |
|---|---|
| Key in clear in the connector config | **No.** Stored in clear in the `connect-configs` topic and returned by `GET /connectors/{name}/config`. |
| Key in the worker config as default `value.converter` | **No.** Every connector on the cluster would use it. |
| Secret mounted into the worker, referenced through a `ConfigProvider` (`${file:...}`, Strimzi's `${secrets:...}`) | **Yes**, on a Connect cluster that belongs to the key owner. The config topic and REST API only show the reference. |

A `ConfigProvider` keeps the key out of Connect's storage, but not away from other tenants. On a **shared**
Connect cluster, anyone allowed to create connectors can read the key: a `FileStreamSource` pointed at the
secret file, or an SMT whose `static.value` is the `${file:...}` reference. `allowed.paths` limits which files
the provider serves, not which connector asks. [`examples/connect`](examples/connect) demonstrates both.

So a Connect cluster that decrypts must be inside the key owner's trust boundary. On shared clusters, move
encrypted topics as opaque bytes (`ByteArrayConverter`), which keeps the encryption end to end.

## Configuration reference

| Key | Default | Meaning |
|---|---|---|
| `payload.encryption.inner.serializer` | required | Class of the wrapped serializer |
| `payload.encryption.inner.deserializer` | required | Class of the wrapped deserializer |
| `payload.encryption.inner.serde` | required for no-arg `EncryptedSerde` | Class of the wrapped serde |
| `payload.encryption.inner.converter` | required for `EncryptedConverter` | Class of the wrapped Connect converter |
| `payload.encryption.key.provider.class` | `StaticKeyProvider` | Pluggable key source |
| `payload.encryption.static.keys` | | Inline keys `id:BASE64,id:BASE64` (prefer the file) |
| `payload.encryption.static.keys.file` | | File with one `id:BASE64` per line, `#` comments |
| `payload.encryption.static.active.key.id` | the only key | Key used for new records |
| `payload.encryption.cleartext.schema.id` | `true` | Keep the Confluent prefix (`0x00` + schema id) in clear, encrypt the body. Set `false` unless the inner serializer uses Schema Registry ([why](#schema-registry-replication-and-the-schema-id)) |
| `payload.encryption.bind.topic` | `false` | Authenticate the topic name, so ciphertext copied to another topic fails to decrypt |
| `payload.encryption.allow.plaintext` | `false` | Consumer passes unencrypted records through, for migrating a topic only |

## Schema Registry, replication and the schema id

Confluent-compatible serializers write `0x00 | 4-byte schema id | body`. With
`payload.encryption.cleartext.schema.id=true` (the default), the 5-byte prefix stays in clear and only the body
is encrypted:

```
0x00 | schema id | envelope v1 of the body
```

* Schema-Registry-aware tools can read the schema id, and replication can **translate** it between registries
  (e.g. a MirrorSourceConnector with a schema-id-rewriting transform). The prefix is deliberately not
  authenticated, so a rewritten id still decrypts and your deserializer receives the new id. The body stays
  fully authenticated.
* Consumers need no setting; both layouts are detected.
* Trade-off: the schema id is visible and could be swapped, which makes the consumer decode with the wrong
  schema. That ends in an error or garbage, not in a plaintext leak.
* **The flag looks at the first byte, not at the serializer.** Any payload starting with `0x00` keeps its first
  5 bytes in clear. `LongSerializer`, `IntegerSerializer` and raw byte payloads often start with `0x00`. Set
  `payload.encryption.cleartext.schema.id=false` for those, or for anything not written by a Schema Registry serde.

**Topic binding and MirrorMaker 2.** With `payload.encryption.bind.topic=true`, the topic name is part of the
authenticated data. MirrorMaker 2's default replication policy renames topics (`source.payments`), so replicas
would no longer decrypt. Enable it only with `IdentityReplicationPolicy` or without replication. The flag is
recorded in each record, so consumers need no configuration.

## Cryptography and wire format

* **AES-256-GCM** with a 128-bit tag, via the JDK provider.
* **Session keys.** Each serializer instance draws a random 128-bit salt and derives
  `HKDF-SHA256(masterKey, salt, "kafka-encrypting-serde/payload/v1/" + keyId)`. The GCM nonce is a counter
  within the session, so nonces never repeat, and a long-lived key is not limited by the ~2^32 random-nonce bound
  of plain GCM. A session rolls over after 2^32 records.
* **Authenticated header.** Magic, version, flags, key id, salt and nonce are associated data: changing any byte
  fails decryption (tested byte by byte).
* **Key ids in every record**, so rotation needs no coordination on the consumer side.

```
offset  size  field
0       2     magic 0xC3 0x28   (invalid UTF-8: never collides with text or JSON)
2       1     version 0x01
3       1     flags, bit 0 = topic name authenticated
4       1     key id length n (1..64)
5       n     key id (US-ASCII, [A-Za-z0-9._-])
5+n     16    session salt
21+n    12    nonce: 4 zero bytes + 8-byte counter
33+n    ...   ciphertext || 16-byte GCM tag
```

Overhead: 49 bytes plus the key id length per record. Encrypted data does not compress, so producer
`compression.type` gains nothing on encrypted topics. The format is fully specified above, so other languages
can implement it.

## What this does not protect

* **Record keys, headers, topic names, sizes, timing.** Values only, by design.
* **Schemas.** Schema Registry stores schemas in clear: field names, not values.
* **The application itself.** The library runs inside your client and sees plaintext. That's why it's open source.
* **Lost keys.** Lost key = lost data.
* **Connect workers that decrypt.** They see plaintext and hold the key; see [Kafka Connect](#kafka-connect).

Tools that read records directly (ksqlDB, UIs, broker-side schema validation) see ciphertext. That is the point,
but plan for it.

## Examples

| Directory | Shows |
|---|---|
| [`examples/producer-consumer`](examples/producer-consumer) | Producer and consumer with Avro and Schema Registry; `RawTopicPeek` shows what the broker stores. Integration tests against a real broker and Schema Registry. |
| [`examples/streams`](examples/streams) | Kafka Streams: decrypt, process, re-encrypt. Tested with `TopologyTestDriver`, no Docker needed. |
| [`examples/connect`](examples/connect) | Kafka Connect worker with FileStreamSink/Source, the key mounted as a secret, plus the two shared-cluster leak demonstrations. |
| [`compatibility-tests`](compatibility-tests) | The library with Confluent Avro, JSON Schema, JSON and AvroConverter. |

Run them locally:

```bash
docker compose up -d                       # Kafka + Schema Registry on localhost
mvn -q install -DskipTests

cd examples/producer-consumer
mvn -q exec:java -Dexec.mainClass=org.apache.kafka.connect.converters.payloadcrypto.examples.ExampleProducer -Dexec.args=5
mvn -q exec:java -Dexec.mainClass=org.apache.kafka.connect.converters.payloadcrypto.examples.RawTopicPeek   # ciphertext
mvn -q exec:java -Dexec.mainClass=org.apache.kafka.connect.converters.payloadcrypto.examples.ExampleConsumer # plaintext

cd ../streams
mvn -q exec:java      # reads payments.encrypted, writes payments.processed.encrypted
```

The examples use [`examples/producer-consumer/keys/demo.keys`](examples/producer-consumer/keys/demo.keys), a
**public demo key**. Never use it for real data.

## Building and releasing

```bash
mvn -f core/pom.xml verify      # the library alone: needs only Maven Central, no Docker
mvn verify                      # everything, including integration tests (Docker)
mvn -f core/pom.xml verify -Dkafka.version=4.0.0   # against another kafka-clients version
```

`core/` is standalone: it has no parent POM, so it builds without the other modules, and its published POM has
no parent, no dependency management and no repositories. The enforcer plugin fails the build if a compile or
runtime dependency is ever added.

**Releasing** (maintainers): push a tag, or run the *Release* workflow from the Actions tab.

```bash
git tag v0.1.0 && git push origin v0.1.0
```

The [release workflow](.github/workflows/release.yml) builds and tests `core/` with the version from the tag
and creates a GitHub Release with the jar, sources, javadoc, Connect plugin zip and checksums. The POM in Git
stays at `-SNAPSHOT`.

## Security

Please report vulnerabilities privately; see [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
