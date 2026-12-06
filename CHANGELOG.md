# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed
- Java packages, the automatic module name and the Maven group moved to
  `org.apache.kafka.connect.converters.payloadcrypto`. Update dependencies, imports, configured class names
  and custom key providers. The encrypted record format is unchanged.
- Example Avro schema namespaces changed; existing example data and registered schemas may need migration.

## [0.1.0]

First public release.

### Added
- `EncryptingSerializer`, `DecryptingDeserializer` and `EncryptedSerde`: wrap any Kafka serializer,
  deserializer or serde and encrypt the record value with AES-256-GCM.
- `EncryptedConverter`: the same for Kafka Connect converters; Connect plugin zip in every release.
- `StaticKeyProvider` (keys from a file or inline) and the `KeyProvider` interface for other key sources.
- Key rotation through key ids carried in every record.
- Optional cleartext Confluent schema-id prefix, so replication can translate schema ids.
- Optional topic binding.
- `GenerateKey` tool.
- No runtime dependencies; Java 8 bytecode; kafka-clients 2.1+, Kafka Connect 2.4+.
