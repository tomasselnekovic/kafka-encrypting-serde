# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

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
