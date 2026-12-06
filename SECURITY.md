# Security policy

This is a cryptographic library. Please report vulnerabilities **privately**, not as public issues:
use GitHub's [private vulnerability reporting](https://github.com/tomasselnekovic/kafka-encrypting-serde/security/advisories/new).

Useful in a report: affected version, a description of the issue, and a reproduction or proof of concept.
You will get an answer within a few days; fixes are released as soon as they are ready, with a GitHub
security advisory.

## Supported versions

Only the latest release receives security fixes.

## Scope

In scope: the encryption format and its implementation (`PayloadCipher`, key derivation, key handling in
`StaticKeyProvider`), and the wrappers (`EncryptingSerializer`, `DecryptingDeserializer`, `EncryptedSerde`,
`EncryptedConverter`).

Out of scope, by design (see "What this does not protect" in the README): record keys, headers, topic names,
record sizes and timing; key management outside the library; Kafka Connect workers that hold keys.

## Design summary for reviewers

* AES-256-GCM (JDK provider), 128-bit tag.
* Per-serializer session key: `HKDF-SHA256(masterKey, random 128-bit salt, "kafka-encrypting-serde/payload/v1/" + keyId)`.
* Nonce: 4 zero bytes + 8-byte per-session counter; session rollover after 2^32 records.
* Associated data: the whole record header (magic, version, flags, key id, salt, nonce) and, optionally,
  the topic name.
* With `cleartext.schema.id`, the 5-byte Confluent prefix is intentionally neither encrypted nor
  authenticated, so replication can rewrite schema ids.
