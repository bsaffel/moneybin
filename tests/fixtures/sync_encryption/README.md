# Synthetic sync-encryption v1 wire fixtures

Byte-identical client/broker fixtures freeze strict broker envelopes, native
provider extensions, limits and safe errors. All identifiers/records are
synthetic. Delivery ciphertext markers are shape examples, not valid age files.
The recipient is the public [upstream age example](https://github.com/FiloSottile/age#readme);
its corresponding private key is absent. The backup plaintext uses an
intentionally invalid synthetic age private-key checksum to exercise string
shape; no usable operational age private key or real recovery secret is present.
Never use these fixtures as operational credentials or delivery data.

`recovery-format.json` freezes MBKR-v1's header, nonce/tag sizes, total 64 KiB
and 65,503-byte plaintext caps. `recovery-byte-vectors.json` contains deterministic
AES-256-GCM envelope/AAD bytes under explicitly public test keys and nonces.
Unicode/escaping vectors include composed/decomposed characters, a supplementary
character, quotes, backslashes and controls. They establish byte serialization
and primitive interoperability only; the intentionally invalid recovered age
key must fail a real recovery implementation. `recovery-secret-vectors.json`
freezes exact canonical 43-character unpadded ASCII base64url and refusals.
These local test inputs never enter a production secret flow.

`recovery.schema.json` describes local independent expected context and AAD/
secret shape; it adds no delivery API fields. Expected origin and verified
identity come from trusted configuration/authentication; generation, recipient
and digest come from the authenticated active registration (or locally proposed
immutable staged tuple). Decrypted backup fields cannot certify themselves.
Runtime must verify exact binary digest, fixed AAD, authenticated decryption,
strict UTF-8 JSON with duplicate/unknown/nonstandard-constant refusal, every
binding, maintained age parsing and derived recipient equality before key storage.

Schemas use JSON Schema draft 2020-12 with enabled format checking. Backup HTTP
carrier stays canonical standard padded base64, distinct from the secret's
base64url format; validate encoded size before allocation and decoded size
before crypto. JSON shape tests cannot establish nonce freshness, secret custody,
immutable ciphertext retry, runtime ownership, CAS, receipts, expiry, host memory
behavior or anti-rollback. Receipt windows freeze retention, not implementation.

`sha256.json` inventories exact JSON fixture bytes. Compare inventories across
repositories and run each inventory check. Tests generate large boundaries in
memory; `boundaries.json` records inclusive maxima/minima and first refusals.
`native-age-profile.json` freezes binary age v1, 4,096-byte full header, at most
32 stanzas, exactly one X25519 and optional `*-grease` stanzas. It refuses
armor/scrypt/SSH/plugin/unknown tags. Runtime must preflight before the binding;
the maintained library retains all crypto parsing/authentication. Existing
generation, outcome, receipt and delivery envelope suites remain unchanged.
