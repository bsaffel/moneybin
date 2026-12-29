# ADR-018: One way to hold the database key

## Status

accepted, 2026-12-29

Replaces the passphrase mode, its key derivation, and the `db lock` and
`db unlock` commands in [ADR-009](009-encryption-key-management.md). The rest of
ADR-009 stands: AES-256-GCM, a random key, the keychain-then-environment lookup,
and rotation by full copy.

## Context

ADR-009 offered two modes. The default stored a random key in the OS keychain.
Passphrase mode derived the key with Argon2id, and then stored the derived key
in the same keychain.

So the passphrase was asked for only at creation and after an explicit
`db lock`. The rest of the time, anyone in the logged-in session could open the
data without it, exactly as in the default mode. A user who picked passphrase
mode for a shared computer did not get what the name promised.

`db lock` deleted the keychain entry. In the default mode that entry could be
the only copy of the key. After a key rotation, `db unlock` derived the old key,
failed, and deleted the working one.

## Decision

Every profile has one random 256-bit key, held in the OS keychain, or in the
profile's environment variable where there is no keychain. MoneyBin has no
passphrase and no lock of its own. The computer's login, screen lock and disk
encryption protect an open session.

`db restore` accepts a backup made under another key. It asks for that key at a
hidden prompt and re-encrypts the restored data under the profile's current key.
That covers data whose key is not in the keychain, given a saved copy of the
key.

## Alternatives rejected

- **Keep passphrase mode and document the limit.** The option would still
  suggest protection it does not give, and the two modes doubled the key
  handling, the tests and the instructions.
- **Ask for the passphrase every time and never store the key.** This would keep
  the promise, but scheduled syncs, background refreshes and AI apps run with
  nobody there to type it.

## Consequences

- A person who shares a computer needs a separate OS account for each user.
- A profile created with a passphrase keeps opening, because its derived key is
  already in the keychain. One that was locked must be unlocked before the
  upgrade. The passphrase can no longer rebuild that key, so save
  it with `db key show`. Without a saved copy, a lost keychain entry means lost
  data.
- MoneyBin no longer depends on `argon2-cffi`.
- An older `config.yaml` may still say `database.encryption_key_mode`. MoneyBin
  ignores it.
- A real passphrase lock can be added later, under its own decision, if one that
  works with unattended runs is designed.
