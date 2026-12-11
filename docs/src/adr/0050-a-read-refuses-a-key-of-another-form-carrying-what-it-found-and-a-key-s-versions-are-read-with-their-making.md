# ADR-0050: A read refuses a key of another form, carrying what it found; and a key's versions are read with their making

## Status

Proposed and built (2026-12-12), in `crates/kms` and the tests of `crates/dek`. Decided under the library's gate by the host's round (the host's task
`t-kms-dek-debts-close`, step 4): a blind solver; the host's main position; a discriminator; then the roles Software
Design, Evolution, Security and Verifiability. Measured on OpenBao 2.7.2, Vault 1.21.4 and Vault 1.11.0. It revises
ADR-0049 decision 1 ("reports facts, never a verdict") for the key's form, and ADR-0020's `Conflict`, which was
custody's creation's alone. It closes ADR-0049 § Owed row 3 (the live planting test) and ADR-0039 § Owed 2.

## Context

A tenant's key lives under a name this library derives from the tenant and the key's kind: a KEK per service mount,
derived or not; a signing key per algorithm; a MAC key per purpose. What a host had:

- **Custody's creation compares the key it finds.** `create_named` refuses a key of another type or derivation than
  asked, as `Conflict`. It reads an absent `type` as empty and an absent `derived` as false.
- **The services stop making keys.** The host moves every tenant key's creation to one custodian; the other services
  use keys with `managed_keys()` and lose `create`. The creation's comparison no longer runs on their path.
- **The facts' read names neither.** `key_facts` answers the latest version and the `Material`, nothing of the key's
  form. So a key replaced under its name by one of another type or derivation is seen by nothing.
- **The custodian cannot see when a version was made.** The KMS rotates on its own schedule; the custody port can
  retire versions below a bound (`retire_kek_versions_before`) but nothing tells which versions are old enough.
- **`Conflict`'s words name the key**, and with it the tenant, against ADR-0046; so do three `Malformed` texts and
  `tenant_part`.

What was measured, alike on the three products unless noted:

- **A key's read names `type` and `derived`** for every key each product makes (aes256-gcm96 derived and plain,
  ecdsa-p256, ed25519, hmac; Vault 1.11.0 has no `hmac` type).
- **The read lists the versions it serves with their making**: a symmetric key's `keys` is `{version: unix
  seconds}` from `min_decryption_version` to the latest; an asymmetric key's entry is an object carrying
  `creation_time`.
- **A context sent to a plain key is ignored**: `datakey` and `decrypt` serve, with no error. A KEK replaced at a
  derived name by a plain one loses the binding of its wraps to their context silently.
- **`hmac/{name}` serves a key of any type.** A MAC key replaced by another type goes on MACing.
- **No policy pin forces a derived key.** `allowed_parameters` admits a request that leaves `derived` out (a plain
  key is made); `required_parameters` is demanded of a read too. A token with `create` can always make a plain key.

## Decision

1. **A read holds the key to its kind, and refuses another form with every fact it found.**
   - `Error::Conflict` becomes `{ tenant_id, found: KeyForm, asked: KeyForm, material: Option<Material> }`,
     `#[non_exhaustive]`, built by `Error::conflict(..)`. `material` is the read's own, `None` only where the read
     lacks a flag (Vault below 1.11). A host judges the material as it judges `NotAdoptable`'s.
   - `KeyForm` is the type as the KMS names it and `derived`; `#[non_exhaustive]`, built by `KeyForm::new`.
   - `key_facts` checks the form before it answers; `create_named` the same, with one private pair of functions, so
     both paths answer the same key alike. A key of the asked form whose material left the KMS stays `NotAdoptable`.
   - This revises ADR-0049 decision 1 for the form alone: no host admits an AES key at a signing key's name, and the
     variance between hosts that exists is already a parameter — the service's `with_key_type` and its KEKs'
     derivation (decision 2).
   - A form this library does not make (a Vault Enterprise managed or HSM key) is `Conflict` until a builder admits
     it, as `admit_imported_keys()` admits an imported key.
2. **A KEK's derivation is the instance's.** `with_derived_keks(bool)` beside `with_key_type`; a context implies
   derived, and an instance with a context refuses `false`: it can only use a derived key. A read holds a KEK to the
   declared or implied derivation, plain where neither. `create_kek` refuses a `KekOptions.derived` contradicting a
   declared or implied derivation before any request; an instance that declares nothing and serves no context takes
   the options' word, as custody's port always did — so a host's test stand-ins of custody keep working, and a
   custodian that also reads (its sweep) declares. `KeyKind` stays an identity of which key, not of what is expected
   of it.
3. **A key's versions are a read of their own:** `KeyVersionsService::key_versions(session, tenant, kind)`, a port
   beside `KeyFactsService` for the same reason ADR-0049 gave (hosts' doubles of the existing ports), keyed by
   `KeyKind`, holding the form as `key_facts` does, needing `read` alone. It answers `KeyVersions`: the versions served,
   each with its making. An absent, zero or malformed time, or an absent floor, is `Malformed`.
   - Vault: a KEK's and a MAC key's versions (`keys.{n}` in Unix seconds). A signing key's entries are objects
     whose `creation_time` is RFC 3339 text; they are `Unsupported` until a signing key is first retired by age
     (§ Owed). PostgreSQL: every kind, from its rows. The in-memory adapter keeps no making: it does not implement
     the port, which a host doubles as it doubles any port.
   - `KeyVersions::oldest_kept(cutoff)` is the bound a retirement takes: the greatest version made at or before the
     cutoff, when above the oldest — every version below it had a successor by then. `new` sorts, refuses duplicate
     versions, and reads times out of order by their running maximum (it never retires earlier than the recorded
     successors allow), reporting `ordered()` for the host to count. Retirement trusts the KMS's clock.
   - The PostgreSQL adapter records a version's making with `clock_timestamp()` under the tenant's lock, so its times
     never decrease with the version.
4. **No text this library builds names a tenant or a key**: `Conflict`'s, every `Malformed`'s, `tenant_part`'s.
5. **An absent floor is `Malformed`** in `retire_named` too, and nothing is written: a floor read as 1 would lower it.

## Consequences

- A key replaced under its name by one of another form is refused by every reader, with what it found; the host pages
  by the material when it left the KMS, and by the form otherwise.
- A key replaced by one of the same form is unseen by a read, and visible to a host that remembers the oldest version's
  making and the latest version: owed to the key epoch (ADR-0049 § Owed row 1).
- **Breaking, at 0.x:** `Error::Conflict`'s shape, `KeyKind` unchanged, the PostgreSQL `kms_keys` insert. The host's
  sites: one test building `Conflict`, and the readers mapping it.

## Rule of Three

1. **"A reader states the wrong derivation."** Answer: the derivation is the instance's, declared once beside its type;
   an instance with a context cannot declare plain. Executor: the custodian's configuration test (no context, derived
   declared) reading a derived key `Ok` and a plain one `Conflict`.
2. **"The refusal hides the material."** Answer: it carries it. Executor: a key of another form that is also
   exportable answers `Conflict` with the material.
3. **"Times out of order stall retirement for good."** Answer: the running maximum keeps it live and never earlier; the
   host counts `ordered()`. Executor: the property test over shuffled, tied and decreasing times against a domain oracle.

## Executors

| Decision | Executor | Red under |
|---|---|---|
| 1 | `vault_mapping`: each kind against another form, a KEK both derivation ways; a key of another form and exportable on both paths answers `Conflict` with the material; without `imported_key`, `material: None` | `held_to` dropped; material `None` or `made_here()`; the paths' order differing |
| 1 | `in_memory_keys`: `plant_another_form` makes `key_facts` and `create_*` answer `Conflict`, built through the public constructors | the plant ignored; a constructor private |
| 2 | `vault_mapping`: an instance without a context declared derived reads a derived key `Ok`, a plain `Conflict`; `create_kek(derived: false)` on a derived instance refused with no request | the derivation taken from the context; the guard removed |
| 3 | `vault_mapping`: floor 2 of 3, an entry below the floor not listed; an absent, zero or object time `Malformed`; `vault_requests`: `key_facts` and `key_versions` ask `GET keys/{n}` alone | absence read as the epoch; a retired version listed; a write added |
| 3 | `domain` property test: times as running sums of deltas 0..=2, cutoffs at a version's time ±1, one-version sets, shuffled and duplicate input, against an oracle stated as safety, maximality and none | `<` for `<=`; the bound ±1; ties refused; no sort |
| 3 | PostgreSQL: a transaction begun before a concurrent rotation committed rotates after it; the times ascend | `DEFAULT CURRENT_TIMESTAMP` restored |
| 4 | `vault_mapping` drives every site with a marked tenant; a test over the adapter's source refuses an error built interpolating `{name}` or `{tenant_id}` | the name put back at any site |
| 5 | a scripted read without the floor: `Malformed`, no `config` POST | `unwrap_or(1)` restored |
| ADR-0049 Owed 3 | `tests/vault_facts_live.rs`, both products: keys planted exportable, with a plaintext backup, restored from an edited archive, imported through `wrapping_key`; a key of another form; the versions after two rotations and a retirement; a key deleted and made again with the same form (`latest_version` fell, the oldest time moved) | a product no longer setting `restore_info`, `imported_key` or `exportable` through `config`; a product changing `keys`' form |
| ADR-0039 Owed 2 | `dek/tests/draws.rs`: an unseeded stage, 256 tenants, the held keys falling in each of four steps of the jitter; the landing item closed by the three existing tests, each named mutant run once against them | `random` fixed in `land_flight`; the counter not advancing; the jitter of the lifetime |

## For the consumer

- Map `Conflict` as permanent and judge its `material` first, as `NotAdoptable`'s; page by the form otherwise.
- Declare `with_derived_keks(true)` on a custodian's instance built without a context.
- Retire with `key_versions(..)?.oldest_kept(cutoff)` as `retire_kek_versions_before`'s argument; count `!ordered()`.

## Owed

| What | Trigger | Executor when built |
|---|---|---|
| A builder admitting a form this library does not make (managed, HSM keys) | the host's first Vault Enterprise deployment | a live read of such a key's `type` and `derived` |
| The key epoch, which sees a key replaced by one of the same form | the host's BYOK | ADR-0049 § Owed row 1's |
| MAC custody below Vault 1.12 (no `hmac` type) | a host on Vault 1.11 | — (recorded: unsupported) |
| A signing key's versions on Vault: `keys.{n}.creation_time`, RFC 3339 text, read | the first retirement of a signing key by age | a scripted read and the live versions' test over a signing key |

## References

ADR-0016, ADR-0017, ADR-0020, ADR-0039, ADR-0046, ADR-0049; the host's ADR-0071, ADR-0108, ADR-0114.

## Change Log

- **2026-12-12:** proposed and built. Verified on the host's load server (toolchain 1.100.0): clippy with warnings
  denied and rustfmt over `kms` and `dek`; `make test` and `make host-features`; every PostgreSQL test file but one on
  PostgreSQL 18 (`inbox/tests/intake.rs`'s `a_dispatch_function_not_as_the_library_made_it_is_refused_at_migrate`
  fails there under a superuser on an unchanged crate — this repository's CI runs it green at the base); `make
  test-vault` on OpenBao 2.7.2 and on Vault 1.21.4, the four live facts' tests included. Mutants, each run once and
  each killed by a test's failure: the read holding no form; the refusal carrying no material; the derivation taken
  from the context; a making of zero admitted; an absent floor read as 1; the bound at `<` for `<=`, at +1 and at -1;
  ties refused; no sort; PostgreSQL's making at the transaction's start; a key named in a text; the in-memory plant
  ignored; no jitter drawn; the jitter of the lifetime; one stage for every channel. Measured while building it: a
  key's end is its draw's start plus its lifetime less a part of the jitter, and sixteen draws fly at once, so keys
  sealed together end over the jitter and the draws' own span; the jitter's test is bound relative to that span.
