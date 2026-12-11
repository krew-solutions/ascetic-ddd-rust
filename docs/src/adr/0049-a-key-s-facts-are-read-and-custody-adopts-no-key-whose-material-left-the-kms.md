# ADR-0049: A key's facts are read, and custody adopts no key whose material left the KMS

## Status

Proposed and built (2026-12-01), in one slice of `crates/kms` and one line of `crates/dek`. Decided under the
library's gate by the host's round (the host's ADR-0114): a blind solver; the host's main position and its audit
service owner's; a discriminator; then the roles Security, Evolution and Verifiability. The round measured Vault
1.11.0, Vault 1.21.4 and OpenBao 2.7.2. This ADR closes ADR-0048 § Owed, row 1.

## Context

A host holds that a tenant's key material never leaves its KMS. Transit lets material leave or arrive several ways:
- a key made, or configured later, `exportable` or `allow_plaintext_backup`. Both flags only go from false to true;
- `export`, `backup` and `byok-export`, each of which needs those flags;
- `import` and `import_version`, `restore`, and OpenBao's `derive-key`.

The host's KMS policies now pin what a service may send. A host also needs to see, and this library to report:
- what an operator, an earlier version, or a customer's own KMS administrator did to a key;
- whether a key its custody is to adopt is one whose material is or was outside.

What this library had:
- **Custody's adoption looked at two options only.** `create_named` held an existing key to its `type` and `derived`
  and nothing else.
- **First use reads nothing.** `ensure_key` and `ensure_named` make a key on first use without reading the answer.
- **The audit service checked by itself.** It read two flags with a raw HTTP call and a static token, outside the
  library. Under ADR-0048 a service has no raw token.

What was measured, alike on both products unless noted:
- **The read tells.**
  - A key's read carries `exportable`, `allow_plaintext_backup` and `imported_key`. Vault 1.10.11 lacks
    `imported_key`; Vault 1.11.0 has it.
  - `restore` leaves `restore_info`, even from an archive edited to clean flags with `backup_info` removed.
  - A backup leaves `backup_info` on its source.
  - `import`, and OpenBao's `derive-key`, set `imported_key: true`.
- **The create does not.** `POST keys/{name}` on an existing key changes nothing. Vault 1.11.0 answers it `204` with
  no body. Vault 1.21.4 and OpenBao 2.7.2 answer with the key's description.
- **A token's read names its policies.** A login's token reports its `policies` and, for a policy attached through
  an identity group, `identity_policies`. Such a policy grants: it outranks a host's own on a path it names exactly.

## Decision

1. **`KeyFactsService`, a port of its own.** It is a read and makes no key. It needs `read` on the key alone.
   - It takes the tenant and a `KeyKind`: the KEK, the signing key of an algorithm, or the MAC key for a purpose.
     The naming of keys stays private.
   - It answers `KeyFacts`: the latest version, and a `Material`.
     - `Kms(KmsFacts)` holds `exportable`, `allow_plaintext_backup`, `imported`, `restored` and `backed_up`, with
       `extractable()` and `made_in_the_kms()`.
     - `Process` stands for the in-memory and PostgreSQL adapters, whose material is unwrapped in the process at
       every use.
   - It reports facts, never a verdict. An imported key is a BYOK host's expectation and another host's alarm.
   - A read missing `exportable`, `allow_plaintext_backup` or `imported_key` is `Error::Malformed`, never "not
     extractable".
   - A port of its own because hosts hold test doubles of the existing ports, which a new method would break.
2. **Custody's adoption judges from a read.** `create_named` always reads the key after its create, because Vault
   1.11 answers a create with nothing. It refuses with `Error::NotAdoptable { tenant_id, facts }` a key that is:
   - extractable;
   - restored;
   - imported, unless the service was built `admit_imported_keys()`.

   The refusal is of class `Refused`. `dek` names its cause `kms.not_adoptable`, so that a host never reads it as a
   moment's failure. The in-memory adapter refuses the same way when a test plants the facts.
3. **No verdict at use.** `ensure_*` and the use ports read nothing new. Refusing at use would hand every
   operation's availability to an operator's flag; a host that needs to judge reads the facts.
4. **This library never sends either flag.** What it sends on a key's paths is a table the host's policies pin:
   - `keys/{n}`: `type`, `derived`, `key_size`, `auto_rotate_period`;
   - `keys/{n}/config`: `auto_rotate_period`, `min_decryption_version`, `min_encryption_version`,
     `deletion_allowed`;
   - `keys/{n}/rotate`: nothing.
5. **A landed login tells the policies its token carries.** `LoginObserver::policies(&PoliciesTold)` reports
   `policies` and `identity_policies`, read from the landing's own `lookup-self`. A host compares them with what it
   declares, as a metric and never a refusal.

## Consequences

- **A key planted extractable, restored or imported is never adopted.** Before, it was adopted silently when its
  type and `derived` matched. Its remedy is a fresh key under another name, which is the host's design to make.
- **Custody makes one more request per adoption,** the read. Custody acts at onboarding and on rotations, not per
  message.
- **A host learns what a key's material is,** without a raw token, under the one credential.
- **A key on a Vault below 1.11 cannot be held to the property.** Its facts are `Malformed` and its adoption is
  refused. Vault 1.10 is past its support.

## Rule of Three

1. **"BYOK makes a library verdict wrong."**
   - Answer: only a verdict on origin with no parameter. Extractability does not depend on BYOK: an imported key
     reads with both flags false (measured). The origin is judged against the builder's `admit_imported_keys()`.
   - Executor: the adoption tests, with and without it.
2. **"The create's answer is enough."**
   - Answer: Vault 1.11 answers `204` with nothing (measured).
   - Executor: the adoption test, whose create answers `204`.
3. **"A read can never witness a restore, so only an audit device can."**
   - Answer: `restore_info` is set by the server even from an edited archive (measured). A storage snapshot's
     rollback is the KMS operator's matter, outside any read: the host's ADR-0114 § Owed.
   - Executor: the facts parse test.
4. **"The in-memory and PostgreSQL adapters answering 'not extractable' would be false."**
   - Answer: they answer `Material::Process`, a third value. A host refuses it where it requires the KMS.
   - Executor: the in-memory test.

## Executors

| Decision | Executor | Red under |
|---|---|---|
| 1 | `vault_mapping::the_facts_of_a_key_are_read_as_the_kms_tells_them`: each kind's name, a restored and an imported key, a Vault 1.10 read `Malformed`, a missing key the kind's refusal | a fact read as false when absent; another name |
| 2 | `vault_mapping::custody_adopts_no_key_whose_material_left_the_kms`: four planted facts each refused with its facts, its class `Refused`; `admit_imported_keys()` adopts the imported one only; a create answered `204` judged by the read | the comparison dropped; the read skipped |
| 2, the in-memory adapter | `in_memory_keys::the_facts_are_the_process_s_until_a_test_plants_the_kms_s` | the plant ignored; adoption not refused |
| 2, `dek` | `stage.rs`'s cause table: `NotAdoptable` is `kms.not_adoptable` | the arm removed |
| 4 | `vault_requests::no_request_of_the_library_carries_a_flag_or_a_parameter_beyond_the_table`: every custody operation and a first use, each body held to the table, every path of the table asked | a flag sent; a parameter beyond the table; a path outside it |
| 5 | `vault_login::a_landed_token_tells_the_policies_it_carries` | the report dropped |

## For the consumer

- Read `KeyFactsService::key_facts` where a requirement asks to prove a key's material stayed in the KMS. Judge the
  facts in the host: `Material::Process` outside tests, `extractable()`, and `imported` or `restored` against what
  the host admits.
- Map `Error::NotAdoptable` as permanent, with a code of its own. It is no outage.
- Build custody `admit_imported_keys()` only on a host that admits a tenant's own key.
- Compare `PoliciesTold` with the policies the host declares, and alert on the rest.

## Owed

| What | Trigger | Executor when built |
|---|---|---|
| Evidence of whose material an imported key is (a registered public key, a challenge), and a key epoch in a key's name so that a refused key can be replaced | the host's BYOK | a custody test planting a foreign imported key |
| What `KeyFacts` answers for Vault Enterprise's managed (HSM) keys | the first deployment on Vault Enterprise | a live read on that product |

## References

- ADR-0020 (custody), ADR-0039 (dek's pacing), ADR-0040, ADR-0046, ADR-0048; the host's ADR-0114.

## Change Log

- **2026-12-12:** § Owed row 3, the live planting test, closed by ADR-0050 (`tests/vault_facts_live.rs`, both products).
  Decision 1 is revised by ADR-0050 for a key's form: a read refuses a key of another form than its kind asks, carrying
  what it found; the material it reports stays a fact, never a verdict.

- **2026-12-01:** proposed and built.
