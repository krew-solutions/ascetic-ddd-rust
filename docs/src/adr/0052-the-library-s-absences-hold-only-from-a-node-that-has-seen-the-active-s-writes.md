# ADR-0052: The library's absences hold only from a node that has seen the active's writes

## Status

Proposed and built (2026-12-12), in `crates/kms`, its tests and the library's ADRs; merged to `main` after ADR-0051
on the owner's word (2026-12-13). Decided by the host's round (the host's task `t-kms-dek-debts-close`, step 15): a
blind solver, the host's main position, a discriminator, the roles Distributed Systems, Operability and Verifiability,
and a measurement on OpenBao 2.7.2. It restates ADR-0039 decision 8's premise and revises ADR-0048 § Owed.

## Context

- **The library concludes absences.** `Gone` at both ends of the stage, `NoKeyOfVersion`, `delete_named`'s
  "absent, so done", `create_named`'s "vanished" and ADR-0048 decision 5's `Forbidden` each read the KMS once more
  and believe the answer.
- **ADR-0039 decision 8 rested that belief on Vault Community**, whose standbys forward (measured 2026-11-16), and
  named Vault Enterprise's performance standbys as the exception.
- **OpenBao, the host's default KMS, serves reads on its standbys by default since 2.5** (`disable_standby_reads =
  false`; its changelog, GH-1986: "eventually consistent"). A standby answers from its own state, with no signal:
  no `412`, no `429`. A Transit write that finds no key answers "not found" before any storage write, so it is
  answered by the standby too.
- **Measured 2026-12-12** (three Raft nodes, OpenBao 2.7.2, the leader's write then, at once, the deciding request
  through a standby, 200 trials each, redirects not followed): with standby reads on, a fresh key was read as
  missing 5 times, and a key's config and deletion through a standby were answered "not found" 200 times while the
  key lived on the leader; with `disable_standby_reads = true`, none. A rotation then a decrypt, a revoked token and
  a deleted key answered correctly both ways in these trials (no lag was induced).
- **Vault Enterprise answers `412` without any client header** since 1.10 (server-side consistent tokens), on a
  performance standby that has not seen a token's write.
- **A standby that cannot forward answers `307`.** The host's client follows no redirect (it pins its trust and
  carries a token); the library read an operation's `307` as `Moment`, spending an inbox attempt per row.
- **Every request of the library goes through a client the host builds**: the login's `Presented` client, the
  credential's transport for the landing lookup, `lookup-self`, `revoke-self` and every Transit operation. A client
  identity at the KMS's listener and a namespace header are therefore the host's.

## Decision

1. **The precondition.** The library's absences hold only from a node that has seen the active node's writes -
   modulo Raft's leader lease (a paused leader's requests in flight). ADR-0039 decision 8 states it, the products
   and versions that meet it, and how: Vault Community (measured 1.21); OpenBao with `disable_standby_reads = true`
   (measured 2.7.2); Vault Enterprise without performance standbys the services can reach. The host holds it where
   the KMS is configured; the library does not make its reads consistent, since the reader is never the writer (a
   custody makes a key, another service seals under it) and `X-Vault-Inconsistent` without an index is served
   locally.
2. **A `307` of an operation is `Unavailable`**: a standby that cannot forward, the seconds of an election. A
   `302` or a `308` stays `Moment` - a proxy's answer, not a standby's. The login reads every `3xx` as
   `LoginFailure::Unavailable` already: a login's redirect is never the request's fault.
3. **ADR-0048 § Owed revised.** The `412` row and the headers fold into one row, "a KMS whose answering nodes do not
   all forward" - a read confirming an absence by the writer's index, headers on `VaultResponse`, the landing
   lookup retried on a `412` rather than its token revoked - triggered by a customer's KMS that cannot meet the
   precondition. The client certificate and namespace rows are withdrawn to the host. The revocation's lag row is
   withdrawn: the pin is the decision, the host's HA leg its executor.
4. **The library's CI matrix runs OpenBao 2.7.3** (GHSA-h8fh-pmch-cjww on the forwarding paths, GHSA-fgmw-h9wp-wc7g
   on auth mount aliases).

## Consequences

- A host on OpenBao in high availability must pin `disable_standby_reads = true`; without it the stage parks a
  fresh Tenant's first messages as shredded and a shredding can report done while the key lives. The host's gate
  holds the text and its witness the running value.
- A persistent `307` (a node whose forwarding never establishes) holds rows instead of parking them after their
  attempts: paged by the host's stall alerts, and bounded only once the host's transport replaces a connection that
  answers "not this node" (owed by the host with its HA chart).
- `delete_named` keeps reading first: a "write decides" rule would cure nothing on a read-enabled standby, whose
  write answers "not found" locally.

## Rule of Three

1. **"OpenBao's standby reads leave Transit alone."** Refuted by the measurement: 5 of 200 fresh keys read as
   missing through a standby.
2. **"Readiness routing keeps the services off standbys."** Only new connections: pooled connections stay on a
   demoted node (the host's round, Distributed Systems). The pin is the decision; routing is defence in depth.
3. **"A `307` as `Unavailable` hides a misconfigured cluster for ever."** It holds and pages; parking would have
   lost the rows to a misconfiguration. The host's transport bounds it (owed with the HA chart).

## Executors

| Decision | Executor | Red under |
|---|---|---|
| 2 | `error::tests::the_class_of_vault_s_answers`: `307` `Unavailable`, `302` and `308` `Moment` | the arm without `307`; `300..=399` in the arm (both killed, 2026-12-12) |
| 1 | the host's: its chart gate on the pin's text in both its KMS configurations, its witness of `disable_standby_reads` in the running configuration, and the measurement `openbao-measurements-2026-12-12` (the host's plan repository), both arms | the pin removed, moved into a block, misspelled or `false` |
| 4 | the CI matrix | - |

## For the consumer

Pin `disable_standby_reads = true` in every OpenBao configuration with more than one node, at top level; require
of a customer's Vault Enterprise that its performance standbys be out of the services' reach; witness the running
value. Build the connection's replacement after a "not this node" answer with the HA chart.

## Owed

The library's row in ADR-0048 § Owed, "a KMS whose answering nodes do not all forward", with its trigger and its
three executors.

## References

ADR-0039 decision 8; ADR-0048 decision 5 and § Owed; OpenBao `CHANGELOG.md` § 2.5.0 (GH-1986), § 2.7.3; OpenBao
v2.7.2 `internal/http/logical.go`, `internal/vault/request_handling.go`, `internal/http/handler.go`; Vault's
`docs/enterprise/consistency`.

## Change Log

- **2026-12-12:** proposed and built.
