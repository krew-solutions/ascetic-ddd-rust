# ADR-0048: A credential logs in to the KMS, and an operation runs under one of its tokens

## Status

Proposed and built (2026-12-01), in one slice:
- **`crates/kms`:**
  - the Vault adapter speaks under a `Credential`, and an operation sends every call of its own under one
    token;
  - a `403` is read first by the token's own `lookup-self`;
  - a credential that logs in itself, under the feature `login`;
  - `Error::Unauthenticated` and `LoginFailure`.
- **`crates/dek`:** at the opening end, a policy's refusal holds the row instead of parking it for good.
- **CI:** a job runs `make test-vault` on an OpenBao and a Vault dev server.

Decided under the library's gate, in two rounds on the host's problem:
- **The first round** fixed what a service process does: it logs in itself and keeps its token alive. It ran
  a blind solver, the main position and a discriminator, then five roles.
- **The second round** shaped this library's API for it. A blind solver, the main position and a discriminator
  wrote a synthesis, which five roles then tried to refute: Security, Distributed Systems, Verifiability,
  Evolution and Operability.

Each accepted finding has its executor below.

## Context

`VaultTransitService` held a `token: String`, fixed when it was built, and sent it as `X-Vault-Token` on every
call through the session's client. The host's services read that token from their environment, and nothing
renewed it:
- a token made without a TTL dies at the system's default maximum, 32 days, and every operation of the service
  dies with it;
- a token made long-lived is a static secret in every process's environment, alive as long as anyone keeps it.

The host runs on managed Kubernetes in the cloud, on k3s and customers' clusters on-prem, and on single hosts.
Its KMS product is OpenBao by default, with Vault Enterprise as the variant. Only auth methods both ship in
their core may be used: AppRole, JWT (which also takes a Kubernetes service account's token), Kubernetes and
Cert.

**Measured on Vault 1.21.4 and OpenBao 2.7.2, identical unless named:**

| # | Case | Answer |
|---|---|---|
| M1 | A login under an absent, empty or revoked `X-Vault-Token` | `200`: a login ignores the header |
| M1 | A call under no token, an empty one, or one expired 3 s ago | `403`. Vault adds "invalid token" to its words; OpenBao does not |
| M2 | `rotate` under an unknown token, or a live one without the capability | `403`, and the key's version unchanged: a `403` is decided before the operation runs |
| M3 | A context the policy refuses, the key there or not | `403` before Transit's `400`: a `403` proves nothing of the key |
| M4 | A refused login | AppRole and JWT: `400`. Kubernetes auth with its API server unreachable: `403`, after 30 s. The status cannot tell a refusal from an issuer down |
| M5a | `lookup-self` with a `read` grant on it | live `200`; expired, revoked or unknown `403`. Without the grant, a live token gets `403` too |
| M5b | `revoke-self` granted, twice | `204`, then `403`. Not granted: `403`, and the token still encrypts |
| M5c | `POST //v1/…`, an address ending in `/` | Vault `301` to the clean path; OpenBao `404` |
| M5d | An AppRole role deleted, or its `secret_id` destroyed | the tokens it issued still serve, to their TTL. A re-created role gets a new `role_id` |
| M5e | A role's TTL above its auth mount's `max_lease_ttl` | the login's `lease_duration` is the mount's: 10 s for a role of 1 h |

## Decision

### 1. A `Credential` is the identity an adapter speaks under

- **What it is.** `Credential` is the KMS's address (normalized, without a trailing `/`, M5c), its tokens, and
  the transport its calls go out through. It is cheap to clone, and one process shares one per KMS.
- **The source is sealed.** The source of its tokens is a crate-private trait with two kinds:
  - `Credential::fixed(addr, token)`: a token given once, sent through the session's client, for tests and
    development;
  - `vault::login::start(..)`: a credential that logs in itself (decision 4).

  The rules of what a refusal means and when to log in again stay this crate's. Unsealing later is additive;
  sealing an open trait later would break its implementers.
- **`Token`** carries a generation. Its `Debug` is `Token(#7)`; it has no `Display`, and its text leaves only
  in a request.
- **`VaultTransitService::over(credential)`** builds the service. `VaultTransitService::new(addr, token)` is
  unchanged: `over(Credential::fixed(..))`.
- **A login credential carries a transport** the application builds for the KMS alone. Every call of the
  operations, `lookup-self` and `revoke-self` goes through it, wrapped by the session's `request` so that the
  session's observer still times it.
  - A session's client usually also serves other calls; reqwest's defaults keep `X-Vault-Token` across a
    redirect to another host and honour `HTTPS_PROXY`.
  - The erased transport owns the request it sends, so that the call's future borrows nothing and holds no
    lifetime a caller's `Send` would have to name.

### 2. An operation runs under one token, once more under a newer one

- **One token per operation.** Each port method takes one token and sends every call of its own under it: the
  call, the read that explains a refusal, the steps that follow. A refusal and its explanation then speak of the
  same token. A token read per call could explain a refusal under A by a read under B, and read a dead token as
  a policy's `Forbidden`.
- **A `403` the operation leaves as it came is read by the token's own `lookup-self`** (M5a), which the host's
  generator grants every service:
  - **answered** — the token is alive, and the `403` is the policy's: `Forbidden { operation }`. No login;
  - **refused** — the token is dead. The credential is told, and a newer token it gives runs the operation once
    more. Without a newer one — a fixed token, or logins held back — the result is the `403` as it came,
    `unauthorized()`;
  - **anything else** — the KMS's answer, of the moment.
- **Never a third run.** A newer token refused too is read the same way and told dead.
- **Running again is safe.** A `403` is decided before the operation runs (M2), and every step of an operation
  converges when run again: ensure-then-use, create-then-config, read-then-config-then-delete, rotate-then-read.
  A rotation run again makes one version more, which the custody port already allows ("a retried one makes one
  version more, which serves as well").
- **Inline.** The run is a macro over the method's body, inline and twice at most: no closure, so that the
  port's futures stay `Send` without naming their lifetimes.
- **`create_named` and `delete_named` leave a `403` as it came.** Both used to make any `403` `Forbidden`: a
  dead token's refusal was read as a policy's, for good.

### 3. `Error::Unauthenticated`, of the class `Unavailable`

- **The variant.** `Error::Unauthenticated { failure: LoginFailure, retry_after }` is the credential holding no
  token. It is of the class `Unavailable`, whatever its cause:
  - no key is gone and no request is at fault;
  - a login that fails now may land later;
  - a class `Refused` would park messages at both ends of the dek stage.
- **`LoginFailure`** is `#[non_exhaustive]`, its field-carrying variants too. Its cases:
  - `Refused { status }`;
  - `ProofStale { status }`;
  - `Unavailable { status }` for `412`, `429` and `5xx`;
  - `Unreachable`, `Abandoned`, `Waiting`, `Proof`, `Malformed`;
  - `LeaseTooShort { lease_seconds }`;
  - `Unverified`, `Unspawned`, `Closed`.

  `outcome()` names each, and `OUTCOMES` lists them all, so that a reader pre-renders every series.
- **`unauthorized()` is an exhaustive match.** It is true only for:
  - a `Vault { 403 }`, which after decision 2 only a dead token leaves;
  - a login the KMS refused, a proof unreadable, or a token the KMS refused its own `lookup-self`
    (`Refused`, `Proof`, `Unverified`).

  A KMS that could not answer, a stale proof or a wait that ended is not the identity's. An alert on refusals
  would otherwise blame the binding for an outage.

### 4. A credential that logs in (feature `login`)

`start(addr, proof, transport, pacing, observer)` returns a credential whose first login starts at once on the
current runtime.

**The proof.** A `Proof` presents a `Presented` anew at each login: a projected token rotates, a `secret_id`
file is rewritten.
- `Presented::approle`, `jwt`, `kubernetes` and `cert` build the login's body. Each carries the login's own
  client, which for `cert` carries the certificate, so this crate adds no TLS.
- `Presented::stale(bool)` is the application's reading of the proof's own expiry, unverified, by its clock.
  It labels the answer and never withholds the login:
  - a `4xx` to a stale proof is `ProofStale`, a delivery's fault, not the identity's;
  - a `2xx` to one is told as a clock's skew.

  A skewed node's clock must not stop the logins the KMS would accept.

**The pure core** (`login/core.rs`) holds:
- the token in service and at most one login in flight;
- a failed login's back-off;
- the superseded tokens waiting for their revocation;
- a minimum age.

Time and randomness come in, as in dek's core.
- **Renewal** comes at `started + min(renew_cap, share · lease) · g`:
  - `share` is drawn per token in [lo, hi];
  - `g` is drawn in [1 − jitter, 1].

  The jitter is applied after the cap: inside it, tokens the cap holds alike renew in lockstep, a herd for ever.
- **Expiry** is anchored at the login's start, on the monotonic clock.
- **A token found dead** is dropped at once and a login started. One dead younger than the minimum age (or a
  tenth of its lease) makes its generation ineffective: the minimum age doubles, once per generation, to its
  cap, and the next login waits for it. A generation that served — dead older, or superseded — resets it.
  Path-level refusals never reach this count: their tokens answer `lookup-self`.
- **A failed login** backs off by dek's formula — half the doubled step and a random part of the other half,
  to a cap — past the token's expiry too. The formula is repeated here: dek depends on this crate, and the two
  cores share nothing else.
- **A superseded token** is revoked by its own `revoke-self` once a grace for the calls under it is past, and
  tried again after a back-off until one of:
  - a `2xx`;
  - a `403` the token's `lookup-self` confirms dead;
  - a `403` it answers: the grant missing;
  - its expiry.

  A token found dead is dropped, not revoked. A login that lands after it was superseded, or after the
  credential closed, is revoked at once.
- **Closed** after `close()`: no login starts, and a call is `Unauthenticated { Closed }`.

**The shell** (`login/shell.rs`):
- holds the core under a mutex never held across an await;
- gives each login a `watch` its waiters join;
- spawns logins and revocations on the runtime that asked;
- wraps every login in its timeout;
- runs a tick, held weakly and re-armed at every call, that renews and revokes on time.

Each part has a reason:
- **A guard lands a login once**, by its task or by its drop — a panic, a runtime's end — as dek's draws do.
  A login that never lands would hold the one flight for good.
- **A caller waits within its own bound** (`wait`), and is told `Waiting`, the login going on. The session
  carries no deadline, and an operation runs inside a transaction, on one of the pool's connections.
- **A landing is verified** by the new token's `lookup-self`. A missing grant fails the first login as
  `Unverified`, at once, instead of every later refusal reading as a death.
- **A lease below the floor is refused and revoked.** A mount's `max_lease_ttl` cuts a lease silently (M5e),
  and the credential would log in back to back.

**`LoginPacing`** is checked when built: a zero cap, step, wait or timeout, or a floor below twice the timeout,
would loop or stall the login. Its defaults are hypotheses until a deployment measures them (the host's to
measure, architecture-docs ADR-0113 § Owed):

| Parameter | Default |
|---|---|
| share | 500–700 ‰ |
| jitter | 100 ‰ |
| renewal cap | 30 min |
| wait | 2 s |
| minimum age | 10 s, capped at 5 min |
| grace | 30 s |
| back-off | 1 s to 1 min |
| login timeout | 20 s, below M4's 30 s |
| lease floor | 1 min |

**`LoginObserver`** is told `logged`, `revoked` and `uncured`. Every method has a body, so that one added later
breaks no observer. A `NoObserver` is provided.

**Randomness and time.** A seed is drawn once from the operating system; `start_seeded` is a test's seam.
`crates/kms/clippy.toml` refuses std's clock, as dek's does.

### 5. At the opening end, a policy's refusal holds the row

In `crates/dek`, a `Forbidden` at an unwrap is the deployment's, never the message's: the context is the
stage's channel, and a deploy mends it. It now holds the row over the stage under `kms.forbidden` instead of
telling it for good. This amends ADR-0040 decision 3 for this one case.
- A policy's drift would otherwise park every row it meets.
- So would a token revoked on the active node and read on a standby that has not yet seen it: the explaining
  read answers there, and the refusal reads as the policy's.

The sealing end is unchanged.

### 6. Transport details

- `VaultRequest` and `VaultResponse` are `#[non_exhaustive]` with constructors, so that a field added later — a
  namespace, a consistency header — breaks no transport.
- The reqwest transport marks `X-Vault-Token` sensitive.

## Consequences

- **A service process stays authenticated for its whole life without a human.** A token stolen from it lives
  until its renewal plus a grace, not 32 days; a stolen `secret_id` is the generator's to bound (§ For the
  consumer).
- **Every `403` an operation meets costs one more call.** `lookup-self` runs only on a refusal, rarely.
- **A dead token costs one rerun of the operation that found it**, and one login per generation, whatever the
  number of callers.
- **A `Forbidden` now means the policy refused a live token**, and a bare `Vault { 403 }` means the token is dead.
  The host's readers that made a `Forbidden` permanent, or a `403` final, are its to revisit (§ For the
  consumer).
- **One extra key version.** A rotation answered without its version, and its read refused, may make one version
  more on its rerun. The port allows it, and nothing counts it.

## Rule of Three

1. **"A customer's KMS lacks the `lookup-self` grant, so every live token reads as dead and logs in again and
   again."**
   - **Measured:** M5a, a live token without the grant gets `403`.
   - **Answer:** a landing is verified by `lookup-self`, so the first login fails as `Unverified` and the
     credential never serves. A host's boot probe sees it at once.
   - **Executor:** `a_short_lease_and_an_unverified_token_are_refused`.
2. **"An operation run twice does twice what it did once."**
   - **Answer:** M2 — a `403` is decided before the operation runs. The steps run again converge, and a
     rotation's extra version is the port's.
   - **Executors:** `a_token_found_dead_is_replaced_and_the_operation_runs_once_more`, which asserts exactly two
     calls; `a_token_dead_young_is_not_replaced_at_once`, exactly one.
3. **"The type-erased transport, or the operation's future, is not `Send` for a caller under a higher-ranked
   lifetime."**
   - **Found while building:** a `BoxFuture<'a>` of a borrowed request, held across an await in the method's
     state, failed every test's `atomic(|tx| …)`. So did an `impl AsyncFn(&Token)` helper.
   - **Answer:** the erased transport sends an owned request (`'static` future); `send` is boxed where its
     lifetimes are known, as `transit` was; the rerun is a macro over the body, inline.
   - **Executor:** the whole test suite compiles the port's methods under `RestSessionPool::session(async
     |session| session.atomic(async |tx| …))`.
4. **"A login that panics, or a runtime that ends mid-login, wedges the credential."**
   - **Answer:** the guard lands it `Abandoned` or `Unspawned`, and the next call backs off, then logs in.
   - **Executor:** `a_login_that_dies_frees_its_flight`, red without the guard (mutation run).
5. **"Tokens capped alike renew in lockstep."**
   - **Answer:** the jitter is applied after the cap.
   - **Executor:** `a_renewal_falls_in_its_share_less_the_jitter`, red with the jitter inside the cap (mutation
     run).

## Alternatives Considered

| Alternative | Why refuted |
|---|---|
| **An open `VaultToken` trait** the application implements | Its only case, an agent's token sink or proxy, was dropped by the first round. The sealed source keeps the refusal rules here; unsealing later is additive. |
| **A generic `VaultTransitService<C>`** | Every holder would name the credential's type, which differs between a test and a deployment. One shared handle per process is the requirement. |
| **The token read at each HTTP call** | It explains a refusal under A by a read under B: a dead token reads as `Forbidden`, permanent at the opening. |
| **"An unexplained `403` is a dead token"**, the key's read alone deciding | A path the policy refuses (`ensure` without `create`, a read not granted) reads as a death. Re-logins follow, and the minimum age saturates for the whole process, so a real revocation then waits minutes. The key's read tells a missing key from a refused one; only the token's read tells a dead token from a refused path. |
| **A "spent" guard against a rotation's rerun** | Nothing the port promises needs it. It would thread a flag through every helper. |
| **Reusing dek's supply core** | dek depends on this crate. The cores share four formulas, not their semantics (slots per tenant, uses counted, partitioned flights). |
| **Renewing the token** (`renew-self`) instead of logging in again | A thief could renew it too, and a broken proof delivery would hide until the token's maximum TTL. |
| **The proof's staleness withholding the login** | A skewed node's clock would stop logins the KMS accepts: a silent, replica-local outage. |
| **A login failure of class `Refused`** | It would park messages at both ends of dek's stage. The status cannot tell a refusal from an issuer down (M4). |
| **A sidecar agent (Vault or OpenBao Proxy)** | OpenBao Proxy does not re-run auto-auth on an invalid token, and could not: OpenBao's `403` carries no "invalid token" (M1). A deployment may still run one, since an empty token reaches the proxy as "use yours", but it is not this crate's mechanism. |

## Executors

**In `crates/kms`**, the mutations run once against each (2026-12-01):

| Executor | Red under |
|---|---|
| `vault_login::a_login_credential_speaks_through_its_own_transport` (the session's client panics) | the calls sent through the session's client |
| `vault_login::a_token_found_dead_is_replaced_and_the_operation_runs_once_more` | no rerun; a rerun under the refused token |
| `vault_login::a_token_dead_young_is_not_replaced_at_once` | a login at every young death |
| `vault_login::a_policy_s_refusal_is_forbidden_and_logs_in_nobody` | every `403` read as a death |
| `vault_login::the_explaining_read_carries_the_operation_s_token` | an explaining read that fetches its own token |
| `vault_login::many_callers_make_one_login`, `many_threads_make_one_login_per_generation` (8 workers, a barrier) | a login per caller; a lock split between the decision and the flight's record |
| `vault_login::a_caller_waits_for_a_login_no_longer_than_its_bound` | an unbounded wait; a login driven by its waiters |
| `vault_login::a_token_is_renewed_at_its_share_of_the_lease_in_seconds` | a lease read in milliseconds |
| `vault_login::the_superseded_token_is_revoked_after_its_grace_and_again_on_a_failure` | a revocation tried once |
| `vault_login::a_login_that_dies_frees_its_flight` | no guard |
| `vault_login::a_closed_credential_gives_its_tokens_back_and_serves_nothing` | a no-op `close`; a late landing kept |
| `vault_login::a_stale_proof_labels_the_answer_and_never_holds_the_login` | the staleness withholding the login, or read as a refusal |
| `vault_login::a_short_lease_and_an_unverified_token_are_refused` | no floor; no verification |
| `vault_login::nothing_written_names_a_token_or_a_proof` | a derived `Debug`; an answer's words carried |
| `vault_mapping::a_making_refused_is_the_policy_s_only_under_a_live_token`, `a_deletion_refused_…` | "any `403` is forbidden" |
| `vault_mapping::under_a_dead_token_no_operation_reads_as_a_key_gone` (all 22 operations) | a dead token read as gone or forbidden |
| `login::core` unit tests and `no_history_breaks_the_core_s_invariants` (512 random histories) | two flights; a login during a back-off or after the close; a reused generation; a newer token no newer; a renewal past its cap |
| `login::core::the_histories_exercise_every_path` (20 paths) | a path no history reaches |
| `login::core::the_core_s_behaviour_is_pinned` (300 histories) | any change of behaviour, the jitter ignored included |
| `login::pacing` tests | invalid parameters admitted; the jitter inside the cap |
| `error::the_class_of_every_login_failure_is_unavailable`, `only_a_refusal_of_the_identity_is_unauthorized`, `every_login_failure_has_its_own_outcome` | a failure of class `Refused`; `unauthorized()` for an outage |
| `reqwest::the_token_s_header_is_sensitive` | the header not sensitive |
| `credential` tests | the token in `Debug`; a trailing `/` kept |
| `clippy.toml` | std's clock |

**Live, `make test-vault`**, which a CI job runs on OpenBao 2.7.3 and Vault 1.21.4:
- `vault_login_live::an_approle_credential_logs_in_again_when_its_tokens_are_revoked` (the operator's
  `revoke-prefix`);
- `a_superseded_token_is_revoked_by_its_own_revoke_self`;
- `a_jwt_credential_reads_its_proof_anew_at_each_login` (an ES256 JWT, rewritten between logins).

**In `crates/dek`:**
- `opens::a_wrapped_key_the_policy_refuses_is_held_not_parked`;
- `stage::an_opening_failure_comes_to_its_class_s_verdict`.

## For the consumer

What the host does with this, in its own records:
- **The generator** grants every service's policy `read` on `auth/token/lookup-self`, static development tokens
  included, so that a fixed credential reads a `403` too. It grants `update` on `auth/token/revoke-self` in a
  login-only policy, attached to the auth role alone.
- **AppRole** roles are bounded:
  - `secret_id_ttl` set (M5e: unset, a `secret_id` never expires);
  - `role_id` pinned (M5d);
  - `token_ttl` = `token_max_ttl`;
  - the mount's `max_lease_ttl` at least the role's TTL.

  Incident response revokes by accessor or prefix, never by deleting a role (M5d).
- **The transport** the host builds for a credential follows no redirect and no proxy, speaks `https` only
  (loopback excepted) and trusts the KMS's CA alone.
- **Its readers of `kms.unauthorized`** treat it as of the moment. One that made a `Forbidden` permanent decides
  again, now that a `Forbidden` is a live token's.
- **The order of the migration.** The grants land before the pin moves: a policy is read by name at every
  request, so the tokens already minted gain `lookup-self` with no re-mint.

## Owed

| What | Trigger | Executor when built |
|---|---|---|
| A KMS whose answering nodes do not all forward (ADR-0052): a read that confirms an absence by the writer's index (`X-Vault-Index`), the headers a `VaultResponse` needs for it, and the landing lookup retried on a `412` (server-side consistent tokens) rather than its token revoked | a customer's KMS that cannot meet ADR-0039 decision 8's precondition | a scripted stale `404` then an index-carrying read, never `Gone`; a transport test of the headers; a scripted `412` then `200` at the landing lookup, landing |

## References

- ADR-0019 (Vault's answers read by status and path), ADR-0020 (the custody ports' rules), ADR-0039 (dek's
  draws: the pure core, the guard, the clock) and ADR-0040 (the opening end's verdicts).
- Vault API: `auth/token/lookup-self`, `auth/token/revoke-self`, `auth/approle`, `auth/jwt`.

## Change Log

- **2026-12-15:** § Owed's first row, a handler's use of the KMS as a bus `Dependency`, closed by the host with no
  change here: a handler's `Unavailable` at the stage's scope is already held without an attempt spent, in the
  process that met it (ADR-0042 decision 1, ADR-0040 decision 3), so the host's verdict tells the identity's loss
  and the KMS's outage so - the process's alone, a `429` or a `500` one key's path can answer and the host's
  key maker's refusals spent (the host's ADR-0091 S4d item 1c, built on the platform's master). A credential as a
  second `Dependency` of a destination would be refused by ADR-0044's rule of one a destination, and is not needed.
  Drilled by the host: an hour's identity lost, no attempt spent, nothing parked.

- **2026-12-12:** § Owed revised by ADR-0052. The `412` row and the headers folded into one row, "a KMS whose
  answering nodes do not all forward", with an executor per part. The client certificate and the namespace rows
  withdrawn: every request of the library goes through a client the host builds (the login's `Presented` client,
  the credential's transport), so a client identity or an `X-Vault-Namespace` header is the host's, owed in its
  ADR. The revocation's lag row withdrawn: the pin is the decision, held by the host, its HA leg the executor;
  under it a revocation is immediate (a pinned standby forwards before it reads a token).

- **2026-12-01:** § Owed row 1, the export flags, closed by ADR-0049: a key's facts read under the credential, and custody adopting no key whose material left the KMS.

- **2026-12-01:** proposed and built.
