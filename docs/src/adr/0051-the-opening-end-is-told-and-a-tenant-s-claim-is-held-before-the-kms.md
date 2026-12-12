# ADR-0051: The opening end is told, and a tenant's claim is held before the KMS

## Status

Proposed (2026-12-12). Slice 1 - the KMS adapter's route rule - built on the branch `opening-observer`; slices 2-4
owed, in this order, each under the library's gate. Decided by the host's round (the host's task
`t-kms-dek-debts-close`, step 13 round B): a blind solver, the host's main position, a discriminator, and the roles
Security, Evolution with Software Design, Verifiability and Operability. It closes ADR-0039 § Owed item 5's first
two rows ("the opening's observer, its metrics and alerts in the host"; "a tenant id validated at the header") and
revises ADR-0039's sealing end, whose gone key was for good whatever the sentinel said.

## Context

- **The opening end tells its host nothing.** The sealing end has `SealingObserver`; the opening end's shell
  (`opens.rs`) decides opens, unwraps, refusals, the sentinel's reads and its memory's evictions, and a host sees
  them only as the inbox's holds and parks by cause, 15 minutes later, under causes that can read as their opposite
  (`kms.gone` for a wiped mount).
- **The tenant is the producer's claim.** `tenant_of` reads the `tenant_id` header, which names the KEK. On Vault,
  `KEY_NAME` keeps `.` unencoded and the URL's parsing pops a final `..` segment: `tenant_id = ".."` decrypts at
  `POST /v1/transit-bus/`, and a 403 there is held over the stage for good. A routable text that is no tenant's costs
  a decrypt, an explaining read, a sentinel read, a memory entry and a flight place, and reads as that tenant's
  shredding. The `dek` header is unbounded: about 1,024 refused 192 KiB wraps pin ~192 MiB per stage in the refusal
  memory.
- **The sealing end's gone key is for good, unconditionally** (`draws.rs`): with a mount's keys lost, every seal
  fails for good under `kms.gone`, and a handler's row parks under the shredding cause while the opening, served from
  memory, reads no sentinel.
- **The stage's builders rebuild the opening end** (`opened`, `with_sentinel`), and `observed_by` reaches the draws
  alone: any setting kept on the opener is lost by one builder order or another.

## Decision

1. **The KMS adapter refuses a key name off its route** (Vault): a tenant's id that is empty, `.`, `..` or holds `/`
   is `Error::Malformed` at the top of every operation, before any token is fetched (in `under_one_token!`), and the
   refusal names no tenant (ADR-0046).
2. **The stage holds the tenant's claim** at `tenant_of`, the one reader of the header for `outbound`, `inbound` and
   the breaker's check head: the host's grammar, `Arc<dyn Fn(&str) -> bool + Send + Sync>`; by default any non-empty
   text up to `TENANT_ID_WIDTH` (the route rule stays the adapter's). Refused: `Permanent` under `dek.malformed`,
   before any KMS call, memory entry or flight, and told. The `dek` header is bounded (1 KiB) the same way, at
   `inbound` and for the check head.
3. **The sealing end consults the sentinel** as the opening end does: a draw's `KekNotFound` reads the stage's
   sentinel memo; absent or unread, the seal is `Unavailable` over the stage; present, `Permanent` under `kms.gone`.
4. **The opening end is told** through `StageObserver: SealingObserver + OpeningObserver + SentinelObserver`
   (blanket for sized types, stored as `Arc<dyn StageObserver>` at both ends):
   - `on_open(&OpenTold { outcome, waited })` once per open, after its last lock - `Served`, `Gone`, `Rejected`,
     `Malformed`, `Unserved(Reason)`;
   - `on_unwrap(&Unwrapped { outcome, failure, elapsed })` at each flight's landing (`Canceled` included) and each
     check ask that completes - an opening-own outcome (`Opened`, `Gone`, `Rejected`, `Held`, `Moment`, `Abandoned`,
     `Canceled`; never `Landed`, whose `Refused` means the opposite at this end) and a tenant-free failure (a status
     and a kind; `KmsError`'s `Debug` carries the tenant);
   - `on_sentinel(end, Present | Absent | Unread)` per actual read, never on a memo hit.
   One configuration record on `EnvelopeStage` - opening, sentinel, observer, grammar, supply, seed - from which one
   private function rebuilds both ends, whatever the builders' order; the sentinel checked against the grammar there.
   `Sealing` exposes an O(1) `opening_state()` per channel (`entries`, `capacity`, `evicted`, `flights`),
   `#[non_exhaustive]`; `OpeningHeld` stays the stage's diagnostic, made `#[non_exhaustive]`. The constructor's
   arguments become `SealingOptions` (`#[non_exhaustive]`, builders).

## Consequences

- A host's opening is visible by channel without a tenant; a wiped mount pages from either end within a key's reuse
  lifetime, and no live tenant's row parks as shredded for it.
- `over_paced`'s callers move to `SealingOptions`; a test sealing under `"t"` moves to a tenant the host's grammar
  admits.
- The inbox intake's own tenant predicate is not built (§ Owed).

## Rule of Three

1. **The grammar refuses a working producer** - its seals are refused for good; decision 4 tells them (`Malformed`),
   so a host pages on the first.
2. **The sealing-end sentinel turns a gone tenant's late write into a hold** while the sentinel cannot be read -
   fail-closed: nothing is sealed, the seal waits.
3. **An observer or the grammar is lost by a builder order** - the configuration record and the every-order executor.

## Executors

| Decision | Executor | Red under |
|---|---|---|
| 1 | `vault/mod.rs` unit: `""`, `.`, `..`, `a/b`, `/`, `x/../y` refused, `...`, `.hidden`, `a..b`, `é` admitted; `vault_requests::a_name_that_leaves_its_route_asks_nothing` - nine operations, no request, no marker in the refusal; `reqwest::a_dot_segment_leaves_its_route_in_the_url` pins the premise | `..` dropped (killed 2026-12-12); `/` dropped (killed) |
| 2 | messages sealed under a valid tenant then re-stamped, at `inbound`, `outbound`, the check head: refused, 0 KMS calls, 0 entries, told; the unchanged message opens; the default admits `é`, `x.y_z~`, `t` and refuses `""` and 129 characters; a 2 KiB `dek` header refused before the KMS | grammar removed at each site; checked after the KMS; bound removed |
| 3 | draws answering `KekNotFound`: sentinel absent → `Unavailable`, told `Absent`; unreadable → `Unread`; present → `Permanent kms.gone` | the sealing end skipping the sentinel; `Unread` merged into `Absent` |
| 4 | every builder order × sentinel present/absent: opens and unwraps told, the grammar refuses, the capacity given; told-outside-the-lock on a spawned thread with its own paused runtime; N opens of one key → N `Served`, 1 `Opened`; another tenant's Gone within the memo → 2 unwraps, 1 sentinel read; a check whose asks both fail → 2 told, whose first opens → 1; a hung head → 1 `Abandoned`; `waited` and `elapsed` equal the scripted latency; `Debug` of a `KekNotFound` unwrap lacks the tenant | the observer not carried by a builder; told inside the lock; told on memo hits; `elapsed` zero; `Landed` exposed |

## For the consumer

The host's kernel passes its grammar ("a `TenantId` in its one spelling") through its one sealing constructor,
renders the opening's families by channel, and pages on a sentinel read `Absent` at either end, on an opening's
`vault_403|vault_404|forbidden`, and on a seal refused `Malformed`.

## Owed

| Row | Trigger | Owner |
|---|---|---|
| The inbox intake's tenant predicate: the tenant inside the host's admission (`admitting`'s closure taking it, so that every inbox must pass it), set aside as `Malformed`, never a new `Reason` | the first producer admitted to a host's channel outside its one sealing constructor | library, with the host |
| Slices 2-4 (decisions 2-4) | the host's pin past `ea6a09e` | library |
| A consumer's memory after 1,024 parked messages with 256 KiB `dek` headers, before and after decision 2's bound; Vault's statuses for collapsed paths and for `%2F` | slice 2 | host |

## References

ADR-0039 (the draw and the opening), ADR-0040 (`Unavailable`), ADR-0042 (the breaker's check), ADR-0044 (the
opening's dependency), ADR-0046 (no tenant in an error's words), ADR-0050 (`main` before this).

## Change Log

- 2026-12-12 — Proposed; slice 1 (decision 1) built with its executors, two mutations killed.
