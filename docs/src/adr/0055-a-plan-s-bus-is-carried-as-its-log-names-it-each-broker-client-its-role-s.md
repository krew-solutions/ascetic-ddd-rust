# ADR-0055: A plan's bus is carried as its log names it, each broker client its role's

## Status

Accepted (2026-12-18): decided the same day under the library's gate, built in one slice, L1 (§ Executors), and
merged to main on the owner's word ("fix it now": the host's debts of ADR-0054 decision 25 closed by this change).

Amends ADR-0053 (the command log: FORMAT 5, `RULES_REVISION` 18) and ADR-0054 decision 25 (the bus, its broker and
its carrier). `MACHINE_REVISION` stays 7 and `JOURNAL_VERSION` 13: the goldens the format moves are re-pinned in
place, as at FORMAT 4; `admissions.jsonl` is not appended (§ Measured).

Decided under the library's gate: a blind solver, the main position and a discriminator, then five roles on the
synthesis — Software Design, Distributed Systems, Security, Evolution and Verifiability —, and the discriminator again
on the dispositions of the roles' findings. § Alternatives Considered keeps what each refuted.

## Context

The host's policy load fitness function (in the host: ADR-0122) runs the engine of ADR-0054 against a stand with two
broker principals of its own: one that publishes a Device's lifecycle facts, one that reads the policy service's
projection. Its first baseline ran on the library's `faker` branch and found seven defects of the library, each a
fact of the code at main f88989e:

1. **A bus observation is charged polls.** The validator adds ⌊timeout/every⌋+1 to `Peaks.polls` for every
   `Observe`, whatever its probe, and refuses `every = 0` (validate.rs, the observation's rule). Nothing polls a bus
   observation: the machine reads `every` for a REST probe alone, the carrier waits for a fact. A host must write a
   meaningless `every`, and the committed peak counts polls nobody makes.
2. **An observed-only channel must carry a send's timeout.** The header refuses a channel whose timeout is 0, so a
   channel nothing publishes on declares a bound that bounds nothing.
3. **One settings list for the producer and the reader.** `Kafka::new(brokers, extra, timeout)` hands one list to both
   clients: two principals cannot be expressed.
4. **The group's prefix is the library's.** A reader's group is `load-run-<pid>-<n>`: a stand that grants another
   principal its groups refuses it, and the library names a resource of the host's.
5. **The producer is readied on every channel.** `bus.producing` asks every channel's leaders on the producer's
   client, so a principal that may only read a channel refuses the gate — the producer's authorization checked on a
   topic it never publishes to.
6. **The observed channels are the stand's word.** `BusStand::observed` is written by hand beside a log that already
   says which channels it observes.
7. **An authorization refusal is the system's answer.** A publish refused with `TopicAuthorizationFailed` or
   `ClusterAuthorizationFailed`, or with librdkafka's local `QueueFull`, ends `Unexpected`: the stand's grant and
   the harness's queue counted as the system misbehaving.

Two more surfaced in the round:

8. **A host spelling of a key the library sets is a coin toss.** `ClientConfig` is a `HashMap`; with the host's alias
   (`delivery.timeout.ms`, `queue.buffering.max.ms`, `acks`) and the library's key in one map, librdkafka takes them
   in the map's iteration order, random per map (M-a): the library's settings hold one build in two.
9. **A gate's code may be dropped.** `Unready::code` names a topic by its index among the topics asked for, and the
   journal takes a code only of the scheduler's grammar (`Code::of`): a code outside it is journaled as none, and
   nothing said so.

## Decision

### 1. A REST poll carries its interval; a bus observation polls nothing

`every` leaves `Observe` for the probe that polls: `Probe::Rest(Poll { call: Rest, every })`. A bus probe cannot carry
one. The validator counts polls for a REST probe alone and refuses `every = 0` there alone; a bus observation commits
no poll.

### 2. A channel's publish bound, none for a channel nothing publishes on

`Channel { name, publish: Option<u64> }`: `Some(t)` is the bound of a publish on it, µs, as the timeout was; `None` —
nothing publishes on it. A `Bus` step on a channel with no publish bound is an operation violation; `Some(0)` is a
header violation. Every channel stays in the table, observed or published: one index space for its codes
(decision 8).

### 3. The plan's channel sets, derived by its validator and carried by its commitment

The validator derives, from the records, the channels the plan publishes to and those it observes, as places in the
header's table, ascending: `Peaks.published` and `Peaks.observed`. A name outside the table is in neither (it is
already a violation). The sets reach a run by the path every other peak takes — the commitment, then the `Plan` —, so
no second source of them exists; `commitment_heap` prices them, the pinned meaning of the rules (V2) and the
reference checker (`vectors/reference.py`, derived independently) hold them.

FORMAT 5; `RULES_REVISION` 18.

### 4. Each broker client is made of its role's settings, each host key classified by what librdkafka makes of it

`kafka::Settings { brokers, host keys }` is one role's; its `Debug` prints the keys alone. `Producing::new(&Settings,
delivery)` and `Readers::new(&Settings, prefix)` make the two roles; `Kafka::new(Producing, Readers)` is the broker.
A host hands both one `Settings` or two.

Each host key is classified by **property identity**, not by name: a key *is* a property when each of two probe
values, set under the key, reads back through librdkafka's own `get` as it does set under the property's own name. No
alias table is kept, and a spelling librdkafka adds is classified by the build that knows it. Two probes, because a
probe equal to the property's default would take every unrelated key for it.

- **Forbidden by name, before anything is probed:** `plugin.library.paths` — librdkafka loads a plugin's libraries
  as the key is set, and a plugin may rewrite any setting after it.
- **Owned — any spelling refused:** `bootstrap.servers` (the `Settings`' own), `enable.idempotence=false`,
  `message.timeout.ms` (decision 6), `allow.auto.create.topics=false`; the reader's `enable.auto.commit=false`,
  `enable.auto.offset.store=false`, `auto.offset.reset=error`, `enable.partition.eof=false`,
  `fetch.queue.backoff.ms=1`, and `group.id`, which each reader sets for itself.
- **Defaulted — the host's spelling wins, and the library then sets nothing for it:** `acks=all`
  (`request.required.acks`), `linger.ms=0`. `acks=0` is refused under any spelling: an acknowledgement is what a
  publish's `Expected` means.
- **Passed through:** anything else — librdkafka's queue limits among them (decision 10).

The owned values are read back, after the map is made, on the very map each client is made of — the reader's with its
own group: a precedence librdkafka might apply otherwise refuses the build. An error carries the key and the library's
words, never rdkafka's text, which prints the value (M-g): a secret refused by the build is not in the error.

### 5. The reader's group is proven before T0

A reader assigned at explicit offsets reads with no grant on its group (M-f): the coordinator's denial is pushed once
and reading goes on. Unchecked, the stand's grant of the host's group prefix has no executor at all. So the reader
proves its group first, before it reads its partitions' ends and is assigned:

- its committed offsets are asked for, each try at most half a second and within the deadline;
- answered — proven; a denial librdkafka queued before the answer is polled once with no wait and discarded, or the
  reader's first poll would fault a proven group at T0;
- `GroupAuthorizationFailed` as the answer, or on the queue after an unanswered try (where librdkafka puts it, M-b) —
  refused, `bus.positioned.group.denied`, not tried again;
- anything else — tried again, the last try's kind at the deadline.

After T0 a group error is the reader's failure, as any other. The proof's decision is a pure function of a try's
answer and of what the queue held after it.

### 6. The producer's delivery timeout is the published channels' bound

One producer gives up every message at one timeout. The carrier refuses, in `carries`, a plan whose published channels'
bounds, in whole milliseconds rounded up, are not one, or whose one is not the broker's delivery timeout
(`Broker::delivery`): a shorter timeout gives a message up before its deadline, a longer one outlives the attempt.
`Producing::new` takes the delivery and rounds it up to whole milliseconds — never before the bound it stands for —; a
zero is refused. A plan that publishes nothing has no rule.

### 7. The carrier is made of the plan

`BusCarrier::new(&Plan, stand, broker, config)`: the producer made ready on the published channels' topics alone, the
reader positioned on the observed channels' alone — no reader when nothing is observed. `BusStand::observed` is
removed. A publish or an observation on a channel outside its set faults `bus.channel`: only a plan not its log's own
can carry one.

### 8. What of a client is not ready, and its code

`Unready { part, kind, why }`, `Part = Client | Topic { name, partition } | Group`. The broker names the topic; the
carrier names it by its channel's place in the header's table: `<gate>.c<k>[.p<n>].<kind>`, `<gate>.group.<kind>`,
`<gate>.<kind>` — codes of the scheduler's grammar. A group denied is `Unreadiness::Denied`.

### 9. A gate's name or code outside the journal's grammar is the stand's refusal

`stages::gates` refuses a gate passed under a name, or refused under a code, that `Code::of` would journal as none:
`stand.code`, the text in its why. A gate past it is not asked.

### 10. Authorization is the stand's; a full queue is the harness's

`Refusal::Denied` (`TopicAuthorizationFailed`, `ClusterAuthorizationFailed`) faults `bus.denied`;
`Refusal::Full` (librdkafka's local `QueueFull`) faults `bus.queue`. Neither is the system's answer: a run never
measures the stand's grants, and the harness's own capacity is no fact of the system. librdkafka's queue limits stay
the host's to set, so that `Full` is reachable and librdkafka's copies stay bounded; the cap derived from the plan is
owed (§ Owed).

## Consequences

- A host of two principals expresses them: one `Settings` a role, its group prefix its own, a principal that may only
  read a channel never asked to publish to it before T0.
- The gates prove what they ask: the producer's DESCRIBE on its topics and its leaders' connections, the reader's
  DESCRIBE on its group and its topics. They do not prove WRITE: a publish denied is `bus.denied` at the first publish,
  never a measurement; a host that needs WRITE proven before T0 publishes a canary of its own.
- A non-retriable FindCoordinator code other than the group's denial still ends the reader at T0 or after it, as it
  did.
- librdkafka scans for timed-out messages on a one-second tick (M-d): a report may come up to a second past the
  delivery timeout. The carrier's judgement at its deadline does not wait for it.
- A log of FORMAT 4 is not read: a host regenerates its logs. The goldens' digests move with the format and nothing
  else (§ Measured).

## Rule of Three

How the decision may fail, and what holds each:

1. **The classifier misclassifies a key.** One probe equal to a default would make every key a property, a property
   whose two probes read alike would make none. Held by a committed list of librdkafka 2.12.1's properties
   (`crates/load-run/golden/librdkafka-2.12.1-properties.txt`, from its `CONFIGURATION.md`), each name against each
   of the library's properties, classified exactly — and each name known to the build. A new librdkafka moves the list.
2. **The group's proof takes a denied group for proven.** librdkafka answers a denied group with a timeout and queues
   the denial; a stale denial queued before an answer could also fault a proven group. Held by the proof's pure
   decision, tested over every case, and by the mock cluster's coordinator denied, unavailable, denied then answered.
3. **The sets drift from the log.** A second source — the stand's hand-written list — is what the decision removes; a
   commitment that dropped the sets in serde would give an empty plan. Held by a round trip: a bus log committed, its
   sets read back from the commitment, equal to the validator's, and the commitment's clone priced exactly.

## Alternatives Considered

- **`every = 0` required for a bus probe, no format change** (the main position). Refuted by the solver: the field
  stays where it means nothing, the header's timeout keeps the same smell; the type says it at once.
- **`Channel.timeout: Option<u64>`** (the synthesis). Refuted by Software Design: `None` does not say "only
  observed"; `publish` names the step it bounds.
- **The producer's timeout the least of the published channels'** (the synthesis). Refuted by Distributed Systems and
  Software Design: channels of different bounds stand for different producers, and a longer channel's publish would
  be given up early, ending unknown. One producer, one bound, refused otherwise.
- **Floored to whole milliseconds.** Refuted by the discriminator: a producer giving up before its bound censors what
  the plan allows.
- **`Producing::new(Client, &Plan)`.** Refuted by Software Design: the plan's facts reach the bus stack at a third
  place with nothing checking them, and the host's canary has no plan; the delivery is a parameter, checked in
  `carries`.
- **The queue's limits owned at their maxima** (Distributed Systems). Refuted by the discriminator: `Full` would be
  unreachable and librdkafka's copies uncapped; passed through, with the derived cap owed.
- **An alias table, or the owned values read back alone** (the main position). The read-back proves precedence but not
  which keys the host meant; a table goes stale with librdkafka. The classifier by property identity, with the
  read-back as its second executor.
- **A group denial ignored** (the synthesis, from M-f). Refuted by Security: the group's grant would have no executor
  in any run; proven before T0 instead.
- **`Unready { subject: Subject }`, `Topic { index }`.** Software Design: `Part` is what of the client; the broker knows
  topic names, the carrier knows the header.
- **Splitting `Broker` into a publisher and a reader** (the solver, rejected by itself): the carrier's generics widen
  for no requirement.

## Executors

L1, on the branch `load-run-principals`, each executor beside the mutant it kills:

| Decision | Executor | Mutant red |
|---|---|---|
| 1 | `tests/validate.rs` `channels`, `peaks`; the corpus's every-halved on REST polls; V2 | polls counted for a bus probe |
| 2 | `deadlines_and_tables`: `Some(0)` a header violation, a publish to `c` an operation violation; corpus `publish-on-observed` | the publish-bound rule off |
| 3 | `channels` (sets, a name outside the table in neither); `tests/reading.rs` `a_commitment_carries_its_channel_sets_and_its_clone_holds_what_is_stated` | the observed set unpriced |
| 4 | `kafka::settings::tests` (aliases, a map read back other than the library's); `every_property_of_librdkafka_is_classified_exactly`; `tests/kafka.rs` `each_role_s_settings_are_classified_by_what_librdkafka_makes_of_them`, `a_value_refused_is_never_printed`, `each_role_is_made_of_its_own_settings` | forbidden off; owned off; `acks=0` off; defaulted over the host's; read-back tolerant; one probe of two (either) |
| 5 | `kafka::tests::a_group_is_proven_by_its_answer_and_never_by_a_denial`; `tests/kafka.rs` `the_reader_s_group_is_proven_before_t0`, `a_reader_denied_its_topic_after_t0_fails` | the answer's denial tried again; a queued denial ignored; a stale denial kept; every consumer error transient |
| 6 | `tests/bus.rs` `the_delivery_timeout_is_the_published_channels_bound`; `tests/kafka.rs` `the_delivery_rounds_up_and_the_group_is_the_host_s_prefix_s` | any delivery carried; two bounds, the first alone; floored |
| 7 | `the_stand_s_gates_come_first_each_asked_once`, `a_plan_observing_nothing_has_no_reader`, `a_step_outside_the_plan_s_channels_is_the_harness_s` | readied on every channel; a reader with nothing observed; a publish, an observation, outside its set |
| 8 | `an_unready_producer_refuses_the_run_before_t0`, `an_unpositioned_reader_refuses_the_run_before_t0`; the mock cluster's absent topic and leaderless partition by name | a topic coded by its index among those asked |
| 9 | `tests/stages.rs` `a_gate_s_name_or_code_outside_the_grammar_is_refused` | a name passed, a code refused, outside the grammar |
| 10 | `a_denied_or_full_publish_is_the_harness_s`; `tests/kafka.rs` `a_publish_denied_or_without_room_is_the_harness_s` (topic and cluster denied, each on a client of its own; a queue of one) | denied as not persisted; full as not persisted |

Also: a reader failing before T0 stops the run at T0 as `bus.reader`, no publish sent
(`a_reader_failing_before_t0_stops_the_run_before_any_publish`); an acknowledgement a millisecond inside its deadline
expected, one past it censored; the real broker's committed-groups check under the host's prefix
(`tests/realbroker.rs`). The library's gates: `make all` on PostgreSQL 18 and the PostgreSQL tests on 14,
`append-only`, `test-vault`, `test-kafka`.

## Measured

On rdkafka 0.39.0 / librdkafka 2.12.1 and Redpanda v25.2.1, a throwaway probe on the library's lockfile:

- **M-a, an alias against the library's key:** the library's value effective 110, 122 and 113 builds of 200 for
  `queue.buffering.max.ms`/`linger.ms`, `request.required.acks`/`acks`, `delivery.timeout.ms`/`message.timeout.ms`;
  the legacy topic property `auto.commit.enable` never reached the global `enable.auto.commit`.
- **M-b, a denied group:** `fetch_group_list` answers `Ok([])` for an allowed and a denied group alike;
  `committed_offsets` answers an allowed group in ~150 ms and a denied one with a timeout at its full wait, the next
  poll returning `GroupAuthorizationFailed` at once.
- **M-c, a denied publish:** `TopicAuthorizationFailed` in the delivery report at ~100 ms, not retried.
- **M-d, the timeout scan:** reports at +700, +0–1 and +501 ms past timeouts of 300, 1 000 and 2 500 ms: a
  whole-second tick.
- **M-e, the least group grant:** DESCRIBE on the group proves it and reads; READ is more than an assign-only reader
  needs.
- **M-f, no group grant:** an absolute-offset reader read 20 of 20; one `GroupAuthorizationFailed` at 9 ms, never
  again.
- **M-g, a refused value:** `ssl.key.password` and `sasl.oauthbearer.client.secret` refused by this build (no
  OpenSSL, no libcurl), `no.such.key` unknown; each error's `Display` and `Debug` end with the key and the value.

**The goldens FORMAT 5 moves, re-pinned in place.** The scheduler's journals were dumped for every log of its
reference corpus on main and on L1: 7 280 runs common to both have identical bodies — the header's log digest and the
trailer apart —; the runs on main alone are the every-halved mutation of bus probes, which no longer exists; the
barrier logs are renumbered, their scripts seeded by name (a seed-0 run equal). The digests' move is the input's,
not the machine's or the journal's: `JOURNALS`, `CLASSES`, `JUDGED_JOURNALS` and `JUDGED_CLASSES` re-pinned at their
last entries, `golden/runs` and `golden/answers.jsonl` regenerated, `admissions.jsonl` untouched. load-run's
`golden/admitted/replayed-reader.jsonl`: the reader's rest +50 B, settled line by line — the header line 6 B shorter
(`"publish":null`), −12 B in the verifier and −18 B in the line's copies; the channels' vector +32 B (`Channel` 32 →
40 B at serde's capacity of four); `Peaks` +48 B inside the verifier's commitment (two `Vec<u32>`).

## Owed

- **The producer's queue cap derived from the plan** (decision 10): the publishes held past their attempt bound it;
  until then the host sets librdkafka's limits, and `Full` is the harness's fault.
- **librdkafka's next release:** the property list (Rule of Three, 1) and M-a, M-b, M-g measured again.

## References

ADR-0053 (the command log), ADR-0054 decision 25 (facts and the bus); in the host: ADR-0122 (the policy load fitness
function). librdkafka 2.12.1, `CONFIGURATION.md`.

## Change Log

- 2026-12-18: Proposed and decided under the gate: a blind solver (`every` into the REST probe; a client per role; the
  host's group prefix; property identity by librdkafka's own read-back; the producer readied on the published
  channels; a code's grammar refused at the gate), the main position (a rule in place of the format; the read-back;
  the channel sets derived by the validator), a discriminator (one source of the sets; the timeout from the plan;
  `QueueFull` the harness's; M-f), and five roles: Software Design (`publish` for `timeout`; the delivery a parameter
  checked in `carries`; `Part`), Distributed Systems (one producer, one bound; the queue; `fetch.queue.backoff.ms`
  owned; a publish outside its set faulted), Security (the group proven before T0; a plugin's libraries forbidden;
  no secret in an error), Evolution (the pins FORMAT 5 moves; the host's canary; one library source) and
  Verifiability (the sets from validating a test's records; the exact property list; the executors above). The
  discriminator again on the dispositions: queue maxima refuted, a non-timeout proof error specified, ceil not floor,
  a stale denial discarded after an answer.
- 2026-12-18: L1 built (§ Executors, § Measured).
