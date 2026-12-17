# ascetic-ddd-load-run

The scheduler's shell (ADR-0054 decision 16): a command log run against a
stand. The pure machine (`ascetic-ddd-scheduler`) decides; this crate gives it
time and carries its attempts. A run leaves a journal, and
`ascetic_ddd_scheduler::report` folds it into what a load engine reports
(ADR-0054 decision 24): each operation's counts, statuses and latencies by
percentile, the harness's own lag, and whether the run is valid.

## How to run a plan

### What the host brings

- **A committed log.** The plan, generated and validated by
  `ascetic-ddd-command-log` (`engine::generate`, then `live::commit_file`;
  see that crate's README): the log file and its `Commitment`. The run reads
  the log through the commitment's prefix digests and refuses a log that
  differs from the one validated.
- **A `Stand`** (`stand`): `route` — each step's call to a `Route`, its
  authority and an endpoint by name; `endpoints` — the endpoints each source
  may name, each one probed before T0; `gate` — the stand's gates before T0
  in turn (a gateway's buckets refilled, say), `None` past the last;
  `gate_bytes` — what its gates' client holds, `GateBytes::NONE` with no gate.
- **An `Egress`** (`stand`): how a source connects. `tcp::TcpEgress` serves a
  plaintext stand: each endpoint's address by name, and each source's own
  local address (`None` lets the system pick; two sources bound to one
  address are refused: one port space).
  TLS is the host's own `Egress`.
- **A `Decorator`** (`decorate`), when an operation declares decorated
  headers: what only the host can mint, once an attempt — a DPoP proof, a
  token. `rest::RestCarrier::decorated` takes it; `RestCarrier::new` takes
  none, and refuses such an operation before T0.
- **For each run** a `RunSecret` — 32 random bytes, held in memory only — and
  a `Namespace`: two runs of one plan on one stand take two namespaces, so
  their ids are fresh.

### The stages

Nothing outside the process is touched before the gates, and every refusal
before them comes at once, each reason in it.

1. `source::Replayed::open(log, &commitment, ahead)`: the plan, and its lines
   read on a thread of their own at most `ahead` records ahead.
2. `run::fit(plan, read_ahead, lags, carrier, journal, memory, limit)`: pure.
   The plan against its carrier, the process's descriptors, and the memory
   stated (`memory::Memory::declared`) within what the process's cgroups
   allow (`live::Limit::read`). A plan that does not fit is refused with the
   least memory that fits and each remedy on its knob. `lags` is the host's
   bound on its own lags: the run reads `read_ahead` µs ahead, which must
   leave the header's `read_ahead` room for the taking lag and be at least
   the reading lag: a plan meant for a real run sets its header's
   `read_ahead` to at least the two lags together.
3. `live::Live::fitted(&fitted)`: a `current_thread` runtime per source, each
   on a thread of its own; then `run::admit(fitted, live.runtimes())`. Keep
   `live` until the run ends.
4. `admitted.measure(stopwatch)`: the judging time at the plan's cap, kept as
   evidence in the journal's header.
5. `measured.gates(namespace, stopwatch, bound)`: the carrier's sockets
   probed, its gates in turn — the stand's, then a carrier's own, such as the
   bus's producer made ready and its reader positioned —, each within `bound`
   µs, which `Opening.bound` hands the gates. It gives a
   `Gated`, or a `Barred` whose `journal` writes the refusal as a journal of
   its own.
6. `gated.start(source, open)`: T0. The journal's output opened, the run's
   clock started; `source` names the host's revision in the journal.
7. `run::run(ready, lines)`: the run. Its `end` is `RunEnd::Ended`, or
   `Stopped` and why; the journal is whole either way.
8. `ascetic_ddd_scheduler::journal::Reader` over the journal, then
   `report::report(header, window, lines)`, `window` the log header's: a
   `Report` to print (`Display`, a table) or keep (`Report::line`, one JSON
   line).

### Example

```rust,no_run
use std::collections::BTreeMap;
use std::fs::File;
use std::future::Future;
use std::io::{BufReader, Read};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use ascetic_ddd_command_log::fills::Namespace;
use ascetic_ddd_command_log::live::Commitment;
use ascetic_ddd_command_log::record::{Header, Record, Rest};
use ascetic_ddd_command_log::render::RunSecret;
use ascetic_ddd_load_run::clock::RealClock;
use ascetic_ddd_load_run::live::{Descriptors, Limit, Live};
use ascetic_ddd_load_run::memory::Memory;
use ascetic_ddd_load_run::rest::{Config, RestCarrier};
use ascetic_ddd_load_run::run::{Lags, RunEnd, admit, fit, run};
use ascetic_ddd_load_run::sink::Journal;
use ascetic_ddd_load_run::source::Replayed;
use ascetic_ddd_load_run::stand::{GateBytes, Opening, Refused, Route, Stand};
use ascetic_ddd_load_run::tcp::TcpEgress;
use ascetic_ddd_scheduler::journal::Reader;
use ascetic_ddd_scheduler::report::report;

/// Every call to one gateway; no gate before T0.
struct Gateway;

impl Stand for Gateway {
    fn route(&self, _: &Record, _: &Rest) -> Result<Route, String> {
        Ok(Route {
            authority: "api.stand.test".to_owned(),
            endpoint: "gateway".to_owned(),
        })
    }

    fn endpoints(&self, _: &Header, _: u32) -> Vec<String> {
        vec!["gateway".to_owned()]
    }

    fn gate(
        &self,
        _: usize,
        _: Opening<'_>,
    ) -> impl Future<Output = Option<Result<String, Refused>>> + Send {
        std::future::ready(None)
    }

    fn gate_bytes(&self) -> GateBytes {
        GateBytes::NONE
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    const REVISION: &str = "my-host 0.1.0";
    Descriptors::raise()?;
    let commitment = Commitment::read(Path::new("plan.commitment"))?;
    let (plan, lines) = Replayed::open(Path::new("plan.jsonl"), &commitment, 64)?;
    let header = plan.header().clone();
    let mut secret = [0u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut secret)?;
    let gateway: SocketAddr = "10.0.0.5:8080".parse()?;
    let carrier = Arc::new(RestCarrier::new(
        header.clone(),
        Gateway,
        TcpEgress::new(
            BTreeMap::from([("gateway".to_owned(), gateway)]),
            vec![None; usize::try_from(header.profile.sources.max(1))?],
        ),
        Config::new(RunSecret::new(secret)),
    ));
    // The host's bound on its own lags, µs: an end taken late, a read woken
    // late.
    let lags = Lags {
        taking: 1_000,
        reading: 1_000,
    };
    let fitted = fit::<RealClock, _>(
        plan,
        header.read_ahead.saturating_sub(lags.taking),
        lags,
        carrier,
        Journal::new(64, 0),
        Memory::declared(1 << 30),
        Limit::read()?,
    )?;
    let live = Live::fitted(&fitted)?;
    let admitted = admit(fitted, live.runtimes())?;
    let root = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let stopwatch = Arc::new(RealClock::start(header.profile.jitter)?);
    let measured = root.block_on(admitted.measure(stopwatch.clone()))?;
    let gated = match root.block_on(measured.gates(Namespace(1), stopwatch, 5_000_000)) {
        Ok(gated) => gated,
        Err(barred) => {
            let gate = barred.refused().gate.clone();
            barred.journal(REVISION.to_owned(), || File::create("run.journal"))?;
            return Err(format!("barred by the gate {gate}").into());
        }
    };
    let ready = gated.start(REVISION.to_owned(), || File::create("run.journal"))?;
    let ran = root.block_on(run(ready, lines))?;
    if let RunEnd::Stopped(why) = &ran.end {
        eprintln!("stopped: {why}");
    }
    drop(live);
    let journal = Reader::new(BufReader::new(File::open("run.journal")?))?;
    let journal_header = journal.header().clone();
    let report = report(&journal_header, header.window, journal);
    println!("{report}");
    std::fs::write("run.report.json", report.line()?)?;
    Ok(())
}
```

### What the report says

`tests/realclock.rs`'s loopback run, a release build, a stub answering
5 ms late, J set to 200 ms by the test:

```text
run of log 000000000000…: 127644 µs from the first planned start to the last end; J 200000 µs
step device/read (rest): 30 read; 30 expected, 0 unexpected, 0 unknown, 0 skipped, 0 orphaned; 30 attempts (2xx 30, 3xx 0, 4xx 0, 5xx 0, other 0, none 0); 235.028 ends/s
  latency, µs, a step's, every end but skipped: n 30  p50 5375  p90 5663  p95 5695  p99 5850  p99.9 5850  max 5850
  latency, µs, expected ends:                   n 30  p50 5375  p90 5663  p95 5695  p99 5850  p99.9 5850  max 5850
  service, µs, answered attempts:               n 30  p50 5215  p90 5343  p95 5375  p99 5435  p99.9 5435  max 5435
step device/update (rest): 30 read; 30 expected, 0 unexpected, 0 unknown, 0 skipped, 0 orphaned; 30 attempts (2xx 30, 3xx 0, 4xx 0, 5xx 0, other 0, none 0); 235.028 ends/s
  latency, µs, a step's, every end but skipped: n 30  p50 5471  p90 5759  p95 5823  p99 6345  p99.9 6345  max 6345
  latency, µs, expected ends:                   n 30  p50 5471  p90 5759  p95 5823  p99 6345  p99.9 6345  max 6345
  service, µs, answered attempts:               n 30  p50 5215  p90 5311  p95 5343  p99 5471  p99.9 5471  max 5471
step device/watched (poll): 30 read; 30 expected, 0 unexpected, 0 unknown, 0 skipped, 0 orphaned; 30 attempts (2xx 30, 3xx 0, 4xx 0, 5xx 0, other 0, none 0); 235.028 ends/s
  latency, µs, a step's, every end but skipped: n 30  p50 5471  p90 5759  p95 5823  p99 6217  p99.9 6217  max 6217
  latency, µs, expected ends:                   n 30  p50 5471  p90 5759  p95 5823  p99 6217  p99.9 6217  max 6217
  service, µs, answered attempts:               n 30  p50 5247  p90 5343  p95 5375  p99 5863  p99.9 5863  max 5863
all: 90 read; 90 expected, 0 unexpected, 0 unknown, 0 skipped, 0 orphaned; 90 attempts (2xx 90, 3xx 0, 4xx 0, 5xx 0, other 0, none 0); 705.086 ends/s
  latency, µs, a step's, every end but skipped: n 90  p50 5471  p90 5759  p95 5823  p99 6345  p99.9 6345  max 6345
  latency, µs, expected ends:                   n 90  p50 5471  p90 5759  p95 5823  p99 6345  p99.9 6345  max 6345
  service, µs, answered attempts:               n 90  p50 5215  p90 5343  p95 5375  p99 5863  p99.9 5863  max 5863
harness lag, µs:
  read     n 90  p50 0  p90 0  p95 0  p99 0  p99.9 0  max 0
  dispatch n 90  p50 109  p90 164  p95 171  p99 240  p99.9 240  max 240
  handoff  n 90  p50 89  p90 171  p95 214  p99 397  p99.9 397  max 397
  source   n 90  p50 5  p90 10  p95 26  p99 59  p99.9 59  max 59
  total    n 90  p50 193  p90 301  p95 327  p99 604  p99.9 604  max 604
  judging  n 90  p50 8  p90 16  p95 19  p99 50  p99.9 50  max 50
VALID: the harness's total and judging lag within J 200000 µs at p99
```

Each operation is a step's kind, label and action; `all` is every step.

- **Counts**: steps read; their ends by outcome — expected, unexpected,
  unknown —, those skipped, observations orphaned; attempts, and their
  statuses by class; ends a second over the run's span.
- **Latency** runs from a step's planned start to its end, so a stand that
  holds the harness back shows in it rather than thinning the requests
  (no coordinated omission). The expected ends' latency is apart: fast
  refusals would pull the percentiles down. An observation's latency runs
  from its cause's planned start: the time until its fact was seen.
- **Service** runs from a request's last byte sent to its answer's arrival.
- Percentiles are p50, p90, p95, p99, p99.9 and the max, in µs: each the top
  of its histogram bucket, never below the exact value, less than a 128th
  above it, exact under 256.

The harness's own lag has six rows — read, dispatch, handoff, source, total,
judging — and decides one thing: the run is valid if its journal is whole,
holds no fault, and its total and judging lags are within J (the profile's
`jitter`) at p99. An invalid run's latencies measure the harness as well as
the stand.

### Where it runs

- **A release build.** The library sets no profile, and a debug build's
  harness lags tens of milliseconds behind a slow stand.
- **Linux.** The descriptors' soft limit is raised (`Descriptors::raise`);
  a runtime's park is told by its thread's context switches (elsewhere the
  lag is over-counted); the memory limit is read from cgroup v2.
- **A cgroup of its own, when the plan needs one.** A part no enforcer
  holds yet (`memory::unheld`; today the pool) is held by the process's own
  cgroup with a finite `memory.max`, or `fit` refuses the plan
  (`Inadmissible::Scope`); for instance
  `systemd-run --user --scope -p MemoryMax=2G <host>`.

### A host's tests

Feature `testing` gives a test what a run's stages would: `clock::VirtualClock`,
virtual time moved only when every task is idle; `run::admitted`, `fit` and
`admit` in one call with no lags; `run::Ready::assumed`, the stages assumed;
`source::Records` for records in memory and `sink::Lines` for a journal in
memory. `tests/realclock.rs`'s `a_generated_log_runs_over_loopback_into_its_report`
is the whole chain in one test: a log the engine generates, validated, run
over loopback against a stub, its journal folded into the report.

## Modules

- `bus` — the bus (ADR-0054 decision 25): the host's `BusStand` (a channel's
  topic, a message enveloped and sealed, a message read decoded to its facts)
  and the library's `Broker`; `BusCarrier` — a publish one attempt, never
  resent; an observation armed under its cause's key, ended by its fact; its
  gates after the stand's, the producer made ready (`bus.producing`), the
  reader positioned (`bus.positioned`) — each on the channels the plan's
  validator derived, the carrier made of the plan (ADR-0055 decisions 3 and
  7), a step outside them the harness's (`bus.channel`).
- `clock` — the one clock: a real one from T0, its sleeps a timed wait on a
  thread of its own; a virtual one (feature `testing`) moved only when every
  task is idle.
- `stamps` — the frontier under its lock: every report of an attempt a clock
  read and a push under it; an attempt dropped unended a harness fault.
- `run` — the machine's loop, `sim`'s with time read from the clock; `fit`
  and `admit` before it.
- `stages` — before T0: the judging measured, the stand's gates, the
  journal's header.
- `kafka` (feature `kafka`) — the library's broker over Kafka, each client
  made of its role's `Settings` — the host's brokers and keys, a key the
  library owns refused, each property known by what librdkafka makes of it
  (ADR-0055 decision 4): a producer as the ones a plan stands for, not
  idempotent, that lingers not, its delivery timeout the published channels'
  bound (decision 6), made ready before T0 on the channels the plan publishes
  — every topic's leaders known, their connections up —; a reader of its own
  thread on the channels the plan observes alone, its group under the host's
  prefix proven before T0 (decision 5), assigned at its topics' ends,
  committing nothing; both tried until the gate's deadline (ADR-0054 decision
  25, K3h).
- `memory`, `sample` — what a run holds, priced before T0 and sampled while
  it runs (ADR-0054 decision 22).
- `rest` — the REST carrier: an attempt over hyper's own HTTP/1.1 connection,
  its bytes counted (`Sent` at the last), pooled by source and endpoint; its
  looks around the deadline, each a verified turn of its runtime's driver
  (`turn`).
- `decorate` — the host's decorator: what only it can mint, once an attempt.
- `facts` — the facts a run reads off the bus and the observations awaiting
  them, by key: a pure table, a fact read before its observation arms held
  for the arm's race (ADR-0054 decision 25).
- `tcp`, `live` — the library's TCP egress, a source bound to its own address;
  the live composition, a `current_thread` runtime per source.
- `source`, `carrier`, `stand` — the ports: the log's lines, what carries an
  attempt, and the stand's routes and connections.
- `sink` — the journal: a run's written by a thread of its own to the host's
  output, its channel built from what admission holds (ADR-0054 decision 22).
