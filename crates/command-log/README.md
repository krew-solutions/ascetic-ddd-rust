# ascetic-ddd-command-log

The planned steps of a load, in the order of their planned time (ADR-0053): what
a generation writes and a load run replays.

**Status: stage 2 built.** Done: the record model and the canonical byte form
(slice C1); templates, the rendering of holes and the splice (C2); the
validator (C3); the generation engine (C4); the offered-load rules (C5).

## A log

A log is JSON Lines: a header, one line a planned step, a trailer.

- **A step** is a command or an observation, identified from identity alone
  (subject, label, occurrence), planned at a time, ordered by its edges: what
  must happen first, a barrier over a wave, the step before it on its stream.
- **A value the generation cannot know is a hole** beside the bytes it fills:
  rendered at replay from the run's namespace and a subject — key material
  from the run's secret instead, which never leaves the run's memory —
  captured from an earlier step's outcome, or a time.
- **One byte form.** Fields in their declared order, no whitespace; integers
  that can pass 2⁵³ as strings; bytes as base64. A reader re-encodes every line
  and refuses one that differs.
- **A trailer** carries the number of steps and the SHA-256 of every line before
  it: a truncated log is refused, never replayed as a shorter run.

## A template

A host serialises its typed message — a DTO from its OpenAPI, a prost message —
as it always does, with a sentinel from `template::Template` in each field a
hole fills: a valid value of that field's type, so the message holds it. The
template finds each sentinel once in the bytes and records its span. At replay,
`render::fill` splices each span's value: an id rendered from the run's
namespace and the subject, a time, a captured value.

## The validator

`validate::validate` reads a log once, in memory bounded by the window, and
reports every rule a line breaks: order, unique step ids, edges within the
window, barrier counts, the order of a captured slot's writers and readers,
streams and their gaps, spans, ids against the stand's profile, operations,
deviations. What only the host knows — whether a span is its field, which
dependencies its domain requires — it asks through `validate::Host`. An
independent reference, `vectors/reference.py`, decides the same rules from their
definitions and agrees with it on a corpus of random logs and their mutants.

## The engine

`engine::generate` runs units of identity — a population family, a scope, an
index range — on any number of threads. Each unit emits its steps in any order;
the engine buckets them by time cell, spills sorted runs past a byte budget,
and merges each cell by `(at, StepId)` into the log. Neither the threads, the
budget, the cells nor the units' order changes a byte; two steps with one
`(at, StepId)` fail the generation.

## Offered load

An operation's limits are in the header: a token bucket, the counter it shares
(`bucket`) and what it counts by — every call, the source a call is sent from,
or the value at a place the server reads (a path parameter, a query parameter,
a header, a body field, the caller's credential). The validator refuses a log
whose planned arrivals — calls, and every poll a REST observation implies up to
its timeout, at the interval its probe carries; a bus observation polls nothing
(ADR-0055 decision 1) — would exceed a bucket under the client side's jitter and with a
reserve left, and a call that gives no value for a limit (`rate::value`,
`rate::Curve`).

## At scale

A log file may be one zstd stream of its lines (`Compression`, level 1 by
default): its lines, trailer and digest are the same, and `open` tells it by
its bytes. The engine spills compressed runs into a directory of its own,
removed on every exit; merges stay within the open-file limit; a merge that
would not fit the disk, or a spill in memory, is refused before the first line.
A `Progress` observer in `Config` hears each unit and each cell merged.

## A run with no log

`live::dry` generates the plan into a bounded pipe, validates it as it comes,
and writes a `Commitment` — the header's digest, a SHA-256 prefix digest a
chunk, the emitted count and digest, the trailer's digest — only for a clean
report. `live::live` generates the plan again and releases it chunk by chunk,
each only once its prefix digest matches: a stale commitment or a different
emission is refused before a line is written. A persisted log validated by
`live::commit_file` leaves the same commitment, and `live::replay` reads it
through the same check, `live::Verified`.

## The validator's memory

One clock, the read cursor (the running maximum of `at`), behind which the
window is measured and evicted exactly. Step ids and stream messages go to
sorted runs past `Limits::memory` and are decided at the end; the window,
keyed by digests, holds what a run would hold, and every hot part is held to
`Limits::hot`, past which the pass fails by name rather than grow.

## The binding rule

`window::Window` is the rule by which a dependency names an earlier step,
decided when its line is read: the validator checks a log by it, and the
scheduler binds by it.

## An answer's JSON

`json::parse` is the crate's own reader of what a stand answers (ADR-0054
decision 15): strict RFC 8259, a document unreadable on half of a surrogate
pair, a member named twice, nesting past 128 or an exponent past 18 digits;
numbers kept as their text and equal by their decimal values; RFC 6901
pointers. serde_json is not used for answers: its number categories follow
its build's features, and a host's workspace may turn them on for every crate.

## A REST step's frame

`request::frame` builds what a REST step sends from its operation, its call
and `fills::Fills` — the namespace, the run's secret, the run's start, the
frame's first send and the captured values (ADR-0054 decision 15): the path
template's literals verbatim and its values percent-encoded, the query in
order, the planned headers checked and none of them reserved, the body's spans
filled. `request::check` is its static half, for the validator. No `Debug` of a
fill, a frame or a captured value shows a secret or a captured value.
