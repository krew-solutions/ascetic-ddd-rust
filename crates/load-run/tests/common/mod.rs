//! What the shell's tests share: `sim`'s scripted handler as a carrier.

use std::future::Future;
use std::sync::Arc;

use ascetic_ddd_command_log::record::{Header, Record};
use ascetic_ddd_faker::{Key, Seed};
use ascetic_ddd_load_run::carrier::Carrier;
use ascetic_ddd_load_run::clock::Clock;
use ascetic_ddd_load_run::stamps::Attempt;
use ascetic_ddd_scheduler::machine::Seen;
use ascetic_ddd_scheduler::sim;

pub type Script = dyn Fn(u64, u32, &Record) -> sim::Attempt + Send + Sync;

/// `s` with a carrier's conduct past the deadline drawn for each attempt
/// (`sim`'s `Conduct`, ADR-0047 K2b-7e-6b-2d), by `seed` and `log`.
#[allow(dead_code)] // the differentials', not every binary's that shares this
pub fn conducted(s: Arc<Script>, seed: u64, log: &str, jitter: u64) -> Arc<Script> {
    let root = Key::root(Seed(seed)).child("conduct").child(log);
    Arc::new(move |line, attempt, r| sim::Attempt {
        conduct: conduct(&root.at(line).at(u64::from(attempt)), jitter),
        ..s(line, attempt, r)
    })
}

/// One attempt's conduct, drawn by `k`, its jitter `j`: half take nothing
/// past the deadline; the rest a closing look due at D + 1 and an earlier
/// look due at D − J/2 or none, each begun late by a drawn lateness — up to
/// three jitters, past the pool's allowance: a carrier that does not
/// conform, journaled as it is. No decoration: the scripted carrier has none.
#[allow(dead_code)] // the differentials', not every binary's that shares this
pub fn conduct(k: &Key, j: u64) -> sim::Conduct {
    let draw = |label: &str, m: u64| k.child(label).unit().raw() % m;
    if draw("takes", 2) == 0 {
        return sim::Conduct::default();
    }
    let late = |label: &str| [0, 1, j / 2, j, j + 1, 3 * j][draw(label, 6) as usize];
    let signed = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let looked = (draw("looks", 3) != 0).then(|| signed(late("looked late")) - signed(j / 2));
    let closing = 1 + late("closing late") + looked.map_or(0, |l| l.max(0).unsigned_abs());
    sim::Conduct {
        looked,
        closing,
        decorated: false,
    }
}

/// `sim`'s scripted handler as a carrier: the same instants, the same
/// judgements, reported through the attempt — each judged in `judging` µs of
/// its clock, nothing held meanwhile (ADR-0047 decision 23), as `sim`'s
/// `run_judging` judges it.
pub struct Scripted {
    pub script: Arc<Script>,
    pub judging: Arc<dyn Fn(u64, u32) -> u64 + Send + Sync>,
}

impl Scripted {
    pub fn new(script: Arc<Script>) -> Scripted {
        Scripted {
            script,
            judging: Arc::new(|_, _| 0),
        }
    }
}

impl<C: Clock> Carrier<C> for Scripted {
    fn sockets(&self) -> Option<u64> {
        None
    }

    fn carries(&self, _: &Header) -> Result<(), String> {
        Ok(())
    }

    fn needs(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
        _: u32,
    ) -> Result<ascetic_ddd_load_run::carrier::Needs, String> {
        Ok(ascetic_ddd_load_run::carrier::Needs::Nothing)
    }

    fn source_costs(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
        _: u32,
    ) -> Result<ascetic_ddd_load_run::carrier::SourceCosts, String> {
        Ok(ascetic_ddd_load_run::carrier::SourceCosts::NOTHING)
    }

    fn attempts(
        &self,
        _: &ascetic_ddd_command_log::validate::Peaks,
    ) -> Result<ascetic_ddd_load_run::carrier::AttemptCosts, ascetic_ddd_load_run::carrier::Unstated>
    {
        Ok(ascetic_ddd_load_run::carrier::AttemptCosts::NOTHING)
    }

    fn gate_bytes(&self) -> ascetic_ddd_load_run::stand::GateBytes {
        ascetic_ddd_load_run::stand::GateBytes::NONE
    }

    fn probe(
        &self,
        _: u32,
        _: std::sync::Arc<C>,
        _: u64,
    ) -> impl std::future::Future<Output = Vec<ascetic_ddd_load_run::carrier::Unprobed>> + Send + 'static
    {
        std::future::ready(Vec::new())
    }

    fn carry(&self, mut a: Attempt<C>) -> impl Future<Output = ()> + Send + 'static {
        let script = self.script.clone();
        let judging = self.judging.clone();
        async move {
            let s = script(a.line(), a.attempt(), a.record());
            let judging = judging(a.line(), a.attempt());
            let sent = a.dispatched().saturating_add(s.sent_after);
            // An attempt whose bytes never left is answered by nobody: past
            // its deadline, its closing report, as `sim` draws it (decision
            // 19).
            if sent >= a.deadline() {
                a.clock().sleep_until(a.deadline().saturating_add(1)).await;
                let report = sim::drawn_unsent(a.line(), a.attempt(), a.dispatched());
                a.left(report);
                return;
            }
            // The loop alone decorates a hand-off here, as in `sim`'s scripted
            // handler.
            assert!(
                !s.conduct.decorated,
                "the scripted carrier decorates no hand-off"
            );
            let deadline = a.deadline();
            // In time, or past the deadline by its closing look (`sim`'s
            // `Conduct`, ADR-0047 K2b-7e-6b-2d).
            let taken = s
                .answer_after
                .map(|d| sent.saturating_add(d))
                .filter(|&t| t <= deadline.saturating_add(s.conduct.closing));
            // Its earlier look, if before the answer it takes: where the answer
            // is known absent, in the order of its instants.
            let look = s
                .conduct
                .looked
                .and_then(|o| deadline.checked_add_signed(o))
                .filter(|&l| taken.is_some_and(|t| l < t));
            let nothing = || std::future::ready(None::<()>);
            if let Some(l) = look.filter(|&l| l < sent) {
                a.clock().sleep_until(l).await;
                a.look_with(nothing()).await;
            }
            a.clock().sleep_until(sent).await;
            a.sent();
            if let Some(l) = look.filter(|&l| l >= sent) {
                a.clock().sleep_until(l).await;
                a.look_with(nothing()).await;
            }
            match taken {
                Some(t) => {
                    a.clock().sleep_until(t).await;
                    a.arrived();
                    if judging > 0 {
                        let until = a.clock().now().saturating_add(judging);
                        a.clock().sleep_until(until).await;
                    }
                    let seen = Seen {
                        after: s.after,
                        code: s.code,
                        ..Seen::default()
                    };
                    a.ended(s.judgement, seen);
                }
                // Left at its closing look, due at `deadline + 1` or later
                // (K2b-7e-6b-2d-3).
                None => {
                    let closing = deadline.saturating_add(s.conduct.closing.max(1));
                    a.clock().sleep_until(closing).await;
                    a.look_with(nothing()).await;
                    a.unanswered();
                }
            }
        }
    }
}
