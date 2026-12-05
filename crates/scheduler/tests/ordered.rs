//! The ordered buffer's release (ADR-0047 K2b-7e-6b-2b): what it moves out at
//! a watermark is exactly what popping to it would take, in its order, and the
//! rest is left as it was — the few it pops and the rest it moves out whole
//! alike, whatever the watermark, `u64::MAX` included.

use ascetic_ddd_scheduler::machine::{Input, Judgement, Seen};
use ascetic_ddd_scheduler::order::Ordered;
use proptest::prelude::*;

/// An input of a kind but a line's, on a line from a few.
fn input(kind: u8, line: u64) -> Input {
    match kind {
        0 => Input::Sent {
            line,
            attempt: 1,
            decorated: 0,
            handed: 0,
            connected: 0,
            lag: 0,
        },
        1 => Input::Arrived { line, attempt: 1 },
        2 => Input::Ended {
            line,
            attempt: 1,
            judgement: Judgement::Unknown,
            seen: Seen::default(),
            arrived: 0,
        },
        _ => Input::Wake,
    }
}

fn popped(q: &mut Ordered, watermark: u64) -> Vec<(u64, Input)> {
    std::iter::from_fn(|| q.pop(watermark)).collect()
}

proptest! {
    /// Due inputs from none to past what a release pops one at a time, a rest
    /// not due beside them, pushed interleaved, ties of stamp, line and kind
    /// among them.
    #[test]
    fn a_release_takes_what_popping_would(
        watermark in prop_oneof![Just(0u64), 1u64..4, Just(u64::MAX - 1), Just(u64::MAX)],
        due in prop::collection::vec((0u64..4, 0u8..4, 2u64..5), 0..80),
        rest in prop::collection::vec((1u64..4, 0u8..4, 2u64..5), 0..40),
        after in (0u64..8, 0u8..4, 2u64..5),
    ) {
        let (mut a, mut b) = (Ordered::new(), Ordered::new());
        let mut push = |at: u64, kind: u8, line: u64| {
            a.push(at, input(kind, line));
            b.push(at, input(kind, line));
        };
        for i in 0..due.len().max(rest.len()) {
            if let Some(&(back, kind, line)) = due.get(i) {
                push(watermark.saturating_sub(back), kind, line);
            }
            if let Some(&(on, kind, line)) = rest.get(i) {
                push(watermark.saturating_add(on), kind, line);
            }
        }
        let taken = popped(&mut a, watermark);
        let released = b.release(watermark);
        prop_assert_eq!(released.is_empty(), taken.is_empty());
        let released: Vec<(u64, Input)> = released.into_iter().collect();
        prop_assert_eq!(&released, &taken);
        // The rest as it was, a push after the release ordered alike.
        let (at, kind, line) = after;
        a.push(at, input(kind, line));
        b.push(at, input(kind, line));
        prop_assert_eq!(popped(&mut b, u64::MAX), popped(&mut a, u64::MAX));
    }
}

/// At `u64::MAX` nothing is past the watermark: everything is released, past
/// the few popped one at a time, inputs stamped there too.
#[test]
fn a_release_at_the_last_instant_takes_everything() {
    let mut q = Ordered::new();
    for line in 2..42 {
        q.push(3, input(1, line));
        q.push(u64::MAX, input(2, line));
    }
    let released: Vec<u64> = q.release(u64::MAX).into_iter().map(|(at, _)| at).collect();
    assert_eq!(released.len(), 80);
    assert_eq!(released.iter().filter(|at| **at == u64::MAX).count(), 40);
    assert!(q.is_empty());
}
