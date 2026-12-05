//! K2b-7e-6b-2b of ADR-0047: a frontier's drain moves what it releases into
//! the machine's queue, never copies it — a burst's inputs held once, not
//! twice —; a drain with nothing due allocates nothing, and one with a few due
//! over many held pops them, splitting nothing. A binary of its own: the
//! allocator counts the whole process.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use ascetic_ddd_scheduler::frontier::Frontier;
use ascetic_ddd_scheduler::machine::{Input, Judgement, Seen};
use ascetic_ddd_scheduler::order::Ordered;

/// The system allocator, counting the bytes it holds and their peak.
struct Counting;

static NOW: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    CALLS.fetch_add(1, Relaxed);
    let now = NOW.fetch_add(by, Relaxed).saturating_add(by);
    PEAK.fetch_max(now, Relaxed);
}

// SAFETY: every call goes to the system allocator unchanged; this only counts
// the sizes it was asked for.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grew(layout.size());
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract, passed on.
        unsafe { System.dealloc(p, layout) };
        NOW.fetch_sub(layout.size(), Relaxed);
    }

    /// The new size counted before the old is let go: a block moved holds
    /// both at once.
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: the caller's contract, passed on.
        let q = unsafe { System.realloc(p, layout, size) };
        if !q.is_null() {
            grew(size);
            NOW.fetch_sub(layout.size(), Relaxed);
        }
        q
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// `n` attempts each sent, arrived and judged at `at`: three inputs a step
/// for the drain at `at`.
fn burst(n: u64, at: u64) -> Frontier {
    let mut f = Frontier::new();
    for line in 2..n + 2 {
        assert!(f.open(at, line, 1, at + 10_000_000).is_none());
    }
    for line in 2..n + 2 {
        f.sent(at, line, 1).unwrap();
        let h = f.arrived(at, line, 1).unwrap();
        f.ended(h, Judgement::Expected(vec![]), Seen::default(), at)
            .unwrap();
    }
    f
}

#[test]
fn a_drain_moves_what_it_releases() {
    // Nothing due yet: nothing allocated.
    let mut f = burst(1_025, 10);
    let before = NOW.load(Relaxed);
    PEAK.store(before, Relaxed);
    let none = f.drain(9, true);
    assert!(none.is_empty());
    assert_eq!(
        PEAK.load(Relaxed) - before,
        0,
        "a drain with nothing due allocated"
    );
    drop(none);
    drop(f);
    // A few due over many held — one, and as many as are popped one at a
    // time —: popped, the tree not split, one allocation for them.
    for few in [1u64, 32] {
        let mut q = Ordered::new();
        for line in 2..few + 2 {
            q.push(1, Input::Arrived { line, attempt: 1 });
        }
        for line in 2..10_002 {
            q.push(2, Input::Arrived { line, attempt: 1 });
        }
        let calls = CALLS.load(Relaxed);
        let released = q.release(1);
        assert_eq!(
            CALLS.load(Relaxed) - calls,
            1,
            "a release of {few} over 10,000 allocated more than its few"
        );
        assert_eq!(released.into_iter().count() as u64, few);
    }
    // A burst of 3n inputs, just past a power of two, moved into a queue:
    // held once while it moves — what a copy would hold twice.
    let mut f = burst(32_769, 10);
    let mut q = Ordered::new();
    let before = NOW.load(Relaxed);
    PEAK.store(before, Relaxed);
    let calls = CALLS.load(Relaxed);
    let released = f.drain(10, true);
    // Under the lock its callers hold: the few popped, the rest moved, no
    // tree split.
    assert_eq!(
        CALLS.load(Relaxed) - calls,
        1,
        "a burst's drain allocated more than its few"
    );
    for (at, input) in released {
        q.push(at, input);
    }
    let (after, peak) = (NOW.load(Relaxed), PEAK.load(Relaxed));
    drop(f);
    let held = NOW.load(Relaxed);
    drop(q);
    let queue = held - NOW.load(Relaxed);
    let over = peak - before.max(after);
    eprintln!("MEASURED a burst's drain: {over} B over the larger side, the queue {queue} B");
    assert!(
        over * 10 <= queue,
        "a burst's drain held {over} B beside its {queue} B: a copy"
    );
}
