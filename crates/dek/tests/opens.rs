//! The opening end (ADR-0039 slice 4), through the stage, on a paused
//! clock: each wrapped key unwrapped once for its waiters, an open waiting
//! no longer than the opening's own wait, a key gone told before any key
//! held unless the sentinel says the KMS lost its keys, a refused wrapped
//! key remembered, a key wiped at its end, and the bus's verdicts.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ascetic_ddd_bus::{
    BoxError, Check, Dependencies, Dependency, Dependent, Message, Permanent, Scope as BusScope,
    Stage, Unavailable,
};
use ascetic_ddd_dek::stage::{MESSAGE_ID, TENANT_ID};
use ascetic_ddd_dek::{
    ByDestination, EnvelopeStage, Opening, Sealing, SealingParameters, Unroutable, causes,
};
use ascetic_ddd_kms::{Error, Key, KeyManagementService};
use ascetic_ddd_session::testing::{MemorySession, MemorySessionPool};
use ascetic_ddd_session::{SessionError, SessionPool};
use tokio::time::{advance, sleep};

const SENTINEL: &str = "sentinel";

/// What an unwrap answers.
#[derive(Clone, Copy, Debug)]
enum Unwrap {
    Key,
    Gone,
    Forbidden,
    Unreachable,
    /// A failure the KMS did not explain nor the stage attribute.
    Unexplained,
}

/// A KMS whose draws make a key whose wrapped form is itself, and whose
/// unwraps follow a script, after a latency, counted by wrapped key; the
/// sentinel's key there or not.
struct Scripted {
    unwraps: Mutex<VecDeque<Unwrap>>,
    latency: Mutex<Duration>,
    counted: Mutex<HashMap<Vec<u8>, u32>>,
    sentinel_there: AtomicBool,
    /// The sentinel's read fails: whether it is there cannot be told.
    sentinel_unreadable: AtomicBool,
    sentinel_reads: AtomicU32,
    drawn: AtomicU32,
    /// Wrapped keys whose unwrap never answers.
    hung: Mutex<HashSet<Vec<u8>>>,
}

impl Scripted {
    fn new(script: impl IntoIterator<Item = Unwrap>) -> Arc<Self> {
        Arc::new(Scripted {
            unwraps: Mutex::new(script.into_iter().collect()),
            latency: Mutex::new(Duration::from_millis(10)),
            counted: Mutex::new(HashMap::new()),
            sentinel_there: AtomicBool::new(true),
            sentinel_unreadable: AtomicBool::new(false),
            sentinel_reads: AtomicU32::new(0),
            drawn: AtomicU32::new(0),
            hung: Mutex::new(HashSet::new()),
        })
    }

    fn unwraps(&self) -> u32 {
        self.counted.lock().unwrap().values().sum()
    }
}

#[derive(Clone)]
struct Kms(Arc<Scripted>);

impl KeyManagementService<MemorySession> for Kms {
    async fn encrypt_dek(&self, _: &MemorySession, _: &str, dek: &Key) -> Result<Vec<u8>, Error> {
        Ok(dek.as_bytes().to_vec())
    }

    /// The sentinel's key read: there or not.
    async fn key_exists(&self, _: &MemorySession, tenant_id: &str) -> Result<bool, Error> {
        if tenant_id == SENTINEL {
            self.0.sentinel_reads.fetch_add(1, Ordering::SeqCst);
            if self.0.sentinel_unreadable.load(Ordering::SeqCst) {
                return Err(Error::Session(SessionError::Acquire("down".into())));
            }
            return Ok(self.0.sentinel_there.load(Ordering::SeqCst));
        }
        Ok(true)
    }

    async fn decrypt_dek(
        &self,
        _: &MemorySession,
        tenant_id: &str,
        wrapped: &[u8],
    ) -> Result<Key, Error> {
        *self
            .0
            .counted
            .lock()
            .unwrap()
            .entry(wrapped.to_vec())
            .or_default() += 1;
        if self.0.hung.lock().unwrap().contains(wrapped) {
            sleep(Duration::from_secs(3_600)).await;
        }
        let latency = *self.0.latency.lock().unwrap();
        sleep(latency).await;
        let answer = self
            .0
            .unwraps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Unwrap::Key);
        match answer {
            Unwrap::Key => Ok(Key::new(wrapped.to_vec())),
            Unwrap::Gone => Err(Error::KekNotFound {
                tenant_id: tenant_id.to_owned(),
                key_version: None,
            }),
            Unwrap::Forbidden => Err(Error::Forbidden {
                tenant_id: tenant_id.to_owned(),
                operation: "decrypt",
            }),
            Unwrap::Unreachable => Err(Error::Session(ascetic_ddd_session::SessionError::Acquire(
                "down".into(),
            ))),
            Unwrap::Unexplained => {
                Err(Error::Session(ascetic_ddd_session::SessionError::Abandoned))
            }
        }
    }

    async fn generate_dek(
        &self,
        _: &MemorySession,
        tenant_id: &str,
    ) -> Result<(Key, Vec<u8>), Error> {
        if tenant_id == SENTINEL {
            // The opening end's service only unwraps on the channel: its
            // policy refuses a draw (the host's ADR-0071 decision 4).
            return Err(Error::Forbidden {
                tenant_id: tenant_id.to_owned(),
                operation: "datakey",
            });
        }
        let n = self.0.drawn.fetch_add(1, Ordering::SeqCst) + 1;
        let mut key = vec![0u8; 32];
        key[..4].copy_from_slice(&n.to_be_bytes());
        Ok((Key::new(key.clone()), key))
    }

    async fn rewrap_dek(
        &self,
        _: &MemorySession,
        _: &str,
        wrapped: &[u8],
    ) -> Result<Vec<u8>, Error> {
        Ok(wrapped.to_vec())
    }
}

type Tested = Arc<EnvelopeStage<MemorySessionPool, Kms>>;

/// A stage keeping each key a minute, with the sentinel, waiting `wait`
/// for an unwrap.
fn stage(kms: &Arc<Scripted>, wait: Duration) -> Tested {
    let opening = Opening::fitted(Duration::from_secs(60), 64).with_wait(wait);
    Arc::new(
        EnvelopeStage::new(MemorySessionPool::new(), Kms(Arc::clone(kms)))
            .with_sentinel(SENTINEL)
            .opened(opening)
            .unwrap(),
    )
}

/// A message of `tenant`, sealed by `stage`, each `n` under a key of its
/// own.
async fn sealed(stage: &Tested, tenant: &str, n: u32) -> Message {
    stage
        .outbound(
            Message::new(format!("payload {n}").into_bytes())
                .with_header(TENANT_ID, tenant)
                .with_header(MESSAGE_ID, format!("m-{n}")),
        )
        .await
        .unwrap()
}

fn cause_of_permanent(result: &Result<Message, BoxError>) -> Option<&'static str> {
    result
        .as_ref()
        .err()
        .and_then(|error| error.downcast_ref::<Permanent>())
        .map(|permanent| permanent.cause().as_str())
}

fn unavailable(result: &Result<Message, BoxError>) -> &Unavailable {
    result
        .as_ref()
        .err()
        .and_then(|error| error.downcast_ref::<Unavailable>())
        .unwrap_or_else(|| panic!("unavailable: {result:?}"))
}

#[tokio::test(start_paused = true)]
async fn concurrent_opens_of_one_message_s_key_cost_one_unwrap() {
    let kms = Scripted::new([]);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let opens: Vec<_> = (0..12)
        .map(|_| {
            let (stage, message) = (Arc::clone(&stage), message.clone());
            tokio::spawn(async move { stage.inbound(message).await })
        })
        .collect();
    for open in opens {
        assert_eq!(open.await.unwrap().unwrap().payload(), b"payload 1");
    }
    assert_eq!(kms.unwraps(), 1, "one unwrap for every open");
    assert_eq!(stage.opening_held().keys, 1);
}

/// An unwrap slower than the opening's wait: the open is refused over the
/// stage, of the moment; the unwrap lands on its own, and the next open is
/// served without another.
#[tokio::test(start_paused = true)]
async fn an_unwrap_slower_than_the_wait_lands_for_the_next_open() {
    let kms = Scripted::new([]);
    *kms.latency.lock().unwrap() = Duration::from_secs(3);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let refused = stage.inbound(message.clone()).await;
    let told = unavailable(&refused);
    assert_eq!(
        (told.cause(), told.scope()),
        (causes::UNAVAILABLE, BusScope::Stage)
    );
    sleep(Duration::from_secs(2)).await;
    assert_eq!(
        stage.inbound(message).await.unwrap().payload(),
        b"payload 1"
    );
    assert_eq!(kms.unwraps(), 1);
}

/// A key gone is told, for good under `kms.gone`, to every open of the
/// tenant within its memory, one unwrap in all; while the sentinel's key is
/// there. With the sentinel's key gone too, it is the KMS's outage: of the
/// moment over the stage, never a tenant shredded.
#[tokio::test(start_paused = true)]
async fn a_key_gone_is_told_for_good_unless_the_sentinel_is_gone_too() {
    let kms = Scripted::new([Unwrap::Gone, Unwrap::Gone]);
    let stage = stage(&kms, Duration::from_secs(2));
    let first = sealed(&stage, "a", 1).await;
    let second = sealed(&stage, "a", 2).await;
    let other_tenant = sealed(&stage, "b", 3).await;
    assert_eq!(
        cause_of_permanent(&stage.inbound(first).await),
        Some("kms.gone")
    );
    assert_eq!(
        cause_of_permanent(&stage.inbound(second).await),
        Some("kms.gone"),
        "another key of the tenant, told without an unwrap"
    );
    assert_eq!(kms.unwraps(), 1);
    assert_eq!(
        cause_of_permanent(&stage.inbound(other_tenant).await),
        Some("kms.gone"),
        "another tenant shredded"
    );
    assert_eq!(
        kms.sentinel_reads.load(Ordering::SeqCst),
        1,
        "the sentinel drawn once per gone, for both"
    );
    assert_eq!(stage.opening_held().gone, 2);

    let kms = Scripted::new([Unwrap::Gone]);
    kms.sentinel_there.store(false, Ordering::SeqCst);
    let lost = self::stage(&kms, Duration::from_secs(2));
    let message = sealed(&lost, "a", 1).await;
    let refused = lost.inbound(message).await;
    assert_eq!(cause_of_permanent(&refused), None, "never shredded");
    assert_eq!(unavailable(&refused).scope(), BusScope::Stage);
}

/// A wrapped key the policy refuses to unwrap is the deployment's, never
/// the message's: held over the stage under `kms.forbidden`, never told
/// for good, and opened once the refusal is gone (seedwork ADR-0048,
/// amending ADR-0040 decision 3 for this one case). Red when a policy's
/// refusal parks the row.
#[tokio::test(start_paused = true)]
async fn a_wrapped_key_the_policy_refuses_is_held_not_parked() {
    let kms = Scripted::new([Unwrap::Forbidden]);
    let stage = stage(&kms, Duration::from_secs(2));
    let refused = sealed(&stage, "a", 1).await;
    let held = stage.inbound(refused.clone()).await;
    assert_eq!(cause_of_permanent(&held), None, "never for good");
    let held = unavailable(&held);
    assert_eq!(
        (held.cause().as_str(), held.scope()),
        ("kms.forbidden", BusScope::Stage)
    );
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(
        stage.inbound(refused).await.unwrap().payload(),
        b"payload 1"
    );
}

/// A KMS out of reach backs the tenant off: the next open is refused at
/// once, saying when to ask again, over the stage.
#[tokio::test(start_paused = true)]
async fn a_kms_out_of_reach_backs_the_tenant_off_and_says_when_to_ask_again() {
    let kms = Scripted::new([Unwrap::Unreachable]);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let first = stage.inbound(message.clone()).await;
    assert_eq!(unavailable(&first).scope(), BusScope::Stage);
    let again = stage.inbound(message).await;
    let told = unavailable(&again);
    assert!(
        told.retry_after()
            .is_some_and(|after| after > Duration::ZERO)
    );
    assert_eq!(kms.unwraps(), 1, "no unwrap while it backs off");
}

/// The open refused after a failure the KMS did not explain names that, by
/// the landing's own cause, not the KMS's unavailability: the operator's
/// remedy differs (seedwork ADR-0042 decision 9).
#[tokio::test(start_paused = true)]
async fn an_unexplained_failure_is_told_under_its_own_cause() {
    let kms = Scripted::new([Unwrap::Unexplained]);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let _ = stage.inbound(message.clone()).await;
    let again = stage.inbound(message).await;
    assert_eq!(unavailable(&again).cause().as_str(), "kms.unexplained");
}

/// A key leaves memory at its end on a quiet stage: the tick wipes it.
#[tokio::test(start_paused = true)]
async fn a_key_leaves_memory_at_its_end_on_a_quiet_stage() {
    let kms = Scripted::new([]);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    stage.inbound(message).await.unwrap();
    assert_eq!(stage.opening_held().keys, 1);
    advance(Duration::from_secs(61)).await;
    sleep(Duration::from_millis(1)).await;
    assert_eq!(stage.opening_held().keys, 0, "wiped at its end");
}

/// A caller dropped while it waits leaves nothing behind: the unwrap runs
/// on and lands, and the next open is served from it.
#[tokio::test(start_paused = true)]
async fn a_caller_dropped_while_it_waits_leaves_the_unwrap_running() {
    let kms = Scripted::new([]);
    *kms.latency.lock().unwrap() = Duration::from_secs(1);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let waiting = {
        let (stage, message) = (Arc::clone(&stage), message.clone());
        tokio::spawn(async move { stage.inbound(message).await })
    };
    sleep(Duration::from_millis(100)).await;
    waiting.abort();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(
        stage.inbound(message).await.unwrap().payload(),
        b"payload 1"
    );
    assert_eq!(kms.unwraps(), 1);
}

/// An unwrap that never answers is given up past its bound: its tenant backs
/// off, and the next open is refused at once, saying when to ask again.
#[tokio::test(start_paused = true)]
async fn an_unwrap_that_never_answers_is_given_up_past_its_bound() {
    let kms = Scripted::new([]);
    *kms.latency.lock().unwrap() = Duration::from_secs(3600);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "a", 1).await;
    let waited = stage.inbound(message.clone()).await;
    assert_eq!(
        unavailable(&waited).retry_after(),
        None,
        "it waited its wait"
    );
    // The opening's bound on an unwrap, five seconds, passes.
    sleep(Duration::from_secs(4)).await;
    let backing = stage.inbound(message).await;
    assert!(
        unavailable(&backing)
            .retry_after()
            .is_some_and(|after| after > Duration::ZERO),
        "given up, it backs off: {backing:?}"
    );
}

// What the opening end depends on, as the inbox's breaker asks it (seedwork
// ADR-0042 decision 1).

/// The headers of `message` alone: what the inbox hands a check of its head.
fn head_of(message: &Message) -> Message {
    message
        .headers()
        .iter()
        .fold(Message::new(Vec::new()), |head, (name, value)| {
            head.with_header(name.clone(), value.clone())
        })
}

/// A check of `stage`'s dependency, of `head` if given.
async fn check(stage: &Tested, head: Option<&Message>) -> Check {
    stage.dependency().check(head.map(head_of).as_ref()).await
}

/// A check judges a head's key as a cold open of its message does: opened is
/// served; refused, or gone with the sentinel there, is about the key and
/// asked nothing of the KMS; unavailable at the stage's scope — the KMS out of
/// reach, a failure unexplained, a key gone with the sentinel gone too or not
/// to be read, an answer past `draw` — is unserved under the same cause. An
/// answer later than the opening's wait and within `draw` is the one designed
/// difference: an open is refused, as the rows' wait says, and a check, bound
/// by `draw`, is served. Red when a check judges otherwise than a flight's
/// landing — the sentinel skipped, a refusal read as the KMS's, a late answer
/// read as down.
#[tokio::test(start_paused = true)]
async fn a_check_judges_a_head_s_key_as_a_cold_open_does() {
    struct Case {
        name: &'static str,
        unwrap: Unwrap,
        latency: Duration,
        sentinel: Option<bool>,
    }
    let ms = Duration::from_millis;
    let cases = [
        Case {
            name: "opened",
            unwrap: Unwrap::Key,
            latency: ms(10),
            sentinel: Some(true),
        },
        Case {
            name: "refused",
            unwrap: Unwrap::Forbidden,
            latency: ms(10),
            sentinel: Some(true),
        },
        Case {
            name: "gone, the sentinel there",
            unwrap: Unwrap::Gone,
            latency: ms(10),
            sentinel: Some(true),
        },
        Case {
            name: "gone, the sentinel gone",
            unwrap: Unwrap::Gone,
            latency: ms(10),
            sentinel: Some(false),
        },
        Case {
            name: "gone, the sentinel unread",
            unwrap: Unwrap::Gone,
            latency: ms(10),
            sentinel: None,
        },
        Case {
            name: "out of reach",
            unwrap: Unwrap::Unreachable,
            latency: ms(10),
            sentinel: Some(true),
        },
        Case {
            name: "unexplained",
            unwrap: Unwrap::Unexplained,
            latency: ms(10),
            sentinel: Some(true),
        },
        Case {
            name: "past the bound",
            unwrap: Unwrap::Key,
            latency: ms(6_000),
            sentinel: Some(true),
        },
    ];
    for case in cases {
        let script = || {
            let kms = Scripted::new([case.unwrap]);
            *kms.latency.lock().unwrap() = case.latency;
            kms.sentinel_there
                .store(case.sentinel == Some(true), Ordering::SeqCst);
            kms.sentinel_unreadable
                .store(case.sentinel.is_none(), Ordering::SeqCst);
            kms
        };
        let (cold, checked) = (
            stage(&script(), Duration::from_secs(2)),
            stage(&script(), Duration::from_secs(2)),
        );
        let message = sealed(&cold, "a", 1).await;
        let opened = cold.inbound(message.clone()).await;
        let expected = match &opened {
            Ok(_) => Check::Served,
            Err(error) if error.is::<Permanent>() => Check::Unasked,
            Err(error) => {
                let unavailable = error.downcast_ref::<Unavailable>().expect("an Unavailable");
                assert_eq!(unavailable.scope(), BusScope::Stage, "{}", case.name);
                Check::Unserved(unavailable.cause())
            }
        };
        assert_eq!(
            check(&checked, Some(&message)).await,
            expected,
            "{}",
            case.name
        );
    }
    // later than the wait, within `draw`
    let late = || {
        let kms = Scripted::new([Unwrap::Key]);
        *kms.latency.lock().unwrap() = Duration::from_secs(3);
        kms
    };
    let (cold, checked) = (
        stage(&late(), Duration::from_secs(2)),
        stage(&late(), Duration::from_secs(2)),
    );
    let message = sealed(&cold, "a", 1).await;
    assert_eq!(
        unavailable(&cold.inbound(message.clone()).await).scope(),
        BusScope::Stage
    );
    assert_eq!(check(&checked, Some(&message)).await, Check::Served);
}

/// The control: the last key the KMS opened by a call. A fresh opening end has
/// none, and a check with no head asks nothing; a flight's key opened is it;
/// it ages from that opening, asked again or not, and goes past `keep`; a
/// head's key a check opened becomes it. Red when the control is aged from its
/// last check, when it never ages, or when a check's head does not become it.
#[tokio::test(start_paused = true)]
async fn the_control_is_the_last_key_opened_by_a_call_aged_from_its_opening() {
    let kms = Scripted::new([]);
    let stage = stage(&kms, Duration::from_secs(2));
    assert_eq!(check(&stage, None).await, Check::Unasked, "no control yet");
    let message = sealed(&stage, "a", 1).await;
    stage.inbound(message).await.unwrap();
    assert_eq!(check(&stage, None).await, Check::Served, "the flight's key");
    advance(Duration::from_secs(50)).await;
    assert_eq!(check(&stage, None).await, Check::Served, "asked again");
    advance(Duration::from_secs(11)).await;
    assert_eq!(
        check(&stage, None).await,
        Check::Unasked,
        "past `keep` from its opening, its asking notwithstanding"
    );
    let other = sealed(&stage, "b", 2).await;
    assert_eq!(check(&stage, Some(&other)).await, Check::Served);
    assert_eq!(
        check(&stage, None).await,
        Check::Served,
        "the head's key, opened"
    );
}

/// A Tenant's key gone takes the control with it; and a key refused at the
/// stage's scope is what a check without a head asks, once opened no longer.
/// Red when a gone Tenant's key stays the control, or the refused key is not
/// asked.
#[tokio::test(start_paused = true)]
async fn the_control_goes_with_its_tenant_and_a_refused_key_is_asked_without_a_head() {
    let kms = Scripted::new([Unwrap::Key, Unwrap::Gone]);
    let stage = stage(&kms, Duration::from_secs(2));
    let (first, second) = (sealed(&stage, "a", 1).await, sealed(&stage, "a", 2).await);
    stage.inbound(first).await.unwrap();
    assert_eq!(
        cause_of_permanent(&stage.inbound(second).await),
        Some("kms.gone")
    );
    assert_eq!(
        check(&stage, None).await,
        Check::Unasked,
        "the control went with a"
    );
    let kms = Scripted::new([Unwrap::Unreachable]);
    let stage = self::stage(&kms, Duration::from_secs(2));
    let refused = sealed(&stage, "b", 1).await;
    assert_eq!(
        unavailable(&stage.inbound(refused).await).scope(),
        BusScope::Stage
    );
    let asked = kms.unwraps();
    assert_eq!(
        check(&stage, None).await,
        Check::Served,
        "the refused key, asked"
    );
    assert_eq!(kms.unwraps(), asked + 1);
    assert_eq!(check(&stage, None).await, Check::Served, "now the control");
}

/// `served` counts the keys the KMS opened for the rows by a call: a flight's,
/// not a key held, not a check's. Red when a hit or a check counts.
#[tokio::test(start_paused = true)]
async fn served_counts_the_keys_opened_for_the_rows_by_a_call() {
    let kms = Scripted::new([]);
    let stage = stage(&kms, Duration::from_secs(2));
    let dependency = stage.dependency();
    let message = sealed(&stage, "a", 1).await;
    stage.inbound(message.clone()).await.unwrap();
    stage.inbound(message.clone()).await.unwrap();
    assert_eq!(dependency.served(), 1, "one flight, one key held");
    assert_eq!(check(&stage, Some(&message)).await, Check::Served);
    assert_eq!(dependency.served(), 1, "a check is no row");
    assert_eq!(
        dependency.bound(),
        Duration::from_secs(5),
        "the opening's draw"
    );
    assert!(dependency.answers_for(causes::UNAVAILABLE));
    assert!(!dependency.answers_for(ascetic_ddd_bus::cause!("crm.unavailable")));
}

/// A check served hands no landing to a failing Tenant: its next open, in its
/// back-off, still reads the stage's scope, as nothing landed for the rows.
/// Red when a check's key lands in the opening's core.
#[tokio::test(start_paused = true)]
async fn a_check_hands_a_failing_tenant_no_landing() {
    let kms = Scripted::new([Unwrap::Unreachable]);
    let stage = stage(&kms, Duration::from_secs(2));
    let failing = sealed(&stage, "a", 1).await;
    assert_eq!(
        unavailable(&stage.inbound(failing.clone()).await).scope(),
        BusScope::Stage
    );
    let healthy = sealed(&stage, "b", 2).await;
    assert_eq!(check(&stage, Some(&healthy)).await, Check::Served);
    assert_eq!(
        unavailable(&stage.inbound(failing).await).scope(),
        BusScope::Stage,
        "a landing handed over by the check"
    );
}

/// A check asks its keys at once: one that never answers does not hold the
/// other's answer, whichever it is. Red when they are asked one after the
/// other.
#[tokio::test(start_paused = true)]
async fn a_check_is_served_by_whichever_key_opens_first() {
    for control_hangs in [true, false] {
        let kms = Scripted::new([]);
        let stage = stage(&kms, Duration::from_secs(2));
        let control = sealed(&stage, "a", 1).await;
        stage.inbound(control.clone()).await.unwrap();
        let head = sealed(&stage, "b", 2).await;
        // the scripted KMS wraps the nth key drawn as itself, n in its first
        // bytes: the control's the first, the head's the second
        let mut wrapped = vec![0u8; 32];
        wrapped[..4].copy_from_slice(&(if control_hangs { 1u32 } else { 2 }).to_be_bytes());
        kms.hung.lock().unwrap().insert(wrapped);
        let _ = &control;
        let began = tokio::time::Instant::now();
        assert_eq!(check(&stage, Some(&head)).await, Check::Served);
        assert!(
            began.elapsed() < Duration::from_secs(1),
            "the control hanging: {control_hangs}; served after {:?}",
            began.elapsed()
        );
    }
}

/// A pool that hands no session while it is starved.
struct Starvable(MemorySessionPool, Arc<AtomicBool>);

impl SessionPool for Starvable {
    type Session = MemorySession;

    async fn acquire(&self) -> Result<MemorySession, SessionError> {
        if self.1.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.0.acquire().await
    }
}

/// A check that had no session within its bound asked nothing: no evidence,
/// though the KMS is down. Red when a session never had reads as the KMS
/// unserved.
#[tokio::test(start_paused = true)]
async fn a_check_without_a_session_asks_nothing() {
    let kms = Scripted::new([]);
    let starved = Arc::new(AtomicBool::new(false));
    let stage = Arc::new(
        EnvelopeStage::new(
            Starvable(MemorySessionPool::new(), Arc::clone(&starved)),
            Kms(Arc::clone(&kms)),
        )
        .with_sentinel(SENTINEL)
        .opened(Opening::fitted(Duration::from_secs(60), 64))
        .unwrap(),
    );
    let message = stage
        .outbound(
            Message::new(b"payload".to_vec())
                .with_header(TENANT_ID, "a")
                .with_header(MESSAGE_ID, "m-1"),
        )
        .await
        .unwrap();
    stage.inbound(message).await.unwrap();
    kms.unwraps.lock().unwrap().extend([Unwrap::Unreachable; 4]);
    starved.store(true, Ordering::SeqCst);
    assert_eq!(stage.dependency().check(None).await, Check::Unasked);
    starved.store(false, Ordering::SeqCst);
    assert_eq!(
        stage.dependency().check(None).await,
        Check::Unserved(causes::UNAVAILABLE),
        "with a session, the KMS down is unserved"
    );
}

/// The log lines a test binary wrote, by the thread that wrote each.
static LOGGED: Mutex<Vec<(std::thread::ThreadId, String)>> = Mutex::new(Vec::new());

struct Logged;

impl log::Log for Logged {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        LOGGED
            .lock()
            .unwrap()
            .push((std::thread::current().id(), record.args().to_string()));
    }
    fn flush(&self) {}
}

/// A check's outcomes name no Tenant in a log line: the KMS's errors name
/// one, and a check keeps and logs none of their text (R11). Red when a check
/// logs an error it met.
#[tokio::test(start_paused = true)]
async fn a_check_names_no_tenant_in_the_log() {
    static LOGGER: Logged = Logged;
    let _ = log::set_logger(&LOGGER);
    log::set_max_level(log::LevelFilter::Trace);
    const TENANT: &str = "tenant-whose-name-is-private";
    for unwrap in [
        Unwrap::Gone,
        Unwrap::Forbidden,
        Unwrap::Unreachable,
        Unwrap::Unexplained,
    ] {
        for sentinel in [true, false] {
            let kms = Scripted::new([unwrap]);
            kms.sentinel_there.store(sentinel, Ordering::SeqCst);
            let stage = stage(&kms, Duration::from_secs(2));
            let message = sealed(&stage, TENANT, 1).await;
            let _ = check(&stage, Some(&message)).await;
        }
    }
    let this = std::thread::current().id();
    let named: Vec<String> = LOGGED
        .lock()
        .unwrap()
        .iter()
        .filter(|(thread, line)| *thread == this && line.contains(TENANT))
        .map(|(_, line)| line.clone())
        .collect();
    assert!(named.is_empty(), "{named:?}");
}

/// The dependencies an inbox is given, by destination, its key left aside:
/// destinations named apart from their channels, two sharing one channel's
/// stage sharing its dependency. Red when they are keyed by the channel, or
/// with the destination's key.
#[test]
fn the_dependencies_are_by_destination_without_its_key() {
    let kms = Scripted::new([]);
    let sealing = Sealing::over(
        Arc::new(MemorySessionPool::new()),
        ["chan-a", "chan-b"],
        SealingParameters::default(),
        |_: &str| Kms(Arc::clone(&kms)),
    );
    let opening = sealing
        .by_destination([
            ("inbox://in-a/the-key", "chan-a"),
            ("inbox://in-a2", "chan-a"),
            ("inbox://in-b", "chan-b"),
        ])
        .unwrap();
    let dependencies = opening.dependencies();
    let each: Vec<(&str, &Arc<dyn Dependency>)> = dependencies.iter().collect();
    let names: Vec<&str> = each.iter().map(|(d, _)| *d).collect();
    assert_eq!(names, ["inbox://in-a", "inbox://in-a2", "inbox://in-b"]);
    assert!(
        Arc::ptr_eq(each[0].1, each[1].1),
        "one channel, one dependency"
    );
    assert!(!Arc::ptr_eq(each[0].1, each[2].1));
}

/// A stage's dependency is one object for its opener's life, whichever way
/// it is reached — the stage itself, a sealing's map built twice, a stage
/// over it built twice — so that a subscription through any of them is no
/// conflict with another, and a subscription made again is none (seedwork
/// ADR-0044, S6). Red when the dependency is made anew at each call.
#[test]
fn a_stage_s_dependency_is_one_object_however_it_is_reached() {
    let kms = Scripted::new([]);
    let one = stage(&kms, Duration::from_secs(2));
    assert!(Arc::ptr_eq(&one.dependency(), &one.dependency()));
    let over = |destinations: [&str; 2]| ByDestination::over(Arc::clone(&one), destinations);
    let (first, second) = (
        over(["inbox://in-a/k1", "inbox://in-b"]),
        over(["inbox://in-a", "inbox://in-c"]),
    );
    let merged = first
        .dependencies()
        .merge(second.dependencies())
        .expect("one dependency, however reached");
    assert_eq!(
        merged.destinations().collect::<Vec<_>>(),
        ["inbox://in-a", "inbox://in-b", "inbox://in-c"]
    );
    assert!(
        merged
            .iter()
            .all(|(_, dependency)| Arc::ptr_eq(dependency, &one.dependency()))
    );

    let sealing = Sealing::over(
        Arc::new(MemorySessionPool::new()),
        ["chan-a"],
        SealingParameters::default(),
        |_: &str| Kms(Arc::clone(&kms)),
    );
    let map = || {
        sealing
            .by_destination([("inbox://in-a", "chan-a")])
            .unwrap()
    };
    map()
        .dependencies()
        .merge(map().dependencies())
        .expect("the sealing's map built twice declares one dependency");
}

/// The dependency is the opener's that opens, whichever builder made the
/// opener last: a sealing builds its stages opened, then with the sentinel
/// (seedwork ADR-0044). Red when a builder that makes a new opener keeps the
/// old one's dependency: its `served` would stay at none.
#[tokio::test(start_paused = true)]
async fn the_dependency_is_the_opener_s_that_opens() {
    let kms = Scripted::new([]);
    let stage: Tested = Arc::new(
        EnvelopeStage::new(MemorySessionPool::new(), Kms(Arc::clone(&kms)))
            .opened(Opening::fitted(Duration::from_secs(60), 64))
            .unwrap()
            .with_sentinel(SENTINEL),
    );
    let message = sealed(&stage, "a", 1).await;
    stage.inbound(message).await.unwrap();
    assert_eq!(stage.dependency().served(), 1);
}

/// Two destinations that differ by their key only, mapped to two channels,
/// are refused at construction: a row of either would open under one of
/// them; mapped to one channel they are one destination (seedwork ADR-0044,
/// S6). Red when the map keeps the last.
#[test]
fn two_destinations_differing_by_their_key_under_two_channels_are_refused() {
    let kms = Scripted::new([]);
    let sealing = Sealing::over(
        Arc::new(MemorySessionPool::new()),
        ["chan-a", "chan-b"],
        SealingParameters::default(),
        |_: &str| Kms(Arc::clone(&kms)),
    );
    let refused = sealing
        .by_destination([("inbox://in-a/k1", "chan-a"), ("inbox://in-a/k2", "chan-b")])
        .expect_err("refused");
    assert_eq!(
        refused,
        Unroutable::Ambiguous {
            destination: "inbox://in-a".to_owned()
        }
    );
    let one = sealing
        .by_destination([("inbox://in-a/k1", "chan-a"), ("inbox://in-a/k2", "chan-a")])
        .unwrap();
    assert_eq!(one.destinations().collect::<Vec<_>>(), ["inbox://in-a"]);
}

/// Whether a type states its dependencies, told by an ambiguity: a type that
/// is `Dependent` has two impls below, and the call in the test cannot pick.
trait Declaring<Which> {
    fn told() {}
}

impl<T: ?Sized> Declaring<()> for T {}

struct Declared;

impl<T: ?Sized + Dependent> Declaring<Declared> for T {}

/// The envelope stage of one channel states no dependency: it does not know
/// the destinations an inbox receives it under, and so cannot go in on an
/// inbox (seedwork ADR-0044, S5b). Red at compile time when it is given one.
#[test]
fn an_envelope_stage_states_no_dependency_of_its_own() {
    <EnvelopeStage<MemorySessionPool, Kms> as Declaring<_>>::told();
    // its twin, which does state them, is ambiguous and is not written here:
    // `<ByDestination as Declaring<_>>::told()` does not compile
    let _ = Dependencies::none();
}

/// A grammar of the tenants these tests admit: `ok-…`, and the sentinel.
fn admitted(tenant: &str) -> bool {
    tenant.starts_with("ok-") || tenant == SENTINEL
}

/// `message` with its `tenant_id` re-stamped `tenant`.
fn restamped(message: &Message, tenant: &str) -> Message {
    message
        .clone()
        .without_header(TENANT_ID)
        .with_header(TENANT_ID, tenant)
}

/// A tenant the stage's grammar refuses asks the KMS nothing at either end
/// or for the check's head (ADR-0051 decision 2), whatever the builders'
/// order: a seal is not drawn for, a message sealed under an admitted tenant
/// and re-stamped is not unwrapped, a head re-stamped is not asked; each
/// refused for good under `dek.malformed`. The unchanged message opens.
#[tokio::test(start_paused = true)]
async fn a_tenant_outside_the_grammar_asks_the_kms_nothing_at_either_end() {
    let kms = Scripted::new([Unwrap::Key, Unwrap::Key, Unwrap::Key]);
    let opening = || Opening::fitted(Duration::from_secs(60), 64).with_wait(Duration::from_secs(2));
    let built = |order: usize| -> Tested {
        let stage = EnvelopeStage::new(MemorySessionPool::new(), Kms(Arc::clone(&kms)));
        Arc::new(match order {
            0 => stage
                .with_tenants(admitted)
                .with_sentinel(SENTINEL)
                .opened(opening())
                .unwrap(),
            1 => stage
                .with_sentinel(SENTINEL)
                .opened(opening())
                .unwrap()
                .with_tenants(admitted),
            _ => stage
                .opened(opening())
                .unwrap()
                .with_tenants(admitted)
                .with_sentinel(SENTINEL),
        })
    };
    for order in 0..3 {
        let stage = built(order);
        let message = sealed(&stage, "ok-1", u32::try_from(order).unwrap()).await;

        // A head re-stamped, on a stage with no key opened yet: nothing asked.
        let (unwraps, reads) = (kms.unwraps(), kms.sentinel_reads.load(Ordering::SeqCst));
        check(&stage, Some(&restamped(&message, "bad"))).await;
        assert_eq!(kms.unwraps(), unwraps, "order {order}: the head was asked");
        assert_eq!(
            kms.sentinel_reads.load(Ordering::SeqCst),
            reads,
            "order {order}"
        );

        // The message re-stamped: refused for good, never unwrapped.
        let refused = stage.inbound(restamped(&message, "bad")).await;
        assert_eq!(
            cause_of_permanent(&refused),
            Some(causes::MALFORMED.as_str()),
            "order {order}"
        );
        assert_eq!(kms.unwraps(), unwraps, "order {order}: unwrapped");

        // A seal for a tenant refused: never drawn for.
        let drawn = kms.drawn.load(Ordering::SeqCst);
        let seal = stage
            .outbound(
                Message::new(b"payload".to_vec())
                    .with_header(TENANT_ID, "bad")
                    .with_header(MESSAGE_ID, "m-bad"),
            )
            .await;
        assert_eq!(
            cause_of_permanent(&seal),
            Some(causes::MALFORMED.as_str()),
            "order {order}"
        );
        assert_eq!(
            kms.drawn.load(Ordering::SeqCst),
            drawn,
            "order {order}: drawn for"
        );

        // The unchanged message opens.
        assert!(stage.inbound(message).await.is_ok(), "order {order}");
    }
}

/// A `dek` header longer than any wrapped key is refused for good before the
/// KMS and before the opening's memory, and a head carrying one is asked
/// nothing (ADR-0051 decision 2).
#[tokio::test(start_paused = true)]
async fn a_wrapped_key_past_its_width_asks_the_kms_nothing() {
    use base64::Engine as _;
    let kms = Scripted::new([Unwrap::Key]);
    let stage = stage(&kms, Duration::from_secs(2));
    let message = sealed(&stage, "ok-1", 1).await;
    let wide = message
        .clone()
        .without_header(ascetic_ddd_dek::stage::DEK)
        .with_header(
            ascetic_ddd_dek::stage::DEK,
            base64::engine::general_purpose::STANDARD
                .encode(vec![7u8; 2 * ascetic_ddd_dek::WRAPPED_KEY_WIDTH]),
        );
    check(&stage, Some(&wide)).await;
    let refused = stage.inbound(wide).await;
    assert_eq!(
        cause_of_permanent(&refused),
        Some(causes::MALFORMED.as_str())
    );
    assert_eq!(kms.unwraps(), 0);
    assert_eq!(stage.opening_held().entries, 0);
    assert!(stage.inbound(message).await.is_ok());
}

/// The library's grammar admits any text a tenant's id may be - the KMS's
/// adapter refuses one off its routes - and refuses the empty one and one
/// past the bus's width.
#[test]
fn the_library_s_grammar_admits_any_tenant_s_text() {
    let grammar = ascetic_ddd_dek::any_tenant();
    for admitted in ["t", "é", "x.y_z~", "00000000-0000-4000-8000-000000000001"] {
        assert!(grammar(admitted), "{admitted:?}");
    }
    assert!(!grammar(""));
    assert!(!grammar(&"a".repeat(129)));
    assert!(grammar(&"a".repeat(128)));
}

/// A sealing whose sentinel its own grammar refuses is refused up front.
#[test]
fn a_sentinel_outside_the_grammar_is_refused_up_front() {
    let kms = Scripted::new([]);
    let built = Sealing::over_paced(
        Arc::new(MemorySessionPool::new()),
        ["c"],
        ascetic_ddd_dek::SealingOptions::fitted(SealingParameters::default())
            .sentinel("not-admitted")
            .tenants(admitted),
        |_| Arc::new(()),
        |_| Kms(Arc::clone(&kms)),
    );
    assert!(built.is_err());
}

/// What a stage told, recorded; it reads the stage's state from inside each
/// telling when it knows the stage, so that a telling under a lock
/// deadlocks.
#[derive(Default)]
struct Told {
    opens: Mutex<Vec<ascetic_ddd_dek::OpenOutcome>>,
    waited: Mutex<Vec<Duration>>,
    unwraps: Mutex<
        Vec<(
            ascetic_ddd_dek::UnwrapOutcome,
            Option<ascetic_ddd_kms::Fault>,
            Duration,
        )>,
    >,
    sentinels: Mutex<Vec<(ascetic_ddd_dek::End, ascetic_ddd_dek::Sentinel)>>,
    malformed_seals: AtomicU32,
    stage: std::sync::OnceLock<std::sync::Weak<EnvelopeStage<MemorySessionPool, Kms>>>,
}

impl Told {
    fn read_the_stage(&self) {
        if let Some(stage) = self.stage.get().and_then(std::sync::Weak::upgrade) {
            let _ = stage.opening_state();
            let _ = stage.opening_held();
        }
    }

    fn opens(&self) -> Vec<ascetic_ddd_dek::OpenOutcome> {
        self.opens.lock().unwrap().clone()
    }

    fn unwraps(&self) -> Vec<ascetic_ddd_dek::UnwrapOutcome> {
        self.unwraps
            .lock()
            .unwrap()
            .iter()
            .map(|(outcome, ..)| *outcome)
            .collect()
    }
}

impl ascetic_ddd_dek::SealingObserver for Told {
    fn on_malformed(&self) {
        self.malformed_seals.fetch_add(1, Ordering::SeqCst);
    }
}

impl ascetic_ddd_dek::OpeningObserver for Told {
    fn on_open(&self, open: &ascetic_ddd_dek::OpenTold) {
        self.read_the_stage();
        self.opens.lock().unwrap().push(open.outcome);
        self.waited.lock().unwrap().push(open.waited);
    }

    fn on_unwrap(&self, unwrap: &ascetic_ddd_dek::Unwrapped) {
        self.read_the_stage();
        self.unwraps
            .lock()
            .unwrap()
            .push((unwrap.outcome, unwrap.failure, unwrap.elapsed));
    }
}

impl ascetic_ddd_dek::SentinelObserver for Told {
    fn on_sentinel(&self, end: ascetic_ddd_dek::End, read: ascetic_ddd_dek::Sentinel) {
        self.read_the_stage();
        self.sentinels.lock().unwrap().push((end, read));
    }
}

/// A stage told to `told`, built in `order`, with the sentinel or not.
fn told_stage(kms: &Arc<Scripted>, told: &Arc<Told>, order: usize, sentinel: bool) -> Tested {
    let opening = Opening::fitted(Duration::from_secs(60), 64).with_wait(Duration::from_secs(2));
    let observer = Arc::clone(told) as Arc<dyn ascetic_ddd_dek::StageObserver>;
    let stage = EnvelopeStage::new(MemorySessionPool::new(), Kms(Arc::clone(kms)));
    let with = |stage: EnvelopeStage<MemorySessionPool, Kms>| {
        if sentinel {
            stage.with_sentinel(SENTINEL)
        } else {
            stage
        }
    };
    Arc::new(match order {
        0 => with(stage.observed_by(observer)).opened(opening).unwrap(),
        1 => with(stage.opened(opening).unwrap()).observed_by(observer),
        _ => with(
            stage
                .opened(opening)
                .unwrap()
                .observed_by(observer)
                .with_tenants(admitted),
        ),
    })
}

/// The observer reaches both ends whatever the builders' order, with the
/// sentinel or not (ADR-0051 decision 4): an open is told once, its unwrap
/// once, a refused claim at either end.
#[tokio::test(start_paused = true)]
async fn the_observer_is_told_whatever_the_builders_order() {
    for sentinel in [false, true] {
        for order in 0..3 {
            let kms = Scripted::new([Unwrap::Key]);
            let told = Arc::new(Told::default());
            let stage = told_stage(&kms, &told, order, sentinel);
            let message = sealed(&stage, "ok-1", 1).await;
            stage.inbound(message.clone()).await.unwrap();
            let case = format!("order {order}, sentinel {sentinel}");
            assert_eq!(
                told.opens(),
                [ascetic_ddd_dek::OpenOutcome::Served],
                "{case}"
            );
            assert_eq!(
                told.unwraps(),
                [ascetic_ddd_dek::UnwrapOutcome::Opened],
                "{case}"
            );
            let _ = stage.inbound(restamped(&message, "")).await;
            assert_eq!(
                told.opens().last(),
                Some(&ascetic_ddd_dek::OpenOutcome::Malformed),
                "{case}"
            );
            let _ = stage
                .outbound(
                    Message::new(b"p".to_vec())
                        .with_header(TENANT_ID, "")
                        .with_header(MESSAGE_ID, "m"),
                )
                .await;
            assert_eq!(told.malformed_seals.load(Ordering::SeqCst), 1, "{case}");
        }
    }
}

/// N opens of one key: N served, one unwrap, its time the KMS's latency.
#[tokio::test(start_paused = true)]
async fn n_opens_of_one_key_are_n_served_and_one_unwrap() {
    let kms = Scripted::new([Unwrap::Key]);
    let told = Arc::new(Told::default());
    let stage = told_stage(&kms, &told, 0, true);
    let message = sealed(&stage, "ok-1", 1).await;
    let opens: Vec<_> = (0..5).map(|_| stage.inbound(message.clone())).collect();
    for opened in futures::future::join_all(opens).await {
        opened.unwrap();
    }
    assert_eq!(told.opens(), [ascetic_ddd_dek::OpenOutcome::Served; 5]);
    let unwraps = told.unwraps.lock().unwrap().clone();
    assert_eq!(unwraps.len(), 1);
    assert_eq!(
        unwraps[0].2,
        Duration::from_millis(10),
        "elapsed from the ask"
    );
    assert!(
        told.waited
            .lock()
            .unwrap()
            .iter()
            .all(|waited| *waited == Duration::from_millis(10))
    );
}

/// A second tenant's key gone within the sentinel's memory: two unwraps told,
/// one sentinel read; with the sentinel not to be read, the unwrap is held
/// and the read told unread.
#[tokio::test(start_paused = true)]
async fn the_sentinel_s_reads_are_told_once_per_read_never_from_memory() {
    let kms = Scripted::new([Unwrap::Gone, Unwrap::Gone]);
    let told = Arc::new(Told::default());
    let stage = told_stage(&kms, &told, 0, true);
    let a = sealed(&stage, "ok-a", 1).await;
    let b = sealed(&stage, "ok-b", 2).await;
    let _ = stage.inbound(a).await;
    let _ = stage.inbound(b).await;
    assert_eq!(
        told.unwraps(),
        [
            ascetic_ddd_dek::UnwrapOutcome::Gone,
            ascetic_ddd_dek::UnwrapOutcome::Gone
        ]
    );
    assert_eq!(
        *told.sentinels.lock().unwrap(),
        [(
            ascetic_ddd_dek::End::Opening,
            ascetic_ddd_dek::Sentinel::Present
        )]
    );

    let kms = Scripted::new([Unwrap::Gone]);
    kms.sentinel_unreadable.store(true, Ordering::SeqCst);
    let told = Arc::new(Told::default());
    let stage = told_stage(&kms, &told, 0, true);
    let message = sealed(&stage, "ok-c", 3).await;
    let _ = stage.inbound(message).await;
    assert_eq!(told.unwraps(), [ascetic_ddd_dek::UnwrapOutcome::Held]);
    assert_eq!(
        *told.sentinels.lock().unwrap(),
        [(
            ascetic_ddd_dek::End::Opening,
            ascetic_ddd_dek::Sentinel::Unread
        )]
    );
}

/// A check's ask that reached the KMS is told; its time the KMS's latency.
#[tokio::test(start_paused = true)]
async fn a_check_s_ask_is_told() {
    let kms = Scripted::new([Unwrap::Key]);
    let told = Arc::new(Told::default());
    let stage = told_stage(&kms, &told, 0, true);
    let message = sealed(&stage, "ok-1", 1).await;
    check(&stage, Some(&message)).await;
    let unwraps = told.unwraps.lock().unwrap().clone();
    assert_eq!(unwraps.len(), 1, "{unwraps:?}");
    assert_eq!(unwraps[0].0, ascetic_ddd_dek::UnwrapOutcome::Opened);
    assert_eq!(unwraps[0].2, Duration::from_millis(10));
}

/// Every telling is made outside the opener's lock: an observer that reads
/// the stage's state from inside each telling completes (a telling under
/// the lock would deadlock the thread, so the test waits for it apart).
#[test]
fn every_telling_is_made_outside_the_stage_s_locks() {
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let kms = Scripted::new([Unwrap::Key, Unwrap::Gone]);
            let told = Arc::new(Told::default());
            let stage = told_stage(&kms, &told, 0, true);
            told.stage.set(Arc::downgrade(&stage)).ok();
            let message = sealed(&stage, "ok-1", 1).await;
            stage.inbound(message).await.unwrap();
            let gone = sealed(&stage, "ok-2", 2).await;
            let _ = stage.inbound(gone).await;
            assert!(!told.sentinels.lock().unwrap().is_empty());
        });
        let _ = done.send(());
    });
    assert!(
        finished.recv_timeout(Duration::from_secs(30)).is_ok(),
        "a telling made under a lock: the thread never finished"
    );
}

/// The constant-time state: its capacity the opening's, its evictions
/// counted past it.
#[tokio::test(start_paused = true)]
async fn the_opening_s_state_reads_its_capacity_and_evictions() {
    let kms = Scripted::new([Unwrap::Key, Unwrap::Key, Unwrap::Key]);
    let opening = Opening::fitted(Duration::from_secs(60), 2).with_wait(Duration::from_secs(2));
    let stage: Tested = Arc::new(
        EnvelopeStage::new(MemorySessionPool::new(), Kms(Arc::clone(&kms)))
            .opened(opening)
            .unwrap(),
    );
    for n in 1..=3 {
        let message = sealed(&stage, "ok-1", n).await;
        stage.inbound(message).await.unwrap();
    }
    let state = stage.opening_state();
    assert_eq!(state.capacity, 2);
    assert!(state.evicted >= 1, "{state:?}");
    assert!(state.entries <= 2, "{state:?}");
}
