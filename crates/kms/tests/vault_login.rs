//! A credential that logs in, against a Vault faked in memory: its tokens,
//! their `lookup-self` and `revoke-self`, a Transit key (seedwork
//! ADR-0048). The clock is tokio's, paused, unless a test runs on several
//! threads in real time.

#![cfg(feature = "login")]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ascetic_ddd_kms::vault::login::{
    LoginObserver, LoginPacing, LoginParameters, LoginTold, PoliciesTold, Presented, Proof,
    ProofError, Revocation, RevocationOutcome, Trigger, Uncured, start_seeded,
};
use ascetic_ddd_kms::vault::{VaultRequest, VaultResponse, VaultTransport};
use ascetic_ddd_kms::{
    Algorithm, BoxError, Class, Credential, Error, Key, KeyManagementService, LoginFailure,
    VaultTransitService,
};
use ascetic_ddd_session::rest::RestSession;
use ascetic_ddd_session::{RestSessionPool, Session, SessionPool};
use futures::future::BoxFuture;
use serde_json::{Value, json};

/// What the fake Vault does, set by a test.
#[derive(Default)]
struct Behaviour {
    lease: u64,
    login_status: Option<u16>,
    login_delay: Duration,
    malformed_login: bool,
    issue_dead: bool,
    lookup_ungranted: bool,
    revoke_failures: u32,
    policy_refuses: bool,
    encrypt_status: Option<u16>,
    decrypt_delay: Duration,
}

#[derive(Default)]
struct VaultState {
    behaviour: Behaviour,
    next: u64,
    alive: HashSet<String>,
    requests: Vec<(String, String, String)>,
    logins: u32,
}

/// A Vault in memory: an AppRole login, a token's own reads, one Transit
/// key `k`.
#[derive(Default)]
struct FakeVault(Mutex<VaultState>);

impl FakeVault {
    fn new(lease: u64) -> Arc<Self> {
        let vault = FakeVault::default();
        vault.set(|b| b.lease = lease);
        Arc::new(vault)
    }

    fn set(&self, change: impl FnOnce(&mut Behaviour)) {
        change(&mut self.0.lock().unwrap().behaviour);
    }

    fn logins(&self) -> u32 {
        self.0.lock().unwrap().logins
    }

    /// Revokes every live token, as an operator's kill switch does.
    fn revoke_all(&self) {
        self.0.lock().unwrap().alive.clear();
    }

    /// The tokens of the calls to `path`, in order.
    fn tokens_of(&self, method: &str, path: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(m, p, _)| m == method && p == path)
            .map(|(_, _, token)| token.clone())
            .collect()
    }

    fn answer(
        &self,
        method: &str,
        path: &str,
        token: &str,
        body: Option<Value>,
    ) -> (Duration, VaultResponse) {
        let mut state = self.0.lock().unwrap();
        state
            .requests
            .push((method.to_owned(), path.to_owned(), token.to_owned()));
        let alive = state.alive.contains(token);
        let respond = |status: u16, body: Value| VaultResponse::new(status, Some(body));
        let denied = || respond(403, json!({ "errors": ["permission denied"] }));
        match (method, path) {
            ("POST", "auth/approle/login") => {
                state.logins += 1;
                let delay = state.behaviour.login_delay;
                if let Some(status) = state.behaviour.login_status {
                    // A refusal that echoes the proof, as no product should.
                    let secret = body
                        .as_ref()
                        .and_then(|body| body.get("secret_id"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    return (
                        delay,
                        respond(status, json!({ "errors": [format!("bad {secret}")] })),
                    );
                }
                if state.behaviour.malformed_login {
                    return (
                        delay,
                        respond(200, json!({ "auth": { "client_token": "CANARY" } })),
                    );
                }
                state.next += 1;
                let issued = format!("s.{}", state.next);
                if !state.behaviour.issue_dead {
                    state.alive.insert(issued.clone());
                }
                let lease = state.behaviour.lease;
                (
                    delay,
                    respond(
                        200,
                        json!({ "auth": { "client_token": issued, "lease_duration": lease, "renewable": false } }),
                    ),
                )
            }
            ("GET", "auth/token/lookup-self") => {
                if alive && !state.behaviour.lookup_ungranted {
                    (
                        Duration::ZERO,
                        respond(
                            200,
                            json!({ "data": {
                                "ttl": 3600,
                                "policies": ["svc", "svc-login"],
                                "identity_policies": ["granted-by-a-group"],
                            } }),
                        ),
                    )
                } else {
                    (Duration::ZERO, denied())
                }
            }
            ("POST", "auth/token/revoke-self") => {
                if state.behaviour.revoke_failures > 0 {
                    state.behaviour.revoke_failures -= 1;
                    return (
                        Duration::ZERO,
                        respond(503, json!({ "errors": ["sealed"] })),
                    );
                }
                if state.alive.remove(token) {
                    (Duration::ZERO, VaultResponse::new(204, None))
                } else {
                    (Duration::ZERO, denied())
                }
            }
            ("POST", "transit/encrypt/k") => {
                if let Some(status) = state.behaviour.encrypt_status {
                    return (
                        Duration::ZERO,
                        respond(status, json!({ "errors": ["sealed"] })),
                    );
                }
                if !alive || state.behaviour.policy_refuses {
                    return (Duration::ZERO, denied());
                }
                (
                    Duration::ZERO,
                    respond(200, json!({ "data": { "ciphertext": "vault:v1:abc" } })),
                )
            }
            ("POST", "transit/decrypt/k") => {
                let delay = state.behaviour.decrypt_delay;
                if !alive {
                    return (delay, denied());
                }
                (
                    delay,
                    respond(
                        400,
                        json!({ "errors": ["cipher: message authentication failed"] }),
                    ),
                )
            }
            ("GET", "transit/keys/k") => {
                if !alive {
                    return (Duration::ZERO, denied());
                }
                (
                    Duration::ZERO,
                    respond(
                        200,
                        json!({ "data": { "type": "aes256-gcm96", "latest_version": 1, "min_decryption_version": 1 } }),
                    ),
                )
            }
            _ => panic!("no answer for {method} {path}"),
        }
    }
}

/// The fake Vault's client: every call by its path under `/v1/`.
#[derive(Clone)]
struct FakeClient(Arc<FakeVault>);

impl VaultTransport for FakeClient {
    async fn send(&self, request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
        let path = request
            .url
            .strip_prefix("http://vault/v1/")
            .expect("the credential's address")
            .to_owned();
        let (delay, answer) = self
            .0
            .answer(request.method, &path, request.token, request.body);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        Ok(answer)
    }
}

/// A session's client a login credential must never use.
struct PanicClient;

impl VaultTransport for PanicClient {
    async fn send(&self, _request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
        panic!("a login credential's call went through the session's client")
    }
}

/// An AppRole proof, stale or unreadable as a test says.
struct TestProof {
    vault: Arc<FakeVault>,
    stale: AtomicBool,
    unreadable: AtomicBool,
    panics: AtomicBool,
}

impl Proof for TestProof {
    type Client = FakeClient;

    fn present(&self) -> BoxFuture<'_, Result<Presented<FakeClient>, ProofError>> {
        Box::pin(async move {
            if self.panics.load(Ordering::SeqCst) {
                panic!("the proof's reader panicked");
            }
            if self.unreadable.load(Ordering::SeqCst) {
                return Err(ProofError::Unreadable("no file".into()));
            }
            Ok(Presented::approle(
                FakeClient(Arc::clone(&self.vault)),
                "approle",
                "the-role-id",
                "the-secret-id",
            )
            .stale(self.stale.load(Ordering::SeqCst)))
        })
    }
}

#[derive(Default)]
struct Recorder {
    logged: Mutex<Vec<LoginTold>>,
    revoked: Mutex<Vec<Revocation>>,
    uncured: Mutex<Vec<Uncured>>,
    policies: Mutex<Vec<PoliciesTold>>,
}

impl LoginObserver for Recorder {
    fn logged(&self, told: &LoginTold) {
        self.logged.lock().unwrap().push(*told);
    }
    fn revoked(&self, told: &Revocation) {
        self.revoked.lock().unwrap().push(*told);
    }
    fn uncured(&self, told: &Uncured) {
        self.uncured.lock().unwrap().push(*told);
    }
    fn policies(&self, told: &PoliciesTold) {
        self.policies.lock().unwrap().push(told.clone());
    }
}

struct Fixture {
    vault: Arc<FakeVault>,
    proof: Arc<ProofSwitches>,
    recorder: Arc<Recorder>,
    credential: Credential,
    kms: Arc<VaultTransitService>,
    sessions: RestSessionPool<PanicClient>,
}

/// The switches of a fixture's proof, kept beside the credential.
struct ProofSwitches {
    stale: AtomicBool,
    unreadable: AtomicBool,
    panics: AtomicBool,
}

/// A proof whose switches the test keeps.
struct SharedProof {
    vault: Arc<FakeVault>,
    switches: Arc<ProofSwitches>,
}

impl Proof for SharedProof {
    type Client = FakeClient;

    fn present(&self) -> BoxFuture<'_, Result<Presented<FakeClient>, ProofError>> {
        let proof = TestProof {
            vault: Arc::clone(&self.vault),
            stale: AtomicBool::new(self.switches.stale.load(Ordering::SeqCst)),
            unreadable: AtomicBool::new(self.switches.unreadable.load(Ordering::SeqCst)),
            panics: AtomicBool::new(self.switches.panics.load(Ordering::SeqCst)),
        };
        Box::pin(async move { proof.present().await })
    }
}

fn parameters(change: impl FnOnce(&mut LoginParameters)) -> LoginPacing {
    let mut parameters = LoginParameters::default();
    change(&mut parameters);
    LoginPacing::new(parameters).unwrap()
}

fn fixture_with(lease: u64, pacing: LoginPacing, before: impl FnOnce(&FakeVault)) -> Fixture {
    let vault = FakeVault::new(lease);
    before(&vault);
    let switches = Arc::new(ProofSwitches {
        stale: AtomicBool::new(false),
        unreadable: AtomicBool::new(false),
        panics: AtomicBool::new(false),
    });
    let recorder = Arc::new(Recorder::default());
    let credential = start_seeded(
        "http://vault/",
        SharedProof {
            vault: Arc::clone(&vault),
            switches: Arc::clone(&switches),
        },
        FakeClient(Arc::clone(&vault)),
        pacing,
        Arc::clone(&recorder) as Arc<dyn LoginObserver>,
        7,
    );
    let kms = Arc::new(VaultTransitService::over(credential.clone()).managed_keys());
    Fixture {
        vault,
        proof: switches,
        recorder,
        credential,
        kms,
        sessions: RestSessionPool::new(PanicClient),
    }
}

fn fixture(lease: u64) -> Fixture {
    fixture_with(lease, LoginPacing::default(), |_| {})
}

fn key() -> Key {
    Algorithm::Aes256Gcm.generate_key().unwrap()
}

impl Fixture {
    async fn encrypt(&self) -> Result<Vec<u8>, Error> {
        self.op(|tx, kms| async move { kms.encrypt_dek(&tx, "k", &key()).await })
            .await
    }

    async fn op<T, Fut>(
        &self,
        scope: impl FnOnce(RestSession<PanicClient>, Arc<VaultTransitService>) -> Fut + Send,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        let kms = Arc::clone(&self.kms);
        self.sessions
            .session(async |session| session.atomic(async |tx| scope(tx, kms).await).await)
            .await
    }

    fn logged(&self) -> Vec<LoginTold> {
        self.recorder.logged.lock().unwrap().clone()
    }
}

/// A login credential's calls go out through its own transport, never the
/// session's client, under the token the login gave.
#[tokio::test(start_paused = true)]
async fn a_login_credential_speaks_through_its_own_transport() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    assert_eq!(fixture.encrypt().await.unwrap(), b"vault:v1:abc");
    assert_eq!(
        fixture.vault.tokens_of("POST", "transit/encrypt/k"),
        ["s.1"]
    );
    assert_eq!(fixture.vault.logins(), 1);
    let told = fixture.logged();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].trigger, Trigger::First);
    assert_eq!(told[0].outcome, Ok(Duration::from_secs(3600)));
}

/// A token found dead — refused its own `lookup-self` — is replaced, and
/// the operation runs once more under the new one: exactly two calls,
/// under the old token then the new (E2 of seedwork ADR-0048).
#[tokio::test(start_paused = true)]
async fn a_token_found_dead_is_replaced_and_the_operation_runs_once_more() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    tokio::time::advance(Duration::from_secs(60)).await;
    fixture.vault.revoke_all();
    assert_eq!(fixture.encrypt().await.unwrap(), b"vault:v1:abc");
    assert_eq!(
        fixture.vault.tokens_of("POST", "transit/encrypt/k"),
        ["s.1", "s.2"]
    );
    assert_eq!(fixture.vault.logins(), 2);
    assert_eq!(fixture.logged()[1].trigger, Trigger::Dead);
}

/// A token found dead younger than the minimum age makes an ineffective
/// generation: no login now, the `403` as it came, the caller's
/// credentials — one call only.
#[tokio::test(start_paused = true)]
async fn a_token_dead_young_is_not_replaced_at_once() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    fixture.vault.revoke_all();
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(error, Error::Vault { status: 403, .. }),
        "{error:?}"
    );
    assert!(error.unauthorized());
    assert_eq!(
        fixture.vault.tokens_of("POST", "transit/encrypt/k").len(),
        1
    );
    assert_eq!(fixture.vault.logins(), 1);
    assert_eq!(fixture.recorder.uncured.lock().unwrap().len(), 1);
    // Past the doubled minimum age, the next refusal logs in.
    tokio::time::advance(Duration::from_secs(21)).await;
    assert_eq!(fixture.encrypt().await.unwrap(), b"vault:v1:abc");
    assert_eq!(fixture.vault.logins(), 2);
}

/// A KMS that cannot answer is not read again, and nobody logs in.
#[tokio::test(start_paused = true)]
async fn a_kms_that_cannot_answer_is_not_read_again() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    fixture.vault.set(|b| b.encrypt_status = Some(503));
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(error, Error::Vault { status: 503, .. }),
        "{error:?}"
    );
    assert_eq!(
        fixture.vault.tokens_of("POST", "transit/encrypt/k").len(),
        1
    );
    assert!(
        fixture
            .vault
            .tokens_of("GET", "auth/token/lookup-self")
            .len()
            == 1,
        "the landing's only"
    );
    assert_eq!(fixture.vault.logins(), 1);
}

/// A `403` under a token the KMS still takes is the policy's: forbidden,
/// no login, the minimum age untouched (E2b of seedwork ADR-0048).
#[tokio::test(start_paused = true)]
async fn a_policy_s_refusal_is_forbidden_and_logs_in_nobody() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    tokio::time::advance(Duration::from_secs(60)).await;
    fixture.vault.set(|b| b.policy_refuses = true);
    for _ in 0..5 {
        let error = fixture.encrypt().await.unwrap_err();
        assert!(
            matches!(
                error,
                Error::Forbidden {
                    operation: "encrypt",
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(!error.unauthorized());
    }
    assert_eq!(fixture.vault.logins(), 1);
    assert!(fixture.recorder.uncured.lock().unwrap().is_empty());
}

/// The read that explains a refusal carries the operation's token, even
/// when a renewal lands between the call and the read (E1 of seedwork
/// ADR-0048).
#[tokio::test(start_paused = true)]
async fn the_explaining_read_carries_the_operation_s_token() {
    // A grace past the call, so that the old token still serves its read.
    let fixture = fixture_with(
        3600,
        parameters(|p| p.grace = Duration::from_secs(3600)),
        |vault| vault.set(|b| b.decrypt_delay = Duration::from_secs(2400)),
    );
    fixture.credential.ready().await;
    let error = fixture
        .op(|tx, kms| async move { kms.decrypt_dek(&tx, "k", b"vault:v1:abc").await })
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Decrypt), "{error:?}");
    assert_eq!(fixture.vault.logins(), 2, "a renewal landed meanwhile");
    assert_eq!(
        fixture.vault.tokens_of("POST", "transit/decrypt/k"),
        ["s.1"]
    );
    assert_eq!(fixture.vault.tokens_of("GET", "transit/keys/k"), ["s.1"]);
}

/// Two hundred callers at the start make one login.
#[tokio::test(start_paused = true)]
async fn many_callers_make_one_login() {
    let fixture = Arc::new(fixture(3600));
    let mut calls = Vec::new();
    for _ in 0..200 {
        let fixture = Arc::clone(&fixture);
        calls.push(tokio::spawn(async move { fixture.encrypt().await }));
    }
    for call in calls {
        call.await.unwrap().unwrap();
    }
    assert_eq!(fixture.vault.logins(), 1);
    // And two hundred refused at once under a dead token, one more.
    tokio::time::advance(Duration::from_secs(60)).await;
    fixture.vault.revoke_all();
    let mut calls = Vec::new();
    for _ in 0..200 {
        let fixture = Arc::clone(&fixture);
        calls.push(tokio::spawn(async move { fixture.encrypt().await }));
    }
    for call in calls {
        call.await.unwrap().unwrap();
    }
    assert_eq!(fixture.vault.logins(), 2);
}

/// A caller waits for a login in flight no longer than its bound, and is
/// told so; the login goes on and lands without anyone polling it.
#[tokio::test(start_paused = true)]
async fn a_caller_waits_for_a_login_no_longer_than_its_bound() {
    let fixture = fixture_with(
        3600,
        parameters(|p| p.wait = Duration::from_secs(1)),
        |vault| vault.set(|b| b.login_delay = Duration::from_secs(3)),
    );
    let started = tokio::time::Instant::now();
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::Unauthenticated {
                failure: LoginFailure::Waiting,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(error.class(), Class::Unavailable);
    assert!(!error.unauthorized());
    assert_eq!(started.elapsed(), Duration::from_secs(1));
    // Past the login's three seconds, nobody having asked since.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let told = fixture.logged();
    assert_eq!(told.len(), 1, "the login landed on its own");
    assert_eq!(told[0].latency, Duration::from_secs(3));
    assert_eq!(fixture.encrypt().await.unwrap(), b"vault:v1:abc");
}

/// The renewal comes at its share of the lease, counted in seconds from
/// the login's start: never in a lease read as milliseconds (Verifiability
/// V2 of the round behind seedwork ADR-0048).
#[tokio::test(start_paused = true)]
async fn a_token_is_renewed_at_its_share_of_the_lease_in_seconds() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    let at = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(1619)).await;
    assert_eq!(
        fixture.vault.logins(),
        1,
        "no renewal before 0.5 × 0.9 of the lease"
    );
    tokio::time::sleep(Duration::from_secs(1800 - 1619)).await;
    assert_eq!(fixture.vault.logins(), 2, "a renewal by the capped share");
    assert!(at.elapsed() <= Duration::from_secs(1800));
    assert_eq!(fixture.logged()[1].trigger, Trigger::Ahead);
}

/// The superseded token is revoked by its own `revoke-self` once its grace
/// is past, tried again after the KMS could not answer.
#[tokio::test(start_paused = true)]
async fn the_superseded_token_is_revoked_after_its_grace_and_again_on_a_failure() {
    let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.revoke_failures = 1);
    });
    fixture.credential.ready().await;
    while fixture.vault.logins() < 2 {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    tokio::time::sleep(Duration::from_secs(28)).await;
    assert!(
        fixture
            .vault
            .tokens_of("POST", "auth/token/revoke-self")
            .is_empty(),
        "revoked inside its grace"
    );
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(
        fixture.vault.tokens_of("POST", "auth/token/revoke-self"),
        ["s.1", "s.1"]
    );
    let revoked: Vec<RevocationOutcome> = fixture
        .recorder
        .revoked
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.outcome)
        .collect();
    assert_eq!(
        revoked,
        [RevocationOutcome::Failed, RevocationOutcome::Revoked]
    );
}

/// A login whose reader panics lands, through its guard, and the next
/// call starts another once the back-off is past (Verifiability V1 and DS
/// F5 of the round behind seedwork ADR-0048).
#[tokio::test(start_paused = true)]
async fn a_login_that_dies_frees_its_flight() {
    let fixture = fixture(3600);
    fixture.proof.panics.store(true, Ordering::SeqCst);
    let error = fixture.encrypt().await.unwrap_err();
    assert!(matches!(error, Error::Unauthenticated { .. }), "{error:?}");
    fixture.proof.panics.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(fixture.encrypt().await.unwrap(), b"vault:v1:abc");
    assert_eq!(fixture.logged()[0].outcome, Err(LoginFailure::Abandoned));
}

/// A closed credential revokes what it holds and serves no more; a login
/// that lands after the close is revoked at once.
#[tokio::test(start_paused = true)]
async fn a_closed_credential_gives_its_tokens_back_and_serves_nothing() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    fixture.credential.close().await;
    assert_eq!(
        fixture.vault.tokens_of("POST", "auth/token/revoke-self"),
        ["s.1"]
    );
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::Unauthenticated {
                failure: LoginFailure::Closed,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(fixture.vault.logins(), 1);
    // A login in the air when the credential closes.
    let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.login_delay = Duration::from_secs(3));
    });
    fixture.credential.close().await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(
        fixture.vault.tokens_of("POST", "auth/token/revoke-self"),
        ["s.1"]
    );
}

/// `ready` resolves at the first landing, however many failures before it.
#[tokio::test(start_paused = true)]
async fn ready_resolves_at_the_first_token() {
    let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.login_status = Some(503));
    });
    let vault = Arc::clone(&fixture.vault);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        vault.set(|b| b.login_status = None);
    });
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let _ = fixture.encrypt().await;
            if fixture.vault.0.lock().unwrap().alive.len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(1), fixture.credential.ready())
        .await
        .unwrap();
}

/// A refusal of a proof fresh by the application's clock is the identity's;
/// of one already stale, a delivery's, never the identity's; a stale proof
/// the KMS took is a clock's skew (C3 of the round behind seedwork
/// ADR-0048).
#[tokio::test(start_paused = true)]
async fn a_stale_proof_labels_the_answer_and_never_holds_the_login() {
    for (stale, expected) in [(false, "refused"), (true, "proof_stale")] {
        let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
            vault.set(|b| b.login_status = Some(400));
        });
        fixture.proof.stale.store(stale, Ordering::SeqCst);
        let error = fixture.encrypt().await.unwrap_err();
        let Error::Unauthenticated { failure, .. } = error else {
            panic!("{error:?}");
        };
        assert_eq!(failure.outcome(), expected);
        assert_eq!(failure.refuses(), !stale);
    }
    // A stale proof the KMS took: the clock's skew, told.
    let fixture = fixture(3600);
    fixture.proof.stale.store(true, Ordering::SeqCst);
    fixture.credential.ready().await;
    assert!(fixture.logged()[0].clock_skew);
}

/// A lease below the floor is refused and its token revoked; a token the
/// KMS refuses its own `lookup-self` is unverified, the identity's.
#[tokio::test(start_paused = true)]
async fn a_short_lease_and_an_unverified_token_are_refused() {
    let fixture = fixture(30);
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::Unauthenticated {
                failure: LoginFailure::LeaseTooShort { .. },
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(
        fixture.vault.tokens_of("POST", "auth/token/revoke-self"),
        ["s.1"]
    );
    let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.lookup_ungranted = true);
    });
    let error = fixture.encrypt().await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::Unauthenticated {
                failure: LoginFailure::Unverified,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(error.unauthorized());
}

/// Nothing a credential writes names its token or its proof: a refusal
/// that echoes the proof, an answer that carries a token but no lease
/// (E9 of seedwork ADR-0048).
#[tokio::test(start_paused = true)]
async fn nothing_written_names_a_token_or_a_proof() {
    let fixture = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.login_status = Some(400));
    });
    let error = fixture.encrypt().await.unwrap_err();
    let fixture2 = fixture_with(3600, LoginPacing::default(), |vault| {
        vault.set(|b| b.malformed_login = true);
    });
    let malformed = fixture2.encrypt().await.unwrap_err();
    assert!(
        matches!(
            malformed,
            Error::Unauthenticated {
                failure: LoginFailure::Malformed,
                ..
            }
        ),
        "{malformed:?}"
    );
    let ok = fixture_with(3600, LoginPacing::default(), |_| {});
    ok.credential.ready().await;
    let written = format!(
        "{error} {error:?} {malformed} {malformed:?} {:?} {:?} {:?} {:?}",
        fixture.credential,
        fixture.logged(),
        fixture2.logged(),
        ok.credential,
    );
    for secret in ["the-secret-id", "CANARY", "s.1"] {
        assert!(!written.contains(secret), "{secret} in {written}");
    }
}

/// Many threads, real time: two hundred tasks released at once ask and
/// refuse alike, and each generation is logged in for once (Verifiability
/// V8 of the round behind seedwork ADR-0048).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_threads_make_one_login_per_generation() {
    for _ in 0..10 {
        let fixture = Arc::new(fixture_with(
            3600,
            parameters(|p| p.min_age = Duration::from_millis(1)),
            |_| {},
        ));
        let barrier = Arc::new(tokio::sync::Barrier::new(200));
        let mut calls = Vec::new();
        for _ in 0..200 {
            let (fixture, barrier) = (Arc::clone(&fixture), Arc::clone(&barrier));
            calls.push(tokio::spawn(async move {
                barrier.wait().await;
                fixture.encrypt().await
            }));
        }
        for call in calls {
            call.await.unwrap().unwrap();
        }
        assert_eq!(fixture.vault.logins(), 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        fixture.vault.revoke_all();
        let barrier = Arc::new(tokio::sync::Barrier::new(200));
        let mut calls = Vec::new();
        for _ in 0..200 {
            let (fixture, barrier) = (Arc::clone(&fixture), Arc::clone(&barrier));
            calls.push(tokio::spawn(async move {
                barrier.wait().await;
                fixture.encrypt().await
            }));
        }
        for call in calls {
            call.await.unwrap().unwrap();
        }
        assert_eq!(fixture.vault.logins(), 2);
    }
}

/// A landed login's token tells its observer the policies it carries, as
/// its own `lookup-self` answered (seedwork ADR-0049): its role's and its
/// identity's — a group's policy outranks a host's own on a path it names
/// exactly, and is seen here or nowhere.
#[tokio::test(start_paused = true)]
async fn a_landed_token_tells_the_policies_it_carries() {
    let fixture = fixture(3600);
    fixture.credential.ready().await;
    let told = fixture.recorder.policies.lock().unwrap().clone();
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0].policies, ["svc", "svc-login"]);
    assert_eq!(told[0].identity_policies, ["granted-by-a-group"]);
}
