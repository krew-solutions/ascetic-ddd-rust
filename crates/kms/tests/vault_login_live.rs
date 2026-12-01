//! A credential that logs in, against a live Vault or OpenBao dev server
//! (seedwork ADR-0048): an AppRole and a JWT login, every token of the
//! role revoked under the credential, the superseded token revoked by its
//! own `revoke-self`. Each test makes its own mounts, policy and roles
//! through the root token, named after it, so that tests run in parallel:
//!
//! ```text
//! docker run --rm --cap-add=IPC_LOCK -p 8200:8200 \
//!     -e VAULT_DEV_ROOT_TOKEN_ID=test-root-token hashicorp/vault:1.21.4
//! ASCETIC_DDD_TEST_VAULT_ADDR=http://localhost:8200 ASCETIC_DDD_TEST_VAULT_TOKEN=test-root-token \
//!     cargo test -p ascetic-ddd-kms --all-features --test vault_login_live -- --ignored
//! ```

#![cfg(all(feature = "login", feature = "reqwest"))]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ascetic_ddd_kms::vault::login::{
    LoginObserver, LoginPacing, LoginParameters, LoginTold, Presented, Proof, ProofError,
    Revocation, RevocationOutcome, start,
};
use ascetic_ddd_kms::{Algorithm, Credential, Error, KeyManagementService, VaultTransitService};
use ascetic_ddd_session::{RestSessionPool, Session, SessionPool};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD as BASE64_URL};
use futures::future::BoxFuture;
use p256::ecdsa::signature::Signer as _;
use p256::pkcs8::EncodePublicKey as _;
use serde_json::{Value, json};

fn addr() -> String {
    std::env::var("ASCETIC_DDD_TEST_VAULT_ADDR")
        .unwrap_or_else(|_| "http://localhost:8200".to_owned())
}

fn root() -> String {
    std::env::var("ASCETIC_DDD_TEST_VAULT_TOKEN").unwrap_or_else(|_| "test-root-token".to_owned())
}

/// One call as root; the status and the body.
async fn as_root(method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let client = reqwest::Client::new();
    let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
    let mut request = client
        .request(method, format!("{}/v1/{path}", addr()))
        .header("X-Vault-Token", root());
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    (status, serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// `as_root`, which must succeed.
async fn set(method: &str, path: &str, body: Value) -> Value {
    let (status, answer) = as_root(method, path, Some(body)).await;
    assert!(
        (200..300).contains(&status),
        "{method} {path}: {status} {answer}"
    );
    answer
}

/// A Transit mount with key `k`, and a policy `name` that uses it and
/// grants a token its own `lookup-self` and `revoke-self`, as the host's
/// generator grants a service's.
async fn transit_and_policy(name: &str) {
    let _ = as_root(
        "POST",
        &format!("sys/mounts/transit-{name}"),
        Some(json!({ "type": "transit" })),
    )
    .await;
    set("POST", &format!("transit-{name}/keys/k"), json!({})).await;
    let policy = format!(
        "path \"transit-{name}/encrypt/+\" {{ capabilities = [\"update\"] }}\n\
         path \"transit-{name}/keys/+\" {{ capabilities = [\"read\"] }}\n\
         path \"auth/token/lookup-self\" {{ capabilities = [\"read\"] }}\n\
         path \"auth/token/revoke-self\" {{ capabilities = [\"update\"] }}\n"
    );
    set(
        "PUT",
        &format!("sys/policies/acl/{name}"),
        json!({ "policy": policy }),
    )
    .await;
}

/// An AppRole role `r` on `approle-{name}`: its `role_id` and a `secret_id`.
async fn approle(name: &str) -> (String, String) {
    let _ = as_root(
        "POST",
        &format!("sys/auth/approle-{name}"),
        Some(json!({ "type": "approle" })),
    )
    .await;
    set(
        "POST",
        &format!("auth/approle-{name}/role/r"),
        json!({ "token_policies": [name], "token_ttl": "300s", "token_max_ttl": "300s", "secret_id_ttl": "600s" }),
    )
    .await;
    let role_id = set(
        "GET",
        &format!("auth/approle-{name}/role/r/role-id"),
        Value::Null,
    )
    .await["data"]["role_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let secret_id = set(
        "POST",
        &format!("auth/approle-{name}/role/r/secret-id"),
        json!({}),
    )
    .await["data"]["secret_id"]
        .as_str()
        .unwrap()
        .to_owned();
    (role_id, secret_id)
}

struct AppRoleProof {
    mount: String,
    role_id: String,
    secret_id: String,
}

impl Proof for AppRoleProof {
    type Client = reqwest::Client;

    fn present(&self) -> BoxFuture<'_, Result<Presented<reqwest::Client>, ProofError>> {
        Box::pin(async move {
            Ok(Presented::approle(
                reqwest::Client::new(),
                self.mount.clone(),
                &self.role_id,
                &self.secret_id,
            ))
        })
    }
}

/// A JWT the test rewrites between logins, as a projected token's file is.
struct JwtProof {
    mount: String,
    jwt: Arc<Mutex<String>>,
}

impl Proof for JwtProof {
    type Client = reqwest::Client;

    fn present(&self) -> BoxFuture<'_, Result<Presented<reqwest::Client>, ProofError>> {
        let jwt = self.jwt.lock().unwrap().clone();
        Box::pin(async move {
            Ok(Presented::jwt(
                reqwest::Client::new(),
                self.mount.clone(),
                "r",
                &jwt,
            ))
        })
    }
}

#[derive(Default)]
struct Recorder {
    logged: Mutex<Vec<LoginTold>>,
    revoked: Mutex<Vec<Revocation>>,
}

impl LoginObserver for Recorder {
    fn logged(&self, told: &LoginTold) {
        self.logged.lock().unwrap().push(*told);
    }
    fn revoked(&self, told: &Revocation) {
        self.revoked.lock().unwrap().push(*told);
    }
}

impl Recorder {
    fn logins(&self) -> usize {
        self.logged
            .lock()
            .unwrap()
            .iter()
            .filter(|told| told.outcome.is_ok())
            .count()
    }
}

/// Fast pacing for a live test: a minimum age of a second.
fn pacing(change: impl FnOnce(&mut LoginParameters)) -> LoginPacing {
    let mut parameters = LoginParameters::default();
    parameters.min_age = Duration::from_secs(1);
    change(&mut parameters);
    LoginPacing::new(parameters).unwrap()
}

async fn encrypt(credential: &Credential, name: &str) -> Result<Vec<u8>, Error> {
    let kms = Arc::new(
        VaultTransitService::over(credential.clone())
            .with_mount(format!("transit-{name}"))
            .managed_keys(),
    );
    let key = Algorithm::Aes256Gcm.generate_key().unwrap();
    let sessions = RestSessionPool::new(reqwest::Client::new());
    sessions
        .session(async |session| {
            session
                .atomic(async |tx| kms.encrypt_dek(&tx, "k", &key).await)
                .await
        })
        .await
}

/// An AppRole login serves; every token of the role revoked, the next
/// operation logs in again and runs once more (P1-R of seedwork ADR-0048).
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn an_approle_credential_logs_in_again_when_its_tokens_are_revoked() {
    let name = "login-approle";
    transit_and_policy(name).await;
    let (role_id, secret_id) = approle(name).await;
    let recorder = Arc::new(Recorder::default());
    let credential = start(
        addr(),
        AppRoleProof {
            mount: format!("approle-{name}"),
            role_id,
            secret_id,
        },
        reqwest::Client::new(),
        pacing(|_| {}),
        Arc::clone(&recorder) as Arc<dyn LoginObserver>,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), credential.ready())
        .await
        .unwrap();
    assert!(
        encrypt(&credential, name)
            .await
            .unwrap()
            .starts_with(b"vault:v")
    );
    assert_eq!(recorder.logins(), 1);
    // The operator's kill switch: every token the role's mount issued.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    set(
        "POST",
        &format!("sys/leases/revoke-prefix/auth/approle-{name}/login"),
        json!({}),
    )
    .await;
    assert!(
        encrypt(&credential, name)
            .await
            .unwrap()
            .starts_with(b"vault:v")
    );
    assert_eq!(recorder.logins(), 2);
    credential.close().await;
}

/// A renewal ahead of the lease supersedes the token, which its own
/// `revoke-self` revokes once its grace is past.
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn a_superseded_token_is_revoked_by_its_own_revoke_self() {
    let name = "login-supersede";
    transit_and_policy(name).await;
    let (role_id, secret_id) = approle(name).await;
    let recorder = Arc::new(Recorder::default());
    let credential = start(
        addr(),
        AppRoleProof {
            mount: format!("approle-{name}"),
            role_id,
            secret_id,
        },
        reqwest::Client::new(),
        pacing(|p| {
            p.renew_cap = Duration::from_secs(3);
            p.grace = Duration::from_secs(1);
        }),
        Arc::clone(&recorder) as Arc<dyn LoginObserver>,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), credential.ready())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(recorder.logins() >= 2, "renewed ahead");
    let revoked: Vec<RevocationOutcome> = recorder
        .revoked
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.outcome)
        .collect();
    assert!(revoked.contains(&RevocationOutcome::Revoked), "{revoked:?}");
    assert!(
        encrypt(&credential, name)
            .await
            .unwrap()
            .starts_with(b"vault:v")
    );
    credential.close().await;
}

/// An ES256 JWT of `sub`, by `key`, for audience `vault`, valid ten
/// minutes.
#[allow(
    clippy::disallowed_methods,
    reason = "a JWT's claims are wall-clock times"
)]
fn jwt(key: &p256::ecdsa::SigningKey, sub: &str) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let header = BASE64_URL.encode(json!({ "alg": "ES256", "typ": "JWT" }).to_string());
    let claims = BASE64_URL.encode(
        json!({ "iss": "test-issuer", "sub": sub, "aud": "vault", "iat": now, "exp": now + 600 })
            .to_string(),
    );
    let input = format!("{header}.{claims}");
    let signature: p256::ecdsa::Signature = key.sign(input.as_bytes());
    format!("{input}.{}", BASE64_URL.encode(signature.to_bytes()))
}

/// A JWT login serves, and the proof is read anew at each login: the JWT
/// rewritten, the next login sends the new one (P1-J of seedwork ADR-0048).
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn a_jwt_credential_reads_its_proof_anew_at_each_login() {
    let name = "login-jwt";
    transit_and_policy(name).await;
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).unwrap();
    let key = p256::ecdsa::SigningKey::from_slice(&seed).unwrap();
    let der = key.verifying_key().to_public_key_der().unwrap();
    let pem = format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
        BASE64.encode(der.as_bytes())
    );
    let _ = as_root(
        "POST",
        &format!("sys/auth/jwt-{name}"),
        Some(json!({ "type": "jwt" })),
    )
    .await;
    set(
        "POST",
        &format!("auth/jwt-{name}/config"),
        json!({ "jwt_validation_pubkeys": [pem], "bound_issuer": "test-issuer" }),
    )
    .await;
    set(
        "POST",
        &format!("auth/jwt-{name}/role/r"),
        json!({ "role_type": "jwt", "user_claim": "sub", "bound_audiences": ["vault"],
                "token_policies": [name], "token_ttl": "300s", "token_max_ttl": "300s" }),
    )
    .await;
    let current = Arc::new(Mutex::new(jwt(&key, "first")));
    let recorder = Arc::new(Recorder::default());
    let credential = start(
        addr(),
        JwtProof {
            mount: format!("jwt-{name}"),
            jwt: Arc::clone(&current),
        },
        reqwest::Client::new(),
        pacing(|_| {}),
        Arc::clone(&recorder) as Arc<dyn LoginObserver>,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), credential.ready())
        .await
        .unwrap();
    assert!(
        encrypt(&credential, name)
            .await
            .unwrap()
            .starts_with(b"vault:v")
    );
    // The file rewritten with a token the KMS refuses, then the kill switch:
    // the next login reads it, and is refused.
    *current.lock().unwrap() = "not.a.jwt".to_owned();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    set(
        "POST",
        &format!("sys/leases/revoke-prefix/auth/jwt-{name}/login"),
        json!({}),
    )
    .await;
    let refused = encrypt(&credential, name).await.unwrap_err();
    assert!(refused.unauthorized(), "{refused:?}");
    // Rewritten with a good one: the next login, once the back-off is past,
    // reads and sends it.
    *current.lock().unwrap() = jwt(&key, "second");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        encrypt(&credential, name)
            .await
            .unwrap()
            .starts_with(b"vault:v")
    );
    assert_eq!(recorder.logins(), 2);
    credential.close().await;
}
