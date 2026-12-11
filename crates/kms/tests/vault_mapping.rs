//! How the Vault adapter reads Transit's answers and tells its `400`s
//! apart — against a scripted transport, no server.

#![cfg(feature = "vault")]

use std::sync::{Arc, Mutex};

use ascetic_ddd_kms::vault::{VaultRequest, VaultResponse, VaultTransport};
use std::num::NonZeroU32;

use ascetic_ddd_kms::{
    BoxError, Class, Error, KekOptions, KeyCustody, KeyFactsService, KeyForm, KeyKind, KeyLabel,
    KeyManagementService, KeyOptions, KeyVersionsService, KmsFacts, MacKeyCustody, MacService,
    Material, PublicKeyService, Signature, SignatureAlgorithm, SigningKeyCustody, SigningService,
    VaultTransitService,
};
use ascetic_ddd_session::rest::RestSession;
use ascetic_ddd_session::{RestSessionPool, Session, SessionPool};
use base64::Engine as _;
use serde_json::{Value, json};

/// Answers each call from a script of `(method, path under the mount)` →
/// response, and records what was asked.
#[derive(Default)]
struct Scripted {
    answers: Mutex<Vec<(&'static str, &'static str, u16, Value)>>,
    asked: Mutex<Vec<(String, String, Option<Value>)>>,
}

impl Scripted {
    fn answering(script: Vec<(&'static str, &'static str, u16, Value)>) -> Arc<Self> {
        Arc::new(Scripted {
            answers: Mutex::new(script),
            asked: Mutex::new(Vec::new()),
        })
    }

    fn asked(&self) -> Vec<(String, String, Option<Value>)> {
        self.asked.lock().unwrap().clone()
    }
}

impl VaultTransport for Scripted {
    async fn send(&self, request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
        // A call under the mount by its path there; any other, such as a
        // token's own `lookup-self`, by its path under `/v1/`.
        let path = request
            .url
            .strip_prefix("http://vault/v1/transit")
            .or_else(|| request.url.strip_prefix("http://vault/v1/"))
            .unwrap_or(&request.url)
            .to_owned();
        self.asked
            .lock()
            .unwrap()
            .push((request.method.to_owned(), path.clone(), request.body));
        let mut answers = self.answers.lock().unwrap();
        let at = answers
            .iter()
            .position(|(method, scripted, _, _)| *method == request.method && *scripted == path)
            .unwrap_or_else(|| panic!("no answer scripted for {} {path}", request.method));
        let (_, _, status, body) = answers.remove(at);
        Ok(VaultResponse::new(status, Some(body)))
    }
}

async fn with<T, Fut>(
    transport: &Arc<Scripted>,
    scope: impl FnOnce(RestSession<Scripted>, VaultTransitService) -> Fut + Send,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send,
    T: Send,
{
    let pool = RestSessionPool::from_shared(Arc::clone(transport));
    let kms = VaultTransitService::new("http://vault", "t");
    pool.session(async |session| session.atomic(async |tx| scope(tx, kms).await).await)
        .await
}

/// A custodian's service: built without a context, its KEKs declared
/// derived, as the users of its mount derive them (seedwork ADR-0050).
fn custodian() -> VaultTransitService {
    VaultTransitService::new("http://vault", "t").with_derived_keks(true)
}

/// The same, with a service built by the test.
async fn with_service<T, Fut>(
    transport: &Arc<Scripted>,
    kms: VaultTransitService,
    scope: impl FnOnce(RestSession<Scripted>, VaultTransitService) -> Fut + Send,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send,
    T: Send,
{
    let pool = RestSessionPool::from_shared(Arc::clone(transport));
    pool.session(async |session| session.atomic(async |tx| scope(tx, kms).await).await)
        .await
}

const ED25519: SignatureAlgorithm = SignatureAlgorithm::Ed25519;

/// A token's own read of itself, where every refusal is first read
/// (seedwork ADR-0048).
const LOOKUP_SELF: &str = "auth/token/lookup-self";

/// The KMS still takes the token: a `403` is the policy's.
fn token_alive() -> (&'static str, &'static str, u16, Value) {
    ("GET", LOOKUP_SELF, 200, json!({ "data": { "ttl": 3600 } }))
}

/// The KMS no longer takes the token: expired, revoked or unknown.
fn token_dead() -> (&'static str, &'static str, u16, Value) {
    (
        "GET",
        LOOKUP_SELF,
        403,
        json!({ "errors": ["permission denied"] }),
    )
}

#[tokio::test]
async fn a_signature_is_asked_in_jws_marshaling_and_parsed_from_its_versioned_text() {
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.sign.ed25519", 200, json!({})),
        (
            "POST",
            "/sign/t.sign.ed25519",
            200,
            json!({ "data": { "key_version": 3, "signature": "vault:v3:AQID" } }),
        ),
    ]);
    let signature = with(&transport, |tx, kms| async move {
        kms.sign(&tx, "t", ED25519, b"hi").await
    })
    .await
    .unwrap();
    assert_eq!(signature, Signature::new(ED25519, 3, vec![1, 2, 3]));
    let asked = transport.asked();
    assert_eq!(asked[0].2, Some(json!({ "type": "ed25519" })));
    assert_eq!(
        asked[1].2,
        Some(json!({ "input": "aGk=", "marshaling_algorithm": "jws" }))
    );
}

#[tokio::test]
async fn an_ecdsa_signature_names_its_hash_and_marshaling_on_both_sides() {
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.sign.ecdsa-p256", 200, json!({})),
        (
            "POST",
            "/sign/t.sign.ecdsa-p256",
            200,
            json!({ "data": { "signature": "vault:v1:AQID" } }),
        ),
        (
            "POST",
            "/verify/t.sign.ecdsa-p256",
            200,
            json!({ "data": { "valid": true } }),
        ),
    ]);
    with(&transport, |tx, kms| async move {
        let signature = kms
            .sign(&tx, "t", SignatureAlgorithm::EcdsaP256, b"hi")
            .await?;
        kms.verify(&tx, "t", b"hi", &signature).await
    })
    .await
    .unwrap();
    let asked = transport.asked();
    assert_eq!(asked[0].2, Some(json!({ "type": "ecdsa-p256" })));
    assert_eq!(
        asked[1].2,
        Some(
            json!({ "input": "aGk=", "marshaling_algorithm": "jws", "hash_algorithm": "sha2-256" })
        )
    );
    assert_eq!(
        asked[2].2,
        Some(json!({
            "input": "aGk=",
            "marshaling_algorithm": "jws",
            "hash_algorithm": "sha2-256",
            "signature": "vault:v1:AQID",
        }))
    );
}

#[tokio::test]
async fn a_refusal_of_verify_is_explained_by_one_read_of_the_key() {
    let signed_by = |version: u32| Signature::new(ED25519, version, vec![0; 64]);
    let key = |latest: u32, min_decryption: u32, min_encryption: u32| {
        json!({ "data": {
            "latest_version": latest,
            "min_decryption_version": min_decryption,
            "min_encryption_version": min_encryption,
        } })
    };
    // No such key: on a `400` and on a `403` alike.
    for status in [400, 403] {
        let transport = Scripted::answering(vec![
            (
                "POST",
                "/verify/t.sign.ed25519",
                status,
                json!({ "errors": ["signature verification key not found"] }),
            ),
            ("GET", "/keys/t.sign.ed25519", 404, json!({ "errors": [] })),
        ]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.verify(&tx, "t", b"hi", &signed_by(1)).await
        })
        .await;
        assert!(
            matches!(outcome, Err(Error::SigningKeyNotFound { ref tenant_id, algorithm: ED25519 }) if tenant_id == "t"),
            "{status}: {outcome:?}"
        );
    }
    // A version the key no longer serves.
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/verify/t.sign.ed25519",
            400,
            json!({ "errors": ["ciphertext or signature version is disallowed by policy (too old)"] }),
        ),
        ("GET", "/keys/t.sign.ed25519", 200, key(3, 2, 0)),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.verify(&tx, "t", b"hi", &signed_by(1)).await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::NoKeyOfVersion(1))),
        "{outcome:?}"
    );
    // A version that verifies and no longer signs serves a verification:
    // a `400` by it is not the version's fault but the request's own.
    for (version, floors) in [(1, (1, 0)), (2, (1, 3))] {
        let transport = Scripted::answering(vec![
            (
                "POST",
                "/verify/t.sign.ed25519",
                400,
                json!({ "errors": ["something else"] }),
            ),
            (
                "GET",
                "/keys/t.sign.ed25519",
                200,
                key(3, floors.0, floors.1),
            ),
        ]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.verify(&tx, "t", b"hi", &signed_by(version)).await
        })
        .await;
        assert!(
            matches!(outcome, Err(Error::Malformed(ref message)) if message.contains("something else")),
            "v{version}: {outcome:?}"
        );
    }
    // A `403` with the key there: the identity holds no `verify`, and no
    // retry under it mends that.
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/verify/t.sign.ed25519",
            403,
            json!({ "errors": ["1 error occurred:\n\t* permission denied\n\n"] }),
        ),
        ("GET", "/keys/t.sign.ed25519", 200, key(3, 1, 0)),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.verify(&tx, "t", b"hi", &signed_by(1)).await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Forbidden { ref tenant_id, operation: "verify" }) if tenant_id == "t"),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_signature_that_does_not_verify_is_said_so() {
    let transport = Scripted::answering(vec![(
        "POST",
        "/verify/t.sign.ed25519",
        200,
        json!({ "data": { "valid": false } }),
    )]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.verify(&tx, "t", b"hi", &Signature::new(ED25519, 1, vec![0; 64]))
            .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::InvalidSignature)),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a_mac_key_is_of_the_hmac_type_and_the_mac_is_parsed_from_its_versioned_text() {
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.mac.etag", 200, json!({})),
        (
            "POST",
            "/hmac/t.mac.etag",
            200,
            json!({ "data": { "hmac": "vault:v2:AQID" } }),
        ),
    ]);
    let mac = with(&transport, |tx, kms| async move {
        kms.mac(&tx, "t", &KeyLabel::new("etag").unwrap(), b"hi")
            .await
    })
    .await
    .unwrap();
    assert_eq!(mac.key_version(), 2);
    assert_eq!(mac.as_bytes(), &[1, 2, 3]);
    let asked = transport.asked();
    assert_eq!(asked[0].2, Some(json!({ "type": "hmac", "key_size": 32 })));
    assert_eq!(
        asked[1].2,
        Some(json!({ "input": "aGk=", "algorithm": "sha2-256" }))
    );
}

#[tokio::test]
async fn a_tenant_id_that_is_not_a_key_part_is_refused_before_any_call() {
    let transport = Scripted::answering(vec![]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign(&tx, "a/b", ED25519, b"hi").await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "a/b", ED25519, version(1), b"hi")
            .await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    let outcome = with(&transport, |tx, kms| async move {
        kms.public_keys(&tx, "a/b", ED25519).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    assert!(transport.asked().is_empty());
}

fn version(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
}

/// A pinned signature, its refusal scripted as `status` and the key's
/// description as `key` (`None`: the read answers 404).
async fn pinned(n: u32, status: u16, key: Option<Value>) -> (Result<Signature, Error>, usize) {
    let mut script = vec![(
        "POST",
        "/sign/t.sign.ed25519",
        status,
        json!({ "errors": ["refused"] }),
    )];
    match key {
        Some(key) => script.push(("GET", "/keys/t.sign.ed25519", 200, key)),
        None => script.push(("GET", "/keys/t.sign.ed25519", 404, json!({ "errors": [] }))),
    }
    let transport = Scripted::answering(script);
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(n), b"hi")
            .await
    })
    .await;
    (outcome, transport.asked().len())
}

fn signing_key(latest: u32, min_decryption: u32, min_encryption: u32) -> Value {
    json!({ "data": {
        "type": "ed25519",
        "latest_version": latest,
        "min_decryption_version": min_decryption,
        "min_encryption_version": min_encryption,
    } })
}

#[tokio::test]
async fn a_pinned_signature_names_its_version_and_makes_no_key() {
    let transport = Scripted::answering(vec![(
        "POST",
        "/sign/t.sign.ed25519",
        200,
        json!({ "data": { "key_version": 2, "signature": "vault:v2:AQID" } }),
    )]);
    let signature = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(2), b"hi")
            .await
    })
    .await
    .unwrap();
    assert_eq!(signature, Signature::new(ED25519, 2, vec![1, 2, 3]));
    let asked = transport.asked();
    assert_eq!(asked.len(), 1, "no `POST keys/…`: {asked:?}");
    assert_eq!(
        asked[0].2,
        Some(json!({ "input": "aGk=", "marshaling_algorithm": "jws", "key_version": 2 }))
    );
}

#[tokio::test]
async fn a_pinned_signature_by_another_version_than_asked_is_refused() {
    let transport = Scripted::answering(vec![(
        "POST",
        "/sign/t.sign.ed25519",
        200,
        json!({ "data": { "key_version": 3, "signature": "vault:v3:AQID" } }),
    )]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(2), b"hi")
            .await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
}

#[tokio::test]
async fn a_refusal_of_a_pinned_signature_is_explained_by_one_read_of_the_key() {
    // No such key: Transit's 400.
    let (outcome, _) = pinned(1, 400, None).await;
    assert!(
        matches!(outcome, Err(Error::SigningKeyNotFound { ref tenant_id, algorithm: ED25519 }) if tenant_id == "t"),
        "{outcome:?}"
    );
    // Above the latest: Transit's 500.
    let (outcome, _) = pinned(3, 500, Some(signing_key(2, 1, 0))).await;
    assert!(
        matches!(outcome, Err(Error::NoKeyOfVersion(3))),
        "{outcome:?}"
    );
    // Retired, the signing floor left at 0: a 500 too.
    let (outcome, _) = pinned(1, 500, Some(signing_key(3, 2, 0))).await;
    assert!(
        matches!(outcome, Err(Error::NoKeyOfVersion(1))),
        "{outcome:?}"
    );
    // Below the floor the key signs from, while it still verifies.
    let (outcome, _) = pinned(2, 500, Some(signing_key(3, 1, 3))).await;
    assert!(
        matches!(outcome, Err(Error::NoKeyOfVersion(2))),
        "{outcome:?}"
    );
    // A 500 the read does not explain stays Vault's, of the moment.
    let (outcome, _) = pinned(2, 500, Some(signing_key(3, 1, 0))).await;
    assert!(
        matches!(outcome, Err(Error::Vault { status: 500, .. })),
        "{outcome:?}"
    );
    // A 400 the read does not explain is the request's own fault.
    let (outcome, _) = pinned(2, 400, Some(signing_key(3, 1, 0))).await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    // A 403 with the key there: no retry under this identity mends it.
    let (outcome, _) = pinned(2, 403, Some(signing_key(3, 1, 0))).await;
    assert!(
        matches!(outcome, Err(Error::Forbidden { ref tenant_id, operation: "sign" }) if tenant_id == "t"),
        "{outcome:?}"
    );
}

/// A `403` the key's read cannot explain — the read refused too — is read
/// by the token's own `lookup-self` (seedwork ADR-0048): dead, the caller's
/// credentials, as it came; alive, the policy's.
#[tokio::test]
async fn a_403_on_the_read_too_is_the_token_s_when_it_is_dead_and_the_policy_s_when_alive() {
    let refused = |lookup: (&'static str, &'static str, u16, Value)| {
        Scripted::answering(vec![
            (
                "POST",
                "/sign/t.sign.ed25519",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            (
                "GET",
                "/keys/t.sign.ed25519",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            lookup,
        ])
    };
    let transport = refused(token_dead());
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(1), b"hi")
            .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Vault { status: 403, .. })),
        "{outcome:?}"
    );
    assert!(outcome.unwrap_err().unauthorized());
    let transport = refused(token_alive());
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(1), b"hi")
            .await
    })
    .await;
    assert!(
        matches!(
            outcome,
            Err(Error::Forbidden {
                operation: "sign",
                ..
            })
        ),
        "{outcome:?}"
    );
    assert!(!outcome.unwrap_err().unauthorized());
    // A Vault unavailable is not read again.
    let transport = Scripted::answering(vec![(
        "POST",
        "/sign/t.sign.ed25519",
        503,
        json!({ "errors": ["Vault is sealed"] }),
    )]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.sign_with_version(&tx, "t", ED25519, version(1), b"hi")
            .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Vault { status: 503, .. })),
        "{outcome:?}"
    );
    assert_eq!(transport.asked().len(), 1, "no read on a 503");
}

/// A P-256 key Transit made, its public key as Transit published it, and a
/// signature Transit made over `hello` — verified by openssl, independently
/// of the code under test (`openssl dgst -sha256 -verify`, the point it
/// printed below).
const P256_PEM: &str = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE9WuXrrF/FhVQHsYXXTu0j6DbT5yz\n9HglKvquboy6CfVASdzEUYdSCDev1ycaFZLIqJZMhEbJqhDNFObTr6vByg==\n-----END PUBLIC KEY-----\n";
const P256_SIGNATURE: &str =
    "phAtQ5-wbgiRc1M0pycij5MXUyg6hI635jVUGDFKVgaaHU-8W9AS744l83OB9OVKU2UeuOPgZlj8gXqqOjHayQ";
const P256_POINT: &str = "04f56b97aeb17f1615501ec6175d3bb48fa0db4f9cb3f478252afaae6e8cba09f54049dcc45187520837afd7271a1592c8a8964c8446c9aa10cd14e6d3afabc1ca";
/// The same for Ed25519 (`openssl pkeyutl -verify -rawin`).
const ED25519_PUBLIC: &str = "1sY8fbB3YT3rsSw7z4GJnLdGUPUlh8Yud6ocd687D/o=";
const ED25519_SIGNATURE: &str =
    "LYNckKjG1Xm7xx-U9Rlm_zaBqXfCoINTI90TPfBvFOLOjaifTfzNK9NT-ThKj-6KMR3IQ2ySCW1fcv5HWXy1BA";

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn described(kind: &str, oldest: u32, keys: Value) -> Value {
    json!({ "data": {
        "type": kind,
        "latest_version": 3,
        "min_decryption_version": oldest,
        "min_encryption_version": 0,
        "keys": keys,
    } })
}

#[tokio::test]
async fn the_public_keys_are_the_versions_served_read_into_the_model_s_form() {
    let p256 = SignatureAlgorithm::EcdsaP256;
    let transport = Scripted::answering(vec![(
        "GET",
        "/keys/t.sign.ecdsa-p256",
        200,
        // Version 1 is retired: Transit may still list it before a trim.
        described(
            "ecdsa-p256",
            2,
            json!({
                "1": { "public_key": P256_PEM },
                "2": { "public_key": P256_PEM },
                "3": { "public_key": P256_PEM.replace('\n', "\r\n") },
            }),
        ),
    )]);
    let keyring = with(&transport, |tx, kms| async move {
        kms.public_keys(&tx, "t", p256).await
    })
    .await
    .unwrap();
    assert_eq!(keyring.algorithm(), p256);
    assert_eq!(keyring.iter().map(|(v, _)| v).collect::<Vec<_>>(), [2, 3]);
    let key = keyring.get(2).unwrap();
    assert_eq!(key.as_bytes(), hex(P256_POINT).as_slice());
    assert_eq!(keyring.get(3), Some(key));
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(P256_SIGNATURE)
        .unwrap();
    key.verify(b"hello", &Signature::new(p256, 2, signature.clone()))
        .unwrap();
    assert!(matches!(
        key.verify(b"hellp", &Signature::new(p256, 2, signature)),
        Err(Error::InvalidSignature)
    ));

    let transport = Scripted::answering(vec![(
        "GET",
        "/keys/t.sign.ed25519",
        200,
        described(
            "ed25519",
            1,
            json!({ "1": { "public_key": ED25519_PUBLIC } }),
        ),
    )]);
    let keyring = with(&transport, |tx, kms| async move {
        kms.public_keys(&tx, "t", ED25519).await
    })
    .await
    .unwrap();
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(ED25519_SIGNATURE)
        .unwrap();
    keyring
        .get(1)
        .unwrap()
        .verify(b"hello", &Signature::new(ED25519, 1, signature))
        .unwrap();
}

#[tokio::test]
async fn the_public_keys_of_a_missing_key_of_another_type_or_another_armor_are_refused() {
    let p256 = SignatureAlgorithm::EcdsaP256;
    let transport = Scripted::answering(vec![(
        "GET",
        "/keys/t.sign.ecdsa-p256",
        404,
        json!({ "errors": [] }),
    )]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.public_keys(&tx, "t", p256).await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::SigningKeyNotFound { algorithm, .. }) if algorithm == p256),
        "{outcome:?}"
    );
    for answer in [
        described("ecdsa-p384", 1, json!({ "1": { "public_key": P256_PEM } })),
        described(
            "ecdsa-p256",
            1,
            json!({ "1": { "public_key": P256_PEM.replace("PUBLIC KEY", "CERTIFICATE") } }),
        ),
        described("ecdsa-p256", 1, json!({ "1": {} })),
    ] {
        let transport = Scripted::answering(vec![("GET", "/keys/t.sign.ecdsa-p256", 200, answer)]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.public_keys(&tx, "t", p256).await
        })
        .await;
        assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    }
}

fn key_description(latest: u32, oldest: u32, derived: bool) -> Value {
    key_of_type("aes256-gcm96", latest, oldest, derived)
}

/// A key as `GET keys/{name}` describes it — and, on Vault 1.21, as the
/// answer to `POST keys/{name}` does — made in the KMS and never let out:
/// both flags false, not imported, neither restored nor backed up.
fn key_of_type(key_type: &str, latest: u32, oldest: u32, derived: bool) -> Value {
    json!({ "data": {
        "type": key_type,
        "latest_version": latest,
        "min_decryption_version": oldest,
        "min_encryption_version": 0,
        "derived": derived,
        "exportable": false,
        "allow_plaintext_backup": false,
        "imported_key": false,
    } })
}

#[tokio::test]
async fn managed_keys_are_made_by_nobody_here_and_a_missing_one_is_said_so() {
    // A producer under managed keys asks for a data key and nothing else;
    // Transit's 400 for a missing key is read as such.
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/datakey/plaintext/t",
            400,
            json!({ "errors": ["encryption key not found"] }),
        ),
        ("GET", "/keys/t", 404, json!({ "errors": [] })),
    ]);
    let kms = VaultTransitService::new("http://vault", "t").managed_keys();
    let outcome = with_service(&transport, kms, |tx, kms| async move {
        kms.generate_dek(&tx, "t").await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::KekNotFound { ref tenant_id, key_version: None }) if tenant_id == "t"),
        "{outcome:?}"
    );
    assert_eq!(outcome.as_ref().unwrap_err().class(), Class::Gone);
    let asked = transport.asked();
    assert!(
        asked
            .iter()
            .all(|(method, path, _)| !(method == "POST" && path == "/keys/t")),
        "no key was made: {asked:?}"
    );
}

/// A route no mount serves — a mount missing or misnamed — as Transit
/// answers it when the policy lets the request reach its router.
fn no_route() -> Value {
    json!({ "errors": ["no handler for route \"transit/x\". route entry not found."] })
}

#[tokio::test]
async fn a_direct_404_on_a_kek_operation_is_a_route_not_a_key_and_reads_nothing() {
    // Transit answers a missing key on these paths 400 (measured, Vault
    // 1.21.4): a 404 is a route, never a key, and no Tenant is read as
    // shredded for a mount's name (seedwork ADR-0039 decision 8).
    let managed = || VaultTransitService::new("http://vault", "t").managed_keys();
    let made = || VaultTransitService::new("http://vault", "t");
    let one = |path: &'static str| Scripted::answering(vec![("POST", path, 404, no_route())]);
    let outcomes = vec![
        ("datakey", {
            let transport = one("/datakey/plaintext/t");
            let outcome = with_service(&transport, managed(), |tx, kms| async move {
                kms.generate_dek(&tx, "t").await.map(|_| ())
            })
            .await;
            (outcome, transport.asked().len())
        }),
        ("encrypt", {
            let transport = one("/encrypt/t");
            let outcome = with_service(&transport, managed(), |tx, kms| async move {
                kms.encrypt_dek(&tx, "t", &ascetic_ddd_kms::Key::new(vec![1; 32]))
                    .await
                    .map(|_| ())
            })
            .await;
            (outcome, transport.asked().len())
        }),
        ("decrypt", {
            let transport = one("/decrypt/t");
            let outcome = with_service(&transport, managed(), |tx, kms| async move {
                kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await.map(|_| ())
            })
            .await;
            (outcome, transport.asked().len())
        }),
        ("rewrap", {
            let transport = one("/rewrap/t");
            let outcome = with_service(&transport, managed(), |tx, kms| async move {
                kms.rewrap_dek(&tx, "t", b"vault:v1:abc").await.map(|_| ())
            })
            .await;
            (outcome, transport.asked().len())
        }),
        ("the key made first", {
            let transport = one("/keys/t");
            let outcome = with_service(&transport, made(), |tx, kms| async move {
                kms.generate_dek(&tx, "t").await.map(|_| ())
            })
            .await;
            (outcome, transport.asked().len())
        }),
    ];
    for (operation, (outcome, asked)) in outcomes {
        assert!(
            matches!(outcome, Err(Error::Vault { status: 404, .. })),
            "{operation}: {outcome:?}"
        );
        assert_eq!(outcome.unwrap_err().class(), Class::Moment, "{operation}");
        assert_eq!(asked, 1, "{operation}: nothing read to explain a route");
    }
}

#[tokio::test]
async fn a_400_whose_read_fails_or_finds_no_route_is_of_the_moment() {
    // What the 400 means is not known when the read does not answer: as it
    // came, of the moment — never the request's fault, which would park.
    for (read_status, read_body) in [
        (503, json!({ "errors": ["Vault is sealed"] })),
        (404, no_route()),
    ] {
        for (operation, path) in [
            ("datakey", "/datakey/plaintext/t"),
            ("decrypt", "/decrypt/t"),
        ] {
            let transport = Scripted::answering(vec![
                ("POST", path, 400, json!({ "errors": ["something"] })),
                ("GET", "/keys/t", read_status, read_body.clone()),
            ]);
            let kms = VaultTransitService::new("http://vault", "t").managed_keys();
            let outcome = with_service(&transport, kms, |tx, kms| async move {
                if operation == "datakey" {
                    kms.generate_dek(&tx, "t").await.map(|_| ())
                } else {
                    kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await.map(|_| ())
                }
            })
            .await;
            assert!(
                matches!(outcome, Err(Error::Vault { status: 400, .. })),
                "{operation} with the read {read_status}: {outcome:?}"
            );
            assert_eq!(outcome.unwrap_err().class(), Class::Moment);
        }
    }
}

#[tokio::test]
async fn the_context_travels_with_every_kek_operation_and_a_key_made_is_derived() {
    let context = base64::engine::general_purpose::STANDARD.encode("policy.lifecycle");
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t", 204, json!({})),
        (
            "POST",
            "/datakey/plaintext/t",
            200,
            json!({ "data": { "plaintext": base64::engine::general_purpose::STANDARD.encode([7u8; 32]), "ciphertext": "vault:v1:abc" } }),
        ),
        (
            "POST",
            "/decrypt/t",
            200,
            json!({ "data": { "plaintext": base64::engine::general_purpose::STANDARD.encode([7u8; 32]) } }),
        ),
    ]);
    let kms =
        VaultTransitService::new("http://vault", "t").with_derivation_context("policy.lifecycle");
    with_service(&transport, kms, |tx, kms| async move {
        let (_, wrapped) = kms.generate_dek(&tx, "t").await?;
        kms.decrypt_dek(&tx, "t", &wrapped).await?;
        Ok::<_, Error>(())
    })
    .await
    .unwrap();
    let asked = transport.asked();
    let body_of = |path: &str| {
        asked
            .iter()
            .find(|(_, asked, _)| asked == path)
            .and_then(|(_, _, body)| body.clone())
            .unwrap_or_else(|| panic!("{path} was not asked: {asked:?}"))
    };
    assert_eq!(body_of("/keys/t")["derived"], json!(true));
    assert_eq!(body_of("/datakey/plaintext/t")["context"], json!(context));
    assert_eq!(body_of("/decrypt/t")["context"], json!(context));
}

#[tokio::test]
async fn a_400_on_decrypt_is_explained_by_one_read_of_the_key() {
    // The key is gone.
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/decrypt/t",
            400,
            json!({ "errors": ["encryption key not found"] }),
        ),
        ("GET", "/keys/t", 404, json!({ "errors": [] })),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::KekNotFound { ref tenant_id, .. }) if tenant_id == "t"),
        "{outcome:?}"
    );
    // The version was retired.
    let transport = Scripted::answering(vec![
        ("POST", "/decrypt/t", 400, json!({ "errors": ["too old"] })),
        ("GET", "/keys/t", 200, key_description(3, 2, false)),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::NoKeyOfVersion(1))),
        "{outcome:?}"
    );
    // The key is there and serves the version: the request's own fault —
    // a wrong context, bytes changed — which no retry mends.
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/decrypt/t",
            400,
            json!({ "errors": ["cipher: message authentication failed"] }),
        ),
        ("GET", "/keys/t", 200, key_description(3, 1, true)),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Decrypt)), "{outcome:?}");
}

#[tokio::test]
async fn a_403_on_decrypt_is_forbidden_when_the_key_is_there() {
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/decrypt/t",
            403,
            json!({ "errors": ["permission denied"] }),
        ),
        ("GET", "/keys/t", 200, key_description(1, 1, true)),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Forbidden { ref tenant_id, operation: "decrypt" }) if tenant_id == "t"),
        "{outcome:?}"
    );
    // The key is not there, but Vault checks the policy before it looks
    // the key up (measured, Vault 1.21.4): a 403 proves nothing of the key —
    // never a key not there, which would read a policy's drift as the
    // Tenant shredded (seedwork ADR-0039). The token's own read says whose
    // it is (seedwork ADR-0048): alive, the policy's; dead, the caller's
    // credentials, as it came.
    for (lookup, alive) in [(token_alive(), true), (token_dead(), false)] {
        let transport = Scripted::answering(vec![
            (
                "POST",
                "/decrypt/t",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            ("GET", "/keys/t", 404, json!({ "errors": [] })),
            lookup,
        ]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
        })
        .await;
        let error = outcome.unwrap_err();
        if alive {
            assert!(
                matches!(
                    error,
                    Error::Forbidden {
                        operation: "decrypt",
                        ..
                    }
                ),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(error, Error::Vault { status: 403, .. }),
                "{error:?}"
            );
            assert_eq!(error.class(), Class::Moment);
            assert!(error.unauthorized());
        }
    }
    // The read is refused too: read the same way.
    for (lookup, alive) in [(token_alive(), true), (token_dead(), false)] {
        let transport = Scripted::answering(vec![
            (
                "POST",
                "/decrypt/t",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            (
                "GET",
                "/keys/t",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            lookup,
        ]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await
        })
        .await;
        let error = outcome.unwrap_err();
        assert_eq!(matches!(error, Error::Forbidden { .. }), alive, "{error:?}");
        assert_eq!(error.unauthorized(), !alive, "{error:?}");
    }
}

#[tokio::test]
async fn custody_makes_a_derived_key_with_its_rotation_and_refuses_one_that_exists_otherwise() {
    let options = KekOptions {
        derived: true,
        auto_rotate_period: Some(std::time::Duration::from_secs(30 * 24 * 3600)),
    };
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t", 204, json!({})),
        ("GET", "/keys/t", 200, key_description(1, 1, true)),
        ("POST", "/keys/t/config", 204, json!({})),
    ]);
    let made = {
        let options = options.clone();
        with_service(&transport, custodian(), |tx, kms| async move {
            kms.create_kek(&tx, "t", &options).await
        })
        .await
        .unwrap()
    };
    assert_eq!(made, 1);
    let asked = transport.asked();
    let (_, _, creation) = &asked[0];
    assert_eq!(creation.as_ref().unwrap()["derived"], json!(true));
    assert_eq!(
        creation.as_ref().unwrap()["auto_rotate_period"],
        json!(2_592_000)
    );
    let (_, _, config) = &asked[2];
    assert_eq!(
        config.as_ref().unwrap()["auto_rotate_period"],
        json!(2_592_000)
    );
    // Transit leaves a key that exists as it is and says nothing: the read
    // tells that it is not derived, and that cannot be changed.
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t", 204, json!({})),
        ("GET", "/keys/t", 200, key_description(4, 1, false)),
    ]);
    let outcome = with_service(&transport, custodian(), |tx, kms| async move {
        kms.create_kek(&tx, "t", &options).await
    })
    .await;
    assert!(
        matches!(
            &outcome,
            Err(Error::Conflict { tenant_id, found, asked, material: Some(_), .. })
                if tenant_id == "t" && !found.derived && asked.derived
        ),
        "{outcome:?}"
    );
}

/// A retirement reads the key once: a bound at or below the floor writes
/// nothing — Transit would lower the floor when asked — one above the
/// latest is refused, and a signing floor of the key's own below the bound
/// is raised with it in the one write.
#[tokio::test]
async fn a_retirement_reads_once_and_never_lowers_the_floor() {
    for stale in [2, 3] {
        let transport =
            Scripted::answering(vec![("GET", "/keys/t", 200, key_description(5, 3, false))]);
        with(&transport, |tx, kms| async move {
            kms.retire_kek_versions_before(&tx, "t", stale).await
        })
        .await
        .unwrap();
        assert_eq!(transport.asked().len(), 1, "a read, and no write");
    }
    let transport = Scripted::answering(vec![
        ("GET", "/keys/t", 200, key_description(5, 3, false)),
        ("POST", "/keys/t/config", 204, json!({})),
    ]);
    with(&transport, |tx, kms| async move {
        kms.retire_kek_versions_before(&tx, "t", 4).await
    })
    .await
    .unwrap();
    assert_eq!(
        transport.asked()[1].2.as_ref().unwrap(),
        &json!({ "min_decryption_version": 4 })
    );
    let mut floored = key_description(5, 3, false);
    floored["data"]["min_encryption_version"] = json!(2);
    let transport = Scripted::answering(vec![
        ("GET", "/keys/t", 200, floored),
        ("POST", "/keys/t/config", 204, json!({})),
    ]);
    with(&transport, |tx, kms| async move {
        kms.retire_kek_versions_before(&tx, "t", 4).await
    })
    .await
    .unwrap();
    assert_eq!(
        transport.asked()[1].2.as_ref().unwrap(),
        &json!({ "min_decryption_version": 4, "min_encryption_version": 4 })
    );
    let transport =
        Scripted::answering(vec![("GET", "/keys/t", 200, key_description(5, 3, false))]);
    let above = with(&transport, |tx, kms| async move {
        kms.retire_kek_versions_before(&tx, "t", 6).await
    })
    .await;
    assert!(matches!(above, Err(Error::NoKeyOfVersion(6))), "{above:?}");
    assert_eq!(transport.asked().len(), 1);
    let transport = Scripted::answering(vec![("GET", "/keys/t", 404, json!({ "errors": [] }))]);
    let missing = with(&transport, |tx, kms| async move {
        kms.retire_kek_versions_before(&tx, "t", 2).await
    })
    .await;
    assert!(
        matches!(missing, Err(Error::KekNotFound { .. })),
        "{missing:?}"
    );
}

/// Under managed keys `sign` and `mac` ask Transit nothing but the
/// operation, and a key that is not there is named by one read.
#[tokio::test]
async fn managed_signing_and_macs_make_no_key_and_a_missing_one_is_said_so() {
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/sign/t.sign.ed25519",
            400,
            json!({ "errors": ["signing key not found"] }),
        ),
        ("GET", "/keys/t.sign.ed25519", 404, json!({ "errors": [] })),
        (
            "POST",
            "/hmac/t.mac.etag",
            400,
            json!({ "errors": ["encryption key not found"] }),
        ),
        ("GET", "/keys/t.mac.etag", 404, json!({ "errors": [] })),
    ]);
    let kms = VaultTransitService::new("http://vault", "t").managed_keys();
    let (signed, maced) = with_service(&transport, kms, |tx, kms| async move {
        let signed = kms
            .sign(&tx, "t", SignatureAlgorithm::Ed25519, b"hello")
            .await;
        let maced = kms
            .mac(&tx, "t", &KeyLabel::new("etag").unwrap(), b"hello")
            .await;
        Ok((signed, maced))
    })
    .await
    .unwrap();
    assert!(
        matches!(signed, Err(Error::SigningKeyNotFound { .. })),
        "{signed:?}"
    );
    assert!(
        matches!(maced, Err(Error::MacKeyNotFound { ref purpose, .. }) if purpose == "etag"),
        "{maced:?}"
    );
    assert!(
        transport
            .asked()
            .iter()
            .all(|(method, path, _)| !(method == "POST" && path.starts_with("/keys/"))),
        "nothing was made: {:?}",
        transport.asked()
    );
}

/// A rotation asks Transit to rotate and nothing else — it makes no first
/// version — and takes the new version from the answer.
#[tokio::test]
async fn a_rotation_never_makes_the_first_version() {
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/keys/t.sign.ed25519/rotate",
            400,
            json!({ "errors": ["key not found"] }),
        ),
        ("GET", "/keys/t.sign.ed25519", 404, json!({ "errors": [] })),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.rotate_signing_key(&tx, "t", SignatureAlgorithm::Ed25519)
            .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::SigningKeyNotFound { .. })),
        "{outcome:?}"
    );
    assert_eq!(
        transport.asked().len(),
        2,
        "no making: {:?}",
        transport.asked()
    );
    let transport = Scripted::answering(vec![(
        "POST",
        "/keys/t.mac.etag/rotate",
        200,
        key_of_type("hmac", 3, 1, false),
    )]);
    let rotated = with(&transport, |tx, kms| async move {
        kms.rotate_mac_key(&tx, "t", &KeyLabel::new("etag").unwrap())
            .await
    })
    .await
    .unwrap();
    assert_eq!(rotated, 3);
    assert_eq!(transport.asked().len(), 1, "the version is the answer's");
}

/// The making of a key reads the key after it — the create's answer is
/// not trusted, Vault 1.11 answers it with nothing (seedwork ADR-0049) —
/// and holds what is there to what was asked.
#[tokio::test]
async fn custody_makes_a_key_of_its_type_and_refuses_another() {
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/keys/t.sign.ed25519",
            200,
            key_of_type("ed25519", 2, 1, false),
        ),
        (
            "GET",
            "/keys/t.sign.ed25519",
            200,
            key_of_type("ed25519", 2, 1, false),
        ),
    ]);
    let made = with(&transport, |tx, kms| async move {
        kms.create_signing_key(
            &tx,
            "t",
            SignatureAlgorithm::Ed25519,
            &KeyOptions::default(),
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(made, 2);
    assert_eq!(
        transport.asked()[0].2.as_ref().unwrap(),
        &json!({ "type": "ed25519" })
    );
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/keys/t.sign.ed25519",
            200,
            key_of_type("ecdsa-p256", 1, 1, false),
        ),
        (
            "GET",
            "/keys/t.sign.ed25519",
            200,
            key_of_type("ecdsa-p256", 1, 1, false),
        ),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.create_signing_key(
            &tx,
            "t",
            SignatureAlgorithm::Ed25519,
            &KeyOptions::default(),
        )
        .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Conflict { .. })),
        "{outcome:?}"
    );
    let transport = Scripted::answering(vec![
        (
            "POST",
            "/keys/t.mac.etag",
            200,
            key_of_type("hmac", 1, 1, true),
        ),
        (
            "GET",
            "/keys/t.mac.etag",
            200,
            key_of_type("hmac", 1, 1, true),
        ),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.create_mac_key(
            &tx,
            "t",
            &KeyLabel::new("etag").unwrap(),
            &KeyOptions::default(),
        )
        .await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Conflict { .. })),
        "a derived MAC key: {outcome:?}"
    );
    assert_eq!(
        transport.asked()[0].2.as_ref().unwrap(),
        &json!({ "type": "hmac", "key_size": 32 })
    );
}

/// A `200` whose body is not what Vault writes — no `data.plaintext`, or
/// one that is not base64, a signature that is not JWS — is an answer that
/// could not be read: `Vault { status: 200 }`, of the moment, never the
/// request's fault, so that the message it would open is not parked for
/// good (ADR-0039 decision 8, ADR-0040).
#[tokio::test]
async fn an_answer_that_cannot_be_read_is_of_the_moment_never_the_request_s_fault() {
    let plaintext = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
    for (path, body) in [
        ("/decrypt/t", json!({ "data": {} })),
        (
            "/decrypt/t",
            json!({ "data": { "plaintext": "not base64!" } }),
        ),
        (
            "/datakey/plaintext/t",
            json!({ "data": { "plaintext": plaintext } }),
        ),
        (
            "/datakey/plaintext/t",
            json!({ "data": { "ciphertext": "vault:v1:abc" } }),
        ),
    ] {
        let mut script = vec![("POST", path, 200, body.clone())];
        if path.starts_with("/datakey") {
            script.insert(0, ("POST", "/keys/t", 204, json!({})));
        }
        let transport = Scripted::answering(script);
        let outcome = with(&transport, |tx, kms| async move {
            if path.starts_with("/decrypt") {
                kms.decrypt_dek(&tx, "t", b"vault:v1:abc").await.map(|_| ())
            } else {
                kms.generate_dek(&tx, "t").await.map(|_| ())
            }
        })
        .await;
        let error = outcome.unwrap_err();
        assert!(
            matches!(&error, Error::Vault { status: 200, path: asked, .. } if asked == path),
            "{path} {body}: {error}"
        );
        assert_eq!(error.class(), Class::Moment, "{path} {body}");
    }
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.sign.ed25519", 200, json!({})),
        (
            "POST",
            "/sign/t.sign.ed25519",
            200,
            json!({ "data": { "signature": "vault:v1:!!" } }),
        ),
    ]);
    let signed = with(&transport, |tx, kms| async move {
        kms.sign(&tx, "t", ED25519, b"message").await
    })
    .await;
    let error = signed.unwrap_err();
    assert_eq!(error.class(), Class::Moment, "{error}");
}

/// Whether a tenant has a key is one read of it, which makes none (seedwork
/// ADR-0042 decision 9): a service that may only unwrap on a channel holds
/// the read, and an opening end tells a key gone from a mount wiped by it.
#[tokio::test]
async fn whether_a_tenant_has_a_key_is_one_read_that_makes_none() {
    let transport = Scripted::answering(vec![
        (
            "GET",
            "/keys/sentinel",
            200,
            json!({ "data": { "latest_version": 1 } }),
        ),
        ("GET", "/keys/shredded", 404, json!({ "errors": [] })),
    ]);
    let (there, gone) = with(&transport, |tx, kms| async move {
        Ok((
            kms.key_exists(&tx, "sentinel").await?,
            kms.key_exists(&tx, "shredded").await?,
        ))
    })
    .await
    .unwrap();
    assert!(there, "a key there reads as there");
    assert!(!gone, "a key not there reads as not there");
    let asked = transport.asked();
    assert_eq!(asked.len(), 2, "two reads, nothing made: {asked:?}");
    assert!(asked.iter().all(|(method, _, _)| method == "GET"));
}

/// A refusal Vault did not explain names no path in its text — a key's name
/// is its tenant's — and a `403` of it is the caller's credentials.
#[tokio::test]
async fn an_unexplained_refusal_names_no_path_and_a_403_is_unauthorized() {
    let transport = Scripted::answering(vec![
        (
            "GET",
            "/keys/tenant-secret",
            403,
            json!({ "errors": ["permission denied"] }),
        ),
        token_dead(),
    ]);
    let error = with(&transport, |tx, kms| async move {
        kms.key_exists(&tx, "tenant-secret").await
    })
    .await
    .unwrap_err();
    let text = error.to_string();
    assert!(
        !text.contains("tenant-secret"),
        "a tenant in the text: {text}"
    );
    assert!(text.contains("403") && text.contains("GET"), "{text}");
    assert!(error.unauthorized(), "{error:?}");
}

/// A rate limit's answer quotes the request's path, whose last part is the
/// key's name, its tenant's: the error's text names it nowhere (seedwork
/// ADR-0046).
#[tokio::test]
async fn a_quota_s_answer_names_no_tenant() {
    const TENANT: &str = "0190a01a-7e5b-7d80-a000-00000000e001";
    let path: &'static str = Box::leak(format!("/datakey/plaintext/{TENANT}").into_boxed_str());
    let transport = Scripted::answering(vec![(
        "POST",
        path,
        429,
        json!({ "errors": [format!(
            "request path \"transit-bus/datakey/plaintext/{TENANT}\": rate limit quota exceeded"
        )] }),
    )]);
    let refused = with_service(
        &transport,
        VaultTransitService::new("http://vault", "t").managed_keys(),
        |tx, kms| async move { kms.generate_dek(&tx, TENANT).await.map(|_| ()) },
    )
    .await
    .unwrap_err();
    assert_eq!(refused.class(), Class::Unavailable, "{refused}");
    assert!(!refused.to_string().contains(TENANT), "{refused}");
    assert!(refused.to_string().contains("<key>"), "{refused}");
}

/// A making refused is read by the token's own `lookup-self`, as every
/// other refusal is (seedwork ADR-0048): alive, the policy's — the custody
/// is not this identity's; dead, the caller's credentials, as it came;
/// never "any 403 is forbidden", which read a dead token as a policy's
/// drift, for good.
#[tokio::test]
async fn a_making_refused_is_the_policy_s_only_under_a_live_token() {
    for (lookup, alive) in [(token_alive(), true), (token_dead(), false)] {
        let transport = Scripted::answering(vec![
            (
                "POST",
                "/keys/t",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            lookup,
        ]);
        let error = with(&transport, |tx, kms| async move {
            kms.create_kek(&tx, "t", &KekOptions::default()).await
        })
        .await
        .unwrap_err();
        if alive {
            assert!(
                matches!(
                    error,
                    Error::Forbidden {
                        operation: "create",
                        ..
                    }
                ),
                "{error:?}"
            );
        } else {
            assert!(
                matches!(error, Error::Vault { status: 403, .. }),
                "{error:?}"
            );
            assert!(error.unauthorized());
        }
    }
    // A Vault that cannot answer is not read.
    let transport = Scripted::answering(vec![(
        "POST",
        "/keys/t",
        503,
        json!({ "errors": ["sealed"] }),
    )]);
    let error = with(&transport, |tx, kms| async move {
        kms.create_kek(&tx, "t", &KekOptions::default()).await
    })
    .await
    .unwrap_err();
    assert!(
        matches!(error, Error::Vault { status: 503, .. }),
        "{error:?}"
    );
    assert_eq!(transport.asked().len(), 1);
}

/// A deletion refused after the key's read found it is read the same way:
/// never forbidden under a dead token (F-a of the round behind seedwork
/// ADR-0048).
#[tokio::test]
async fn a_deletion_refused_is_the_policy_s_only_under_a_live_token() {
    for (lookup, alive) in [(token_alive(), true), (token_dead(), false)] {
        let transport = Scripted::answering(vec![
            ("GET", "/keys/t", 200, key_description(1, 1, false)),
            (
                "POST",
                "/keys/t/config",
                403,
                json!({ "errors": ["permission denied"] }),
            ),
            lookup,
        ]);
        let error = with(&transport, |tx, kms| async move {
            kms.delete_kek(&tx, "t").await
        })
        .await
        .unwrap_err();
        assert_eq!(
            matches!(
                error,
                Error::Forbidden {
                    operation: "delete",
                    ..
                }
            ),
            alive,
            "{error:?}"
        );
        assert_eq!(error.unauthorized(), !alive, "{error:?}");
    }
}

/// Every operation under a token the KMS refuses everything, its own
/// `lookup-self` too: the caller's credentials, never a key gone, never a
/// refusal of the key (E5 of seedwork ADR-0048).
#[tokio::test]
async fn under_a_dead_token_no_operation_reads_as_a_key_gone() {
    /// Answers `403` to every call.
    struct Denying;
    impl VaultTransport for Denying {
        async fn send(&self, _request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
            Ok(VaultResponse::new(
                403,
                Some(json!({ "errors": ["permission denied"] })),
            ))
        }
    }
    let pool = RestSessionPool::new(Denying);
    let kms = Arc::new(VaultTransitService::new("http://vault", "dead"));
    let label = KeyLabel::new("etag").unwrap();
    let key = ascetic_ddd_kms::Algorithm::Aes256Gcm
        .generate_key()
        .unwrap();
    let signature = Signature::new(ED25519, 1, vec![1; 64]);
    let outcomes: Vec<(String, Result<(), Error>)> = pool
        .session(async |session| {
            session
                .atomic(async |tx| {
                    let k = &kms;
                    let outcomes: Vec<(String, Result<(), Error>)> = vec![
                        (
                            "key_exists".to_owned(),
                            k.key_exists(&tx, "t").await.map(drop),
                        ),
                        (
                            "encrypt".to_owned(),
                            k.encrypt_dek(&tx, "t", &key).await.map(drop),
                        ),
                        (
                            "decrypt".to_owned(),
                            k.decrypt_dek(&tx, "t", b"vault:v1:a").await.map(drop),
                        ),
                        (
                            "datakey".to_owned(),
                            k.generate_dek(&tx, "t").await.map(drop),
                        ),
                        (
                            "rewrap".to_owned(),
                            k.rewrap_dek(&tx, "t", b"vault:v1:a").await.map(drop),
                        ),
                        (
                            "create".to_owned(),
                            k.create_kek(&tx, "t", &KekOptions::default())
                                .await
                                .map(drop),
                        ),
                        ("rotate".to_owned(), k.rotate_kek(&tx, "t").await.map(drop)),
                        (
                            "retire".to_owned(),
                            k.retire_kek_versions_before(&tx, "t", 2).await,
                        ),
                        ("delete".to_owned(), k.delete_kek(&tx, "t").await),
                        (
                            "sign".to_owned(),
                            k.sign(&tx, "t", ED25519, b"m").await.map(drop),
                        ),
                        (
                            "sign pinned".to_owned(),
                            k.sign_with_version(&tx, "t", ED25519, version(1), b"m")
                                .await
                                .map(drop),
                        ),
                        (
                            "verify".to_owned(),
                            k.verify(&tx, "t", b"m", &signature).await,
                        ),
                        (
                            "public keys".to_owned(),
                            k.public_keys(&tx, "t", ED25519).await.map(drop),
                        ),
                        (
                            "create signing".to_owned(),
                            k.create_signing_key(&tx, "t", ED25519, &KeyOptions::default())
                                .await
                                .map(drop),
                        ),
                        (
                            "rotate signing".to_owned(),
                            k.rotate_signing_key(&tx, "t", ED25519).await.map(drop),
                        ),
                        (
                            "retire signing".to_owned(),
                            k.retire_signing_versions_before(&tx, "t", ED25519, 2).await,
                        ),
                        (
                            "delete signing".to_owned(),
                            k.delete_signing_key(&tx, "t", ED25519).await,
                        ),
                        (
                            "mac".to_owned(),
                            k.mac(&tx, "t", &label, b"m").await.map(drop),
                        ),
                        (
                            "create mac".to_owned(),
                            k.create_mac_key(&tx, "t", &label, &KeyOptions::default())
                                .await
                                .map(drop),
                        ),
                        (
                            "rotate mac".to_owned(),
                            k.rotate_mac_key(&tx, "t", &label).await.map(drop),
                        ),
                        (
                            "retire mac".to_owned(),
                            k.retire_mac_versions_before(&tx, "t", &label, 2).await,
                        ),
                        (
                            "delete mac".to_owned(),
                            k.delete_mac_key(&tx, "t", &label).await,
                        ),
                    ];
                    Ok::<_, Error>(outcomes)
                })
                .await
        })
        .await
        .unwrap();
    for (operation, outcome) in outcomes {
        let error = outcome.expect_err(&operation);
        assert_ne!(error.class(), Class::Gone, "{operation}: {error:?}");
        assert!(error.unauthorized(), "{operation}: {error:?}");
        assert!(
            !matches!(error, Error::Forbidden { .. }),
            "{operation}: {error:?}"
        );
    }
}

/// A signing key as a read describes it, with the facts of its material
/// written over a key made in the KMS (seedwork ADR-0049).
fn signing_key_with(facts: Value) -> Value {
    key_with("ed25519", facts)
}

/// A plain key of `key_type` at version 1, its facts as given.
fn key_with(key_type: &str, facts: Value) -> Value {
    let mut key = key_of_type(key_type, 1, 1, false);
    let data = key["data"].as_object_mut().unwrap();
    for (field, value) in facts.as_object().unwrap() {
        data.insert(field.clone(), value.clone());
    }
    key
}

/// Custody adopts no key whose material is or was outside the KMS (seedwork
/// ADR-0049): one found exportable, backed up in the clear, restored from a
/// backup, or imported where the service admits none, is refused with its
/// facts — as each was measured on Vault 1.21.4 and OpenBao 2.7.2 — and
/// `admit_imported_keys()` adopts an imported one, never the others. The
/// create's own answer is never trusted: Vault 1.11 answers it `204` with
/// nothing, and the read judges.
#[tokio::test]
async fn custody_adopts_no_key_whose_material_left_the_kms() {
    let restored = json!({ "time": "2026-12-01T15:27:57Z", "version": 1 });
    let cases = [
        (
            "exportable",
            json!({ "exportable": true }),
            KmsFacts::made_here().with_exportable(true),
        ),
        (
            "backed up in the clear",
            json!({ "allow_plaintext_backup": true, "backup_info": restored.clone() }),
            KmsFacts::made_here()
                .with_plaintext_backup(true)
                .with_backed_up(true),
        ),
        (
            "restored",
            json!({ "restore_info": restored.clone() }),
            KmsFacts::made_here().with_restored(true),
        ),
        (
            "imported",
            json!({ "imported_key": true }),
            KmsFacts::made_here().with_imported(true),
        ),
    ];
    for (name, facts, expected) in cases {
        let transport = Scripted::answering(vec![
            ("POST", "/keys/t.sign.ed25519", 204, json!({})),
            (
                "GET",
                "/keys/t.sign.ed25519",
                200,
                signing_key_with(facts.clone()),
            ),
        ]);
        let outcome = with(&transport, |tx, kms| async move {
            kms.create_signing_key(&tx, "t", ED25519, &KeyOptions::default())
                .await
        })
        .await;
        assert!(
            matches!(outcome, Err(Error::NotAdoptable { ref tenant_id, facts }) if tenant_id == "t" && facts == expected),
            "{name}: {outcome:?}"
        );
        assert_eq!(outcome.unwrap_err().class(), Class::Refused, "{name}");
        // A host that admits a Tenant's own key adopts an imported one, and
        // only that.
        let transport = Scripted::answering(vec![
            ("POST", "/keys/t.sign.ed25519", 204, json!({})),
            ("GET", "/keys/t.sign.ed25519", 200, signing_key_with(facts)),
        ]);
        let kms = VaultTransitService::new("http://vault", "t").admit_imported_keys();
        let outcome = with_service(&transport, kms, |tx, kms| async move {
            kms.create_signing_key(&tx, "t", ED25519, &KeyOptions::default())
                .await
        })
        .await;
        assert_eq!(
            outcome.is_ok(),
            name == "imported",
            "{name} under admit_imported_keys: {outcome:?}"
        );
    }
    // A key made in the KMS is adopted, its create answered as Vault 1.11
    // answers it: `204`, nothing.
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.sign.ed25519", 204, json!({})),
        (
            "GET",
            "/keys/t.sign.ed25519",
            200,
            signing_key_with(json!({})),
        ),
    ]);
    let made = with(&transport, |tx, kms| async move {
        kms.create_signing_key(&tx, "t", ED25519, &KeyOptions::default())
            .await
    })
    .await
    .unwrap();
    assert_eq!(made, 1);
}

/// A key's facts, as the KMS tells them (seedwork ADR-0049), by the kind's
/// name; a read that lacks a fact the KMS must carry — a Vault below 1.11
/// answers no `imported_key` — is malformed, never "not extractable"; a key
/// not there is the kind's own refusal.
#[tokio::test]
async fn the_facts_of_a_key_are_read_as_the_kms_tells_them() {
    let label = KeyLabel::new("refresh").unwrap();
    let restored = json!({ "time": "2026-12-01T15:27:57Z", "version": 1 });
    let transport = Scripted::answering(vec![
        ("GET", "/keys/t", 200, key_description(3, 1, true)),
        (
            "GET",
            "/keys/t.sign.ed25519",
            200,
            signing_key_with(json!({ "restore_info": restored })),
        ),
        (
            "GET",
            "/keys/t.mac.refresh",
            200,
            key_with("hmac", json!({ "exportable": true, "imported_key": true })),
        ),
    ]);
    // The custodian's configuration: no context, its KEKs declared derived,
    // reading a derived KEK (seedwork ADR-0050).
    let (kek, signing, mac) = with_service(&transport, custodian(), |tx, kms| async move {
        Ok((
            kms.key_facts(&tx, "t", KeyKind::Kek).await?,
            kms.key_facts(&tx, "t", KeyKind::Signing(ED25519)).await?,
            kms.key_facts(&tx, "t", KeyKind::Mac(&label)).await?,
        ))
    })
    .await
    .unwrap();
    assert_eq!(kek.latest_version, 3);
    assert_eq!(kek.material, Material::Kms(KmsFacts::made_here()));
    assert_eq!(
        signing.material,
        Material::Kms(KmsFacts::made_here().with_restored(true))
    );
    assert_eq!(
        mac.material,
        Material::Kms(
            KmsFacts::made_here()
                .with_exportable(true)
                .with_imported(true)
        )
    );
    // Vault 1.10: no `imported_key`.
    let mut old = key_description(1, 1, false);
    old["data"].as_object_mut().unwrap().remove("imported_key");
    let transport = Scripted::answering(vec![("GET", "/keys/t", 200, old)]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.key_facts(&tx, "t", KeyKind::Kek).await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Malformed(ref what)) if what.contains("imported_key")),
        "{outcome:?}"
    );
    // No key.
    let label = KeyLabel::new("refresh").unwrap();
    let transport = Scripted::answering(vec![
        ("GET", "/keys/t", 404, json!({ "errors": [] })),
        ("GET", "/keys/t.sign.ed25519", 404, json!({ "errors": [] })),
        ("GET", "/keys/t.mac.refresh", 404, json!({ "errors": [] })),
    ]);
    let (kek, signing, mac) = with(&transport, |tx, kms| async move {
        Ok((
            kms.key_facts(&tx, "t", KeyKind::Kek).await,
            kms.key_facts(&tx, "t", KeyKind::Signing(ED25519)).await,
            kms.key_facts(&tx, "t", KeyKind::Mac(&label)).await,
        ))
    })
    .await
    .unwrap();
    assert!(
        matches!(
            kek,
            Err(Error::KekNotFound {
                key_version: None,
                ..
            })
        ),
        "{kek:?}"
    );
    assert!(
        matches!(signing, Err(Error::SigningKeyNotFound { .. })),
        "{signing:?}"
    );
    assert!(matches!(mac, Err(Error::MacKeyNotFound { .. })), "{mac:?}");
}

/// A read holds a key to the form its kind asks, and refuses another with
/// every fact it found, the material included (seedwork ADR-0050): a signing
/// key's name holding a key of another algorithm that is also exportable, a
/// KEK of the other derivation either way, a MAC key's name holding an AES
/// key; and without `imported_key` (Vault below 1.11) the form still decides,
/// its material untold.
#[tokio::test]
async fn a_key_of_another_form_is_refused_carrying_what_the_read_found() {
    let exportable = key_with("ecdsa-p256", json!({ "exportable": true }));
    let label = KeyLabel::new("refresh").unwrap();
    let transport = Scripted::answering(vec![
        ("GET", "/keys/t.sign.ed25519", 200, exportable),
        (
            "GET",
            "/keys/t.mac.refresh",
            200,
            key_of_type("aes256-gcm96", 1, 1, false),
        ),
    ]);
    let (signing, mac) = with(&transport, |tx, kms| async move {
        Ok((
            kms.key_facts(&tx, "t", KeyKind::Signing(ED25519)).await,
            kms.key_facts(&tx, "t", KeyKind::Mac(&label)).await,
        ))
    })
    .await
    .unwrap();
    match signing {
        Err(Error::Conflict {
            found,
            asked,
            material,
            ..
        }) => {
            assert_eq!(found, KeyForm::new("ecdsa-p256", false));
            assert_eq!(asked, KeyForm::new("ed25519", false));
            assert_eq!(
                material,
                Some(Material::Kms(KmsFacts::made_here().with_exportable(true)))
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(
        matches!(&mac, Err(Error::Conflict { found, .. }) if found.key_type == "aes256-gcm96"),
        "{mac:?}"
    );
    // A KEK, either way: a plain key where the custodian's are derived, a
    // derived one where a context-less user's are plain.
    for (service, found_derived) in [
        (custodian(), false),
        (VaultTransitService::new("http://vault", "t"), true),
    ] {
        let transport = Scripted::answering(vec![(
            "GET",
            "/keys/t",
            200,
            key_description(1, 1, found_derived),
        )]);
        let outcome = with_service(&transport, service, |tx, kms| async move {
            kms.key_facts(&tx, "t", KeyKind::Kek).await
        })
        .await;
        assert!(
            matches!(&outcome, Err(Error::Conflict { found, asked, .. })
                if found.derived == found_derived && asked.derived != found_derived),
            "{outcome:?}"
        );
    }
    // No `imported_key`: the form decides, the material untold.
    let mut old = key_with("ecdsa-p256", json!({}));
    old["data"].as_object_mut().unwrap().remove("imported_key");
    let transport = Scripted::answering(vec![("GET", "/keys/t.sign.ed25519", 200, old)]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.key_facts(&tx, "t", KeyKind::Signing(ED25519)).await
    })
    .await;
    assert!(
        matches!(outcome, Err(Error::Conflict { material: None, .. })),
        "{outcome:?}"
    );
}

/// Custody's adoption answers the same key as the read does: the form
/// first, carrying the material (seedwork ADR-0050).
#[tokio::test]
async fn custody_refuses_a_key_of_another_form_as_the_read_does() {
    let transport = Scripted::answering(vec![
        ("POST", "/keys/t.sign.ed25519", 204, json!({})),
        (
            "GET",
            "/keys/t.sign.ed25519",
            200,
            key_with("ecdsa-p256", json!({ "exportable": true })),
        ),
    ]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.create_signing_key(&tx, "t", ED25519, &KeyOptions::default())
            .await
    })
    .await;
    assert!(
        matches!(
            &outcome,
            Err(Error::Conflict { material: Some(Material::Kms(facts)), .. }) if facts.exportable
        ),
        "{outcome:?}"
    );
}

/// A read missing `type` or `derived` is malformed, never read as empty or
/// plain, on both paths (seedwork ADR-0050).
#[tokio::test]
async fn a_read_without_its_form_is_malformed() {
    for field in ["type", "derived"] {
        let mut read = key_description(1, 1, false);
        read["data"].as_object_mut().unwrap().remove(field);
        let made = read.clone();
        let transport = Scripted::answering(vec![
            ("GET", "/keys/t", 200, read),
            ("POST", "/keys/t", 204, json!({})),
            ("GET", "/keys/t", 200, made),
        ]);
        let (facts, created) = with(&transport, |tx, kms| async move {
            Ok((
                kms.key_facts(&tx, "t", KeyKind::Kek).await,
                kms.create_kek(&tx, "t", &KekOptions::default()).await,
            ))
        })
        .await
        .unwrap();
        for outcome in [facts.map(|_| ()), created.map(|_| ())] {
            assert!(
                matches!(&outcome, Err(Error::Malformed(what)) if what.contains(field)),
                "{field}: {outcome:?}"
            );
        }
    }
}

/// A service serving a context uses derived KEKs alone: declared plain, it
/// refuses before any request; and custody asked a derivation the service
/// does not declare sends nothing (seedwork ADR-0050).
#[tokio::test]
async fn a_kek_s_derivation_is_the_service_s_and_a_contradiction_sends_nothing() {
    let transport = Scripted::answering(vec![]);
    let contradicted = VaultTransitService::new("http://vault", "t")
        .with_derivation_context("inbox://orders")
        .with_derived_keks(false);
    let outcome = with_service(&transport, contradicted, |tx, kms| async move {
        kms.key_facts(&tx, "t", KeyKind::Kek).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Unsupported(_))), "{outcome:?}");
    let options = KekOptions {
        derived: false,
        auto_rotate_period: None,
    };
    let outcome = with_service(&transport, custodian(), |tx, kms| async move {
        kms.create_kek(&tx, "t", &options).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Unsupported(_))), "{outcome:?}");
    assert!(transport.asked().is_empty(), "{:?}", transport.asked());
}

/// A key's versions are read from its floor to its latest, each with its
/// making in Unix seconds (measured on three products); a version below the
/// floor is not served; a making absent, zero or not a count, or no floor,
/// is malformed; a signing key's versions are not read yet (seedwork
/// ADR-0050).
#[tokio::test]
async fn a_key_s_versions_are_read_from_its_floor_with_their_making() {
    let mut read = key_description(3, 2, true);
    read["data"]["keys"] = json!({ "1": 50, "2": 100, "3": 200 });
    let transport = Scripted::answering(vec![("GET", "/keys/t", 200, read)]);
    let versions = with_service(&transport, custodian(), |tx, kms| async move {
        kms.key_versions(&tx, "t", KeyKind::Kek).await
    })
    .await
    .unwrap();
    let at = |seconds| std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds);
    assert_eq!(
        versions.iter().collect::<Vec<_>>(),
        vec![(2, at(100)), (3, at(200))]
    );
    for keys in [
        json!({ "2": 0, "3": 200 }),
        json!({ "3": 200 }),
        json!({ "2": { "creation_time": "x" }, "3": 200 }),
    ] {
        let mut read = key_description(3, 2, true);
        read["data"]["keys"] = keys.clone();
        let transport = Scripted::answering(vec![("GET", "/keys/t", 200, read)]);
        let outcome = with_service(&transport, custodian(), |tx, kms| async move {
            kms.key_versions(&tx, "t", KeyKind::Kek).await
        })
        .await;
        assert!(
            matches!(outcome, Err(Error::Malformed(_))),
            "{keys}: {outcome:?}"
        );
    }
    let mut floorless = key_description(3, 2, true);
    floorless["data"]["keys"] = json!({ "2": 100, "3": 200 });
    floorless["data"]
        .as_object_mut()
        .unwrap()
        .remove("min_decryption_version");
    let transport = Scripted::answering(vec![("GET", "/keys/t", 200, floorless)]);
    let outcome = with_service(&transport, custodian(), |tx, kms| async move {
        kms.key_versions(&tx, "t", KeyKind::Kek).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    let transport = Scripted::answering(vec![]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.key_versions(&tx, "t", KeyKind::Signing(ED25519)).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Unsupported(_))), "{outcome:?}");
    assert!(transport.asked().is_empty());
}

/// A retirement whose read has no floor writes nothing: a floor read as 1
/// would lower it, and Transit lowers a floor when asked (seedwork
/// ADR-0050).
#[tokio::test]
async fn a_retirement_without_a_floor_writes_nothing() {
    let mut read = key_description(3, 2, false);
    read["data"]
        .as_object_mut()
        .unwrap()
        .remove("min_decryption_version");
    let transport = Scripted::answering(vec![("GET", "/keys/t", 200, read)]);
    let outcome = with(&transport, |tx, kms| async move {
        kms.retire_kek_versions_before(&tx, "t", 3).await
    })
    .await;
    assert!(matches!(outcome, Err(Error::Malformed(_))), "{outcome:?}");
    assert_eq!(transport.asked().len(), 1, "{:?}", transport.asked());
}

/// No text this adapter builds names a tenant or a key (seedwork ADR-0046,
/// ADR-0050): every error a marked tenant meets — a key vanishing while
/// made or rotated, a read missing a fact, another form, a tenant id that
/// cannot be a key part, a version without its making — is said without it.
#[tokio::test]
async fn no_text_names_a_tenant_or_its_key() {
    const MARK: &str = "marked-tenant-7f3a";
    let mut flagless = key_description(1, 1, false);
    flagless["data"]
        .as_object_mut()
        .unwrap()
        .remove("exportable");
    let mut timeless = key_description(2, 1, false);
    timeless["data"]["keys"] = json!({ "2": 5 });
    let transport = Scripted::answering(vec![
        ("POST", "/keys/marked-tenant-7f3a", 204, json!({})),
        (
            "GET",
            "/keys/marked-tenant-7f3a",
            404,
            json!({ "errors": [] }),
        ),
        ("POST", "/keys/marked-tenant-7f3a/rotate", 204, json!({})),
        (
            "GET",
            "/keys/marked-tenant-7f3a",
            404,
            json!({ "errors": [] }),
        ),
        ("GET", "/keys/marked-tenant-7f3a", 200, flagless),
        (
            "GET",
            "/keys/marked-tenant-7f3a.sign.ed25519",
            200,
            key_with("ecdsa-p256", json!({})),
        ),
        ("GET", "/keys/marked-tenant-7f3a", 200, timeless),
    ]);
    let errors = with(&transport, |tx, kms| async move {
        Ok(vec![
            kms.create_kek(&tx, MARK, &KekOptions::default())
                .await
                .err(),
            kms.rotate_kek(&tx, MARK).await.err(),
            kms.key_facts(&tx, MARK, KeyKind::Kek).await.err(),
            kms.key_facts(&tx, MARK, KeyKind::Signing(ED25519))
                .await
                .err(),
            kms.key_facts(&tx, "marked.tenant!7f3a", KeyKind::Signing(ED25519))
                .await
                .err(),
            kms.key_versions(&tx, MARK, KeyKind::Kek).await.err(),
        ])
    })
    .await
    .unwrap();
    for error in errors {
        let error = error.expect("each call fails");
        let said = error.to_string();
        assert!(!said.contains("7f3a"), "{said}");
    }
}

/// The adapter's own sources build no error naming a key or a tenant: a new
/// site that interpolates `{name}` or `{tenant_id}` into an error's words is
/// refused here before any test reaches it (seedwork ADR-0050).
#[test]
fn no_error_is_built_naming_a_key_or_a_tenant() {
    let source = include_str!("../src/vault/mod.rs");
    let mut found = Vec::new();
    for (at, _) in source.match_indices("Error::Malformed(format!(") {
        let literal: String = source[at..].chars().take(400).collect();
        let first = literal.split('"').nth(1).unwrap_or_default();
        if first.contains("{name}") || first.contains("{tenant_id}") {
            found.push(first.to_owned());
        }
    }
    assert!(found.is_empty(), "{found:?}");
}
