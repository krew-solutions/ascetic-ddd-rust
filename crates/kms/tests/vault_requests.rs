//! What the Vault adapter sends when it makes, configures, rotates, retires
//! and deletes a key, recorded: never `exportable` nor
//! `allow_plaintext_backup`, and nothing on a key's paths beyond the table
//! a host's KMS policies pin (seedwork ADR-0049; the platform's generated
//! policies allow exactly these parameters and deny the two flags whatever
//! their value). A transport that answers every Transit path as a key made
//! in the KMS would, and records what was asked.

#![cfg(feature = "vault")]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use ascetic_ddd_kms::vault::{VaultRequest, VaultResponse, VaultTransport};
use ascetic_ddd_kms::{
    BoxError, Error, KekOptions, Key, KeyCustody, KeyFactsService, KeyKind, KeyLabel,
    KeyManagementService, KeyOptions, KeyVersionsService, MacKeyCustody, SignatureAlgorithm,
    SigningKeyCustody, VaultTransitService,
};
use ascetic_ddd_session::rest::RestSession;
use ascetic_ddd_session::{RestSessionPool, Session, SessionPool};
use base64::Engine as _;
use serde_json::{Value, json};

/// What a key's making may carry, and its `config`: the table the host's
/// policies pin (seedwork ADR-0049).
const MAKES: &[&str] = &["type", "derived", "key_size", "auto_rotate_period"];
const CONFIGURES: &[&str] = &[
    "auto_rotate_period",
    "min_decryption_version",
    "min_encryption_version",
    "deletion_allowed",
];
const FLAGS: &[&str] = &["exportable", "allow_plaintext_backup"];

/// Answers every call under the mount as for a key made in the KMS, and
/// records what was asked.
#[derive(Default)]
struct Permissive {
    asked: Mutex<Vec<(String, String, Option<Value>)>>,
    /// The keys made `derived`, as their making asked.
    derived: Mutex<BTreeSet<String>>,
}

fn description(name: &str, derived: bool) -> Value {
    let key_type = if name.contains(".sign.ed25519") {
        "ed25519"
    } else if name.contains(".sign.ecdsa-p256") {
        "ecdsa-p256"
    } else if name.contains(".mac.") {
        "hmac"
    } else {
        "aes256-gcm96"
    };
    json!({ "data": {
        "type": key_type,
        "latest_version": 2,
        "min_decryption_version": 1,
        "min_encryption_version": 0,
        "derived": derived,
        "auto_rotate_period": 0,
        "exportable": false,
        "allow_plaintext_backup": false,
        "imported_key": false,
    } })
}

impl VaultTransport for Permissive {
    async fn send(&self, request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
        let path = request
            .url
            .strip_prefix("http://vault/v1/transit")
            .or_else(|| request.url.strip_prefix("http://vault/v1/"))
            .unwrap_or(&request.url)
            .to_owned();
        self.asked.lock().unwrap().push((
            request.method.to_owned(),
            path.clone(),
            request.body.clone(),
        ));
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        if let (Some(body), ["keys", name]) = (&request.body, parts.as_slice())
            && body.get("derived") == Some(&json!(true))
        {
            self.derived.lock().unwrap().insert((*name).to_owned());
        }
        let derived = |name: &str| self.derived.lock().unwrap().contains(name);
        let answer = match (request.method, parts.as_slice()) {
            ("GET", ["keys", name]) => (200, description(name, derived(name))),
            ("POST", ["keys", _]) | ("POST", ["keys", _, "config"]) | ("DELETE", ["keys", _]) => {
                (204, json!({}))
            }
            ("POST", ["keys", name, "rotate"]) => {
                let mut key = description(name, derived(name));
                key["data"]["latest_version"] = json!(3);
                (200, key)
            }
            ("POST", ["encrypt", _]) => (200, json!({ "data": { "ciphertext": "vault:v2:AAAA" } })),
            ("POST", ["datakey", "plaintext", _]) => (
                200,
                json!({ "data": {
                    "plaintext": base64::engine::general_purpose::STANDARD.encode([7u8; 32]),
                    "ciphertext": "vault:v2:AAAA",
                } }),
            ),
            _ => panic!("no answer for {} {path}", request.method),
        };
        Ok(VaultResponse::new(answer.0, Some(answer.1)))
    }
}

async fn with<T, Fut>(
    transport: &Arc<Permissive>,
    kms: VaultTransitService,
    scope: impl FnOnce(RestSession<Permissive>, VaultTransitService) -> Fut + Send,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>> + Send,
    T: Send,
{
    let pool = RestSessionPool::from_shared(Arc::clone(transport));
    pool.session(async |session| session.atomic(async |tx| scope(tx, kms).await).await)
        .await
}

/// A path under the mount as its template: the key's name as `{n}`.
fn template(path: &str) -> String {
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match parts.as_slice() {
        ["keys", _] => "keys/{n}".to_owned(),
        ["keys", _, operation] => format!("keys/{{n}}/{operation}"),
        ["datakey", kind, _] => format!("datakey/{kind}/{{n}}"),
        [operation, _] => format!("{operation}/{{n}}"),
        _ => path.to_owned(),
    }
}

#[tokio::test]
async fn no_request_of_the_library_carries_a_flag_or_a_parameter_beyond_the_table() {
    let transport = Arc::new(Permissive::default());
    let period = KeyOptions {
        auto_rotate_period: Some(std::time::Duration::from_secs(30 * 24 * 3600)),
    };
    let kek = KekOptions {
        derived: true,
        auto_rotate_period: Some(std::time::Duration::from_secs(30 * 24 * 3600)),
    };
    let label = KeyLabel::new("refresh").unwrap();
    let ed25519 = SignatureAlgorithm::Ed25519;
    with(
        &transport,
        // A custodian built without a context, its KEKs declared derived
        // (seedwork ADR-0050).
        VaultTransitService::new("http://vault", "t").with_derived_keks(true),
        |tx, kms| async move {
            // Custody: every making, rotation, retirement and deletion.
            kms.create_kek(&tx, "t", &kek).await?;
            kms.rotate_kek(&tx, "t").await?;
            kms.retire_kek_versions_before(&tx, "t", 2).await?;
            kms.delete_kek(&tx, "t").await?;
            kms.create_signing_key(&tx, "t", ed25519, &period).await?;
            kms.rotate_signing_key(&tx, "t", ed25519).await?;
            kms.retire_signing_versions_before(&tx, "t", ed25519, 2)
                .await?;
            kms.delete_signing_key(&tx, "t", ed25519).await?;
            kms.create_mac_key(&tx, "t", &label, &period).await?;
            kms.rotate_mac_key(&tx, "t", &label).await?;
            kms.retire_mac_versions_before(&tx, "t", &label, 2).await?;
            kms.delete_mac_key(&tx, "t", &label).await?;
            // A key made on first use, where the service makes its own.
            kms.encrypt_dek(&tx, "u", &Key::new(vec![7u8; 32])).await?;
            Ok(())
        },
    )
    .await
    .unwrap();
    let asked = transport.asked.lock().unwrap().clone();
    let mut seen: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (method, path, body) in &asked {
        let template = template(path);
        let keys: BTreeSet<String> = body
            .as_ref()
            .and_then(Value::as_object)
            .map(|object| object.keys().cloned().collect())
            .unwrap_or_default();
        for flag in FLAGS {
            assert!(
                !keys.contains(*flag),
                "{method} {path} carries `{flag}`: {body:?}"
            );
        }
        let allowed: &[&str] = match (method.as_str(), template.as_str()) {
            ("POST", "keys/{n}") => MAKES,
            ("POST", "keys/{n}/config") => CONFIGURES,
            ("POST", "keys/{n}/rotate") | ("GET", _) | ("DELETE", _) => &[],
            ("POST", "encrypt/{n}") => &["plaintext", "context"],
            (method, template) => panic!("a request outside the table: {method} {template}"),
        };
        let beyond: Vec<&String> = keys
            .iter()
            .filter(|key| !allowed.contains(&key.as_str()))
            .collect();
        assert!(
            beyond.is_empty(),
            "{method} {path} carries {beyond:?} beyond {allowed:?}"
        );
        seen.entry(format!("{method} {template}"))
            .or_default()
            .extend(keys);
    }
    // Not vacuous: every path a policy pins was asked, with the parameters
    // the library does send.
    for wanted in [
        "POST keys/{n}",
        "POST keys/{n}/config",
        "POST keys/{n}/rotate",
        "DELETE keys/{n}",
        "GET keys/{n}",
    ] {
        assert!(seen.contains_key(wanted), "{wanted} never asked: {seen:?}");
    }
    assert!(
        ["type", "derived", "auto_rotate_period"]
            .iter()
            .all(|key| seen["POST keys/{n}"].contains(*key)),
        "{seen:?}"
    );
    assert!(
        seen["POST keys/{n}/config"].contains("deletion_allowed"),
        "{seen:?}"
    );
}

/// The reads of a key — its facts and its versions, of every kind — ask
/// `GET keys/{n}` and nothing else: a service whose `create` and `update`
/// the host withdraws keeps them (seedwork ADR-0050).
#[tokio::test]
async fn the_reads_of_a_key_ask_nothing_but_its_read() {
    let transport = Arc::new(Permissive::default());
    let label = KeyLabel::new("refresh").unwrap();
    with(
        &transport,
        VaultTransitService::new("http://vault", "t").managed_keys(),
        |tx, kms| async move {
            let _ = kms.key_facts(&tx, "t", KeyKind::Kek).await;
            let _ = kms
                .key_facts(&tx, "t", KeyKind::Signing(SignatureAlgorithm::Ed25519))
                .await;
            let _ = kms.key_facts(&tx, "t", KeyKind::Mac(&label)).await;
            let _ = kms.key_versions(&tx, "t", KeyKind::Kek).await;
            let _ = kms.key_versions(&tx, "t", KeyKind::Mac(&label)).await;
            Ok(())
        },
    )
    .await
    .unwrap();
    let asked = transport.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 5, "{asked:?}");
    for (method, path, body) in &asked {
        assert_eq!(
            (method.as_str(), template(path).as_str()),
            ("GET", "keys/{n}"),
            "{path}"
        );
        assert!(body.is_none(), "{method} {path}: {body:?}");
    }
}

/// A tenant's id that would leave its route on Vault - empty, a dot segment,
/// holding `/` - asks nothing, of any operation, and its refusal names it
/// not (ADR-0051 decision 1).
#[tokio::test]
async fn a_name_that_leaves_its_route_asks_nothing() {
    for leaving in ["", ".", "..", "a/b-zq7marker"] {
        let transport = Arc::new(Permissive::default());
        let refusals = with(
            &transport,
            VaultTransitService::new("http://vault", "t").managed_keys(),
            |tx, kms| async move {
                let key = Key::new(vec![7; 32]);
                let options = KekOptions::default();
                Ok(vec![
                    kms.key_exists(&tx, leaving).await.err(),
                    kms.encrypt_dek(&tx, leaving, &key).await.err(),
                    kms.decrypt_dek(&tx, leaving, b"vault:v1:AAAA").await.err(),
                    kms.generate_dek(&tx, leaving).await.err(),
                    kms.rewrap_dek(&tx, leaving, b"vault:v1:AAAA").await.err(),
                    kms.create_kek(&tx, leaving, &options).await.err(),
                    kms.rotate_kek(&tx, leaving).await.err(),
                    kms.delete_kek(&tx, leaving).await.err(),
                    kms.key_facts(&tx, leaving, KeyKind::Kek).await.err(),
                ])
            },
        )
        .await
        .unwrap();
        for refusal in refusals {
            let refusal = refusal.unwrap_or_else(|| panic!("{leaving:?} was admitted"));
            assert!(
                matches!(refusal, Error::Malformed(_)),
                "{leaving:?}: {refusal:?}"
            );
            assert!(!refusal.to_string().contains("zq7marker"), "{refusal}");
        }
        let asked = transport.asked.lock().unwrap().clone();
        assert!(asked.is_empty(), "{leaving:?} asked {asked:?}");
    }
}
