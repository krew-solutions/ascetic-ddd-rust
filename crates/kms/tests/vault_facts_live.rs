//! What a key's reads tell of keys a KMS operator planted, live on both
//! products (seedwork ADR-0049 § Owed 3, ADR-0050): a key made exportable,
//! one with a plaintext backup, one restored from an archive edited to clean
//! flags, one imported through the wrapping key — each refused by custody
//! with its facts; a key of another form under a name — refused by the read
//! with what it found; the versions of a key after two rotations and a
//! retirement, with their making; and a key deleted and made again with the
//! same form, which no read refuses and the versions tell.
//!
//! Their red is the products' drift: a product no longer telling
//! `restore_info`, `imported_key` or a flag set through `config`, or
//! answering `keys` in another form. Run as the other live tests are:
//!
//! ```text
//! ASCETIC_DDD_TEST_VAULT_ADDR=http://localhost:8200 ASCETIC_DDD_TEST_VAULT_TOKEN=test-root-token \
//!     cargo test -p ascetic-ddd-kms --features reqwest --test vault_facts_live -- --ignored
//! ```

#![cfg(feature = "reqwest")]
// The test measures its own window on the KMS's clock: the wall clock is the
// test's, never the credential's (ADR-0048).
#![allow(clippy::disallowed_methods)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aes_kw::KekAes256;
use ascetic_ddd_kms::{
    Error, KekOptions, KeyCustody, KeyFactsService, KeyKind, KeyOptions, KeyVersionsService,
    KmsFacts, Material, SignatureAlgorithm, SigningKeyCustody, VaultTransitService,
};
use ascetic_ddd_session::rest::RestSession;
use ascetic_ddd_session::{RestSessionPool, Session, SessionPool};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rsa::pkcs8::DecodePublicKey;
use rsa::{Oaep, RsaPublicKey};
use serde_json::{Value, json};

struct Live {
    addr: String,
    token: String,
    sessions: RestSessionPool<reqwest::Client>,
}

fn live() -> Live {
    Live {
        addr: std::env::var("ASCETIC_DDD_TEST_VAULT_ADDR")
            .unwrap_or_else(|_| "http://localhost:8200".to_owned()),
        token: std::env::var("ASCETIC_DDD_TEST_VAULT_TOKEN")
            .unwrap_or_else(|_| "test-root-token".to_owned()),
        sessions: RestSessionPool::new(reqwest::Client::new()),
    }
}

impl Live {
    /// A service under the root token, as `build` makes it.
    fn service(&self) -> VaultTransitService {
        VaultTransitService::new(self.addr.clone(), self.token.clone())
    }

    /// Runs `scope` with `kms`.
    async fn with<T, Fut>(
        &self,
        kms: VaultTransitService,
        scope: impl FnOnce(RestSession<reqwest::Client>, VaultTransitService) -> Fut + Send,
    ) -> Result<T, Error>
    where
        Fut: Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        self.sessions
            .session(async |session| session.atomic(async |tx| scope(tx, kms).await).await)
            .await
    }

    /// One call to the KMS as its operator: the status and the body.
    async fn root(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = reqwest::Client::new()
            .request(method, format!("{}/v1/transit/{path}", self.addr))
            .header("X-Vault-Token", &self.token);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.expect("the KMS answers");
        let status = response.status().as_u16();
        let body = response.json::<Value>().await.unwrap_or(Value::Null);
        (status, body)
    }

    /// Makes `name` as its operator would, with `body`.
    async fn plant(&self, name: &str, body: Value) {
        let (status, answer) = self
            .root(reqwest::Method::POST, &format!("keys/{name}"), Some(body))
            .await;
        assert!(
            (200..300).contains(&status),
            "planting {name}: {status} {answer}"
        );
    }

    /// Deletes `name` if it is there.
    async fn forget(&self, name: &str) {
        self.root(
            reqwest::Method::POST,
            &format!("keys/{name}/config"),
            Some(json!({ "deletion_allowed": true })),
        )
        .await;
        self.root(reqwest::Method::DELETE, &format!("keys/{name}"), None)
            .await;
    }
}

const ED25519: SignatureAlgorithm = SignatureAlgorithm::Ed25519;

/// L1: each way a key's material may have left or entered the KMS, planted
/// by its operator, is told by the facts' read and refused by custody with
/// it; an imported key is adopted by a service that admits one.
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn keys_planted_by_the_operator_are_refused_by_custody_with_their_facts() {
    let live = live();
    let tenants = [
        "test-planted-exportable",
        "test-planted-config",
        "test-planted-backup",
        "test-planted-restored",
        "test-planted-imported",
    ];
    for tenant in tenants {
        live.forget(tenant).await;
    }
    live.plant(
        tenants[0],
        json!({ "type": "aes256-gcm96", "exportable": true }),
    )
    .await;
    live.plant(tenants[1], json!({ "type": "aes256-gcm96" }))
        .await;
    live.root(
        reqwest::Method::POST,
        &format!("keys/{}/config", tenants[1]),
        Some(json!({ "exportable": true })),
    )
    .await;
    live.plant(
        tenants[2],
        json!({ "type": "aes256-gcm96", "allow_plaintext_backup": true }),
    )
    .await;
    // Restored from an archive edited to clean flags, its backup's trace removed.
    let source = "test-planted-restore-source";
    live.forget(source).await;
    live.plant(
        source,
        json!({ "type": "aes256-gcm96", "exportable": true, "allow_plaintext_backup": true }),
    )
    .await;
    let (status, backup) = live
        .root(reqwest::Method::GET, &format!("backup/{source}"), None)
        .await;
    assert_eq!(status, 200, "{backup}");
    let archive = STANDARD
        .decode(backup["data"]["backup"].as_str().expect("a backup"))
        .unwrap();
    let mut archive: Value = serde_json::from_slice(&archive).unwrap();
    let policy = archive["policy"]
        .as_object_mut()
        .expect("the archive's policy");
    policy.insert("exportable".into(), json!(false));
    policy.insert("allow_plaintext_backup".into(), json!(false));
    policy.remove("backup_info");
    let edited = STANDARD.encode(serde_json::to_vec(&archive).unwrap());
    let (status, answer) = live
        .root(
            reqwest::Method::POST,
            &format!("restore/{}", tenants[3]),
            Some(json!({ "backup": edited })),
        )
        .await;
    assert!((200..300).contains(&status), "restoring: {status} {answer}");
    // Imported through the wrapping key: an AES key wrapped by AES-KWP under
    // an ephemeral key, which is wrapped by RSA-OAEP SHA-256.
    let (status, wrapping) = live.root(reqwest::Method::GET, "wrapping_key", None).await;
    assert_eq!(status, 200, "{wrapping}");
    let public =
        RsaPublicKey::from_public_key_pem(wrapping["data"]["public_key"].as_str().unwrap())
            .unwrap();
    let (target, ephemeral) = ([7u8; 32], [9u8; 32]);
    let wrapped_target = KekAes256::from(ephemeral)
        .wrap_with_padding_vec(&target)
        .unwrap();
    let wrapped_ephemeral = public
        .encrypt(
            &mut rsa::rand_core::OsRng,
            Oaep::new::<sha2::Sha256>(),
            &ephemeral,
        )
        .unwrap();
    let ciphertext = STANDARD.encode([wrapped_ephemeral, wrapped_target].concat());
    let (status, answer) = live
        .root(
            reqwest::Method::POST,
            &format!("keys/{}/import", tenants[4]),
            Some(json!({ "ciphertext": ciphertext, "type": "aes256-gcm96", "hash_function": "SHA256" })),
        )
        .await;
    assert!((200..300).contains(&status), "importing: {status} {answer}");

    let expected = [
        KmsFacts::made_here().with_exportable(true),
        KmsFacts::made_here().with_exportable(true),
        KmsFacts::made_here().with_plaintext_backup(true),
        KmsFacts::made_here().with_restored(true),
        KmsFacts::made_here().with_imported(true),
    ];
    for (tenant, facts) in tenants.into_iter().zip(expected) {
        let (read, adopted) = live
            .with(live.service(), |tx, kms| async move {
                Ok((
                    kms.key_facts(&tx, tenant, KeyKind::Kek).await?,
                    kms.create_kek(&tx, tenant, &KekOptions::default()).await,
                ))
            })
            .await
            .unwrap();
        assert_eq!(read.material, Material::Kms(facts), "{tenant}");
        assert!(
            matches!(&adopted, Err(Error::NotAdoptable { facts: refused, .. }) if *refused == facts),
            "{tenant}: {adopted:?}"
        );
    }
    let adopted = live
        .with(live.service().admit_imported_keys(), |tx, kms| async move {
            kms.create_kek(&tx, tenants[4], &KekOptions::default())
                .await
        })
        .await;
    assert_eq!(
        adopted.unwrap(),
        1,
        "an imported key, where the service admits one"
    );
    for tenant in tenants.into_iter().chain([source]) {
        live.forget(tenant).await;
    }
}

/// L2: a key of another form under a name is refused by the read with what
/// it found: an ECDSA key at an Ed25519 key's name, a plain KEK where a
/// custodian's are derived, a derived one where a user's are plain.
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn a_key_of_another_form_is_refused_by_the_read_live() {
    let live = live();
    let (signing, plain, derived) = ("test-form-signing", "test-form-plain", "test-form-derived");
    let signing_name = format!("{signing}.sign.ed25519");
    for name in [signing_name.as_str(), plain, derived] {
        live.forget(name).await;
    }
    live.plant(&signing_name, json!({ "type": "ecdsa-p256" }))
        .await;
    live.plant(plain, json!({ "type": "aes256-gcm96" })).await;
    live.plant(derived, json!({ "type": "aes256-gcm96", "derived": true }))
        .await;
    let (wrong_type, wrong_plain) = live
        .with(
            live.service().with_derived_keks(true),
            |tx, kms| async move {
                Ok((
                    kms.key_facts(&tx, signing, KeyKind::Signing(ED25519)).await,
                    kms.key_facts(&tx, plain, KeyKind::Kek).await,
                ))
            },
        )
        .await
        .unwrap();
    let wrong_derived = live
        .with(live.service(), |tx, kms| async move {
            kms.key_facts(&tx, derived, KeyKind::Kek).await
        })
        .await;
    assert!(
        matches!(&wrong_type, Err(Error::Conflict { found, material: Some(_), .. }) if found.key_type == "ecdsa-p256"),
        "{wrong_type:?}"
    );
    assert!(
        matches!(&wrong_plain, Err(Error::Conflict { found, asked, .. }) if !found.derived && asked.derived),
        "{wrong_plain:?}"
    );
    assert!(
        matches!(&wrong_derived, Err(Error::Conflict { found, asked, .. }) if found.derived && !asked.derived),
        "{wrong_derived:?}"
    );
    for name in [signing_name.as_str(), plain, derived] {
        live.forget(name).await;
    }
}

/// L3: a derived KEK rotated twice and retired below 2 serves versions 2 and
/// 3, each made within the test's own window — in whole seconds, so the
/// window is widened to them — and in order.
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn a_key_s_versions_are_read_live_with_their_making() {
    let live = live();
    let tenant = "test-versions-live";
    live.forget(tenant).await;
    let start = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let options = KekOptions {
        derived: true,
        auto_rotate_period: None,
    };
    let versions = live
        .with(
            live.service().with_derived_keks(true),
            |tx, kms| async move {
                kms.create_kek(&tx, tenant, &options).await?;
                kms.rotate_kek(&tx, tenant).await?;
                kms.rotate_kek(&tx, tenant).await?;
                kms.retire_kek_versions_before(&tx, tenant, 2).await?;
                kms.key_versions(&tx, tenant, KeyKind::Kek).await
            },
        )
        .await
        .unwrap();
    let end = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 1;
    assert_eq!((versions.oldest(), versions.latest()), (2, 3));
    assert!(versions.ordered());
    let window =
        (UNIX_EPOCH + Duration::from_secs(start))..=(UNIX_EPOCH + Duration::from_secs(end));
    for (version, made) in versions.iter() {
        assert!(
            window.contains(&made),
            "version {version} made outside the window"
        );
    }
    live.forget(tenant).await;
}

/// A key deleted and made again with the same form is refused by no read:
/// the key epoch's to see (ADR-0049 § Owed). What tells it is pinned here:
/// the latest version falls, and the oldest version's making is no earlier
/// than the deletion.
#[tokio::test]
#[ignore = "needs a Vault dev server"]
async fn a_key_made_again_with_the_same_form_is_told_by_its_versions() {
    let live = live();
    let tenant = "test-made-again";
    live.forget(tenant).await;
    let options = KeyOptions::default();
    let before = live
        .with(live.service(), |tx, kms| async move {
            kms.create_signing_key(&tx, tenant, ED25519, &options)
                .await?;
            kms.rotate_signing_key(&tx, tenant, ED25519).await?;
            kms.key_facts(&tx, tenant, KeyKind::Signing(ED25519)).await
        })
        .await
        .unwrap();
    assert_eq!(before.latest_version, 2);
    let name = format!("{tenant}.sign.ed25519");
    live.forget(&name).await;
    live.plant(&name, json!({ "type": "ed25519" })).await;
    let after = live
        .with(live.service(), |tx, kms| async move {
            kms.key_facts(&tx, tenant, KeyKind::Signing(ED25519)).await
        })
        .await
        .unwrap();
    assert_eq!(
        after.latest_version, 1,
        "the latest version fell: the key was made again"
    );
    // The KEK's versions tell the same of a KEK made again.
    let kek = "test-made-again-kek";
    live.forget(kek).await;
    let options = KekOptions::default();
    live.with(live.service(), |tx, kms| async move {
        kms.create_kek(&tx, kek, &options).await?;
        kms.rotate_kek(&tx, kek).await
    })
    .await
    .unwrap();
    live.forget(kek).await;
    let deleted_kek = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    live.plant(kek, json!({ "type": "aes256-gcm96" })).await;
    let versions = live
        .with(live.service(), |tx, kms| async move {
            kms.key_versions(&tx, kek, KeyKind::Kek).await
        })
        .await
        .unwrap();
    assert_eq!(versions.latest(), 1);
    let (_, made) = versions.iter().next().unwrap();
    assert!(
        made >= UNIX_EPOCH + Duration::from_secs(deleted_kek),
        "made before the deletion"
    );
    live.forget(&name).await;
    live.forget(kek).await;
}
