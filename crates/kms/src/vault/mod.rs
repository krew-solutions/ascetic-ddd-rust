//! HashiCorp Vault Transit as the key management service.
//!
//! Vault keeps the keys and does the cryptography; nothing but a DEK in the
//! clear crosses into this process. A wrapped DEK is Vault's own ciphertext
//! text, `vault:v1:…`, carried as bytes and opaque here. The service speaks
//! under a [`Credential`]: the KMS's address, its tokens, and the transport
//! a login's calls go out through — for a fixed token, the session's client
//! ([`HttpAccess`]). Every call goes through [`HttpAccess::request`] so that
//! the session's observer times it; a client speaks to Vault through
//! [`VaultTransport`], implemented for `reqwest::Client` under the
//! `reqwest` feature.
//!
//! An operation takes one token and sends every call of its own under it —
//! the call, the read that explains a refusal, the steps that follow
//! (seedwork ADR-0048). A `403` is read first by the token's own
//! `lookup-self`: refused it, the token is dead — expired, revoked,
//! unknown — and the operation runs once more under a newer token, when
//! the credential has one; answered, the token is alive and the `403` is
//! the policy's, [`Error::Forbidden`], after the key's read below says
//! whether the key is there at all.
//!
//! One mount holds a tenant's keys of every kind, told apart by name: the
//! KEK is the tenant's id, percent-encoded (what the Python and Go ports
//! name); a signing key is `{tenant}.sign.{algorithm}` (Transit types
//! `ed25519`, `ecdsa-p256`), a MAC key `{tenant}.mac.{purpose}` (type
//! `hmac`). The dot is the separator Transit allows that the parts cannot
//! contain: for the dotted names the tenant's id is checked to be letters,
//! digits, `_` and `-`, not encoded — a `/` is "unsupported path" to
//! Transit even encoded.
//!
//! Signatures and MACs are Vault's `vault:v{n}:…` texts parsed once into
//! their version and bytes; signatures are asked for and verified in JWS
//! marshaling, so an ECDSA signature is `r || s` and never DER. Transit
//! answers `400` both for a key it has not got and for a version a key has
//! not got or no longer serves, and refuses a signature at a named version
//! with a `500` for a version above the latest, retired, or below the key's
//! `min_encryption_version` (measured, Vault 1.21); so a refusal of
//! signing, of a MAC or of verifying is read by one read of the key, on
//! that path only and never by Vault's text, whether `400`, `403` or `500`
//! (ADR-0019): the key missing is its absence, a `403` with the key there
//! [`Error::Forbidden`], a version the key does not sign with — or, for a
//! verification, does not serve — [`Error::NoKeyOfVersion`], an
//! unexplained `400` [`Error::Malformed`]. The public keys are `GET keys/{name}`'s
//! `data.keys.{n}.public_key` of the versions served: base64 of the raw
//! bytes for Ed25519, a PEM SubjectPublicKeyInfo for P-256. A `403` on a
//! KEK operation is read the same way: the key there, it is
//! [`Error::Forbidden`] — the policy does not allow the operation, or the
//! context is not one it admits — and no retry mends it; the key not
//! there, [`Error::KekNotFound`]; the read itself refused, the `403` as it
//! came, for the operator.
//!
//! Built [`with_derivation_context`](VaultTransitService::with_derivation_context),
//! the service serves a derived key (Transit's `derived`): every operation
//! carries the context, base64, and a KEK it makes is made `derived`; what
//! was wrapped under one context does not unwrap under another, and a
//! policy may pin the context a caller passes (ADR-0017). Built
//! [`managed_keys`](VaultTransitService::managed_keys), it makes no KEK on
//! first contact — Transit's `encrypt` would, under a token that may
//! create or update keys — and a tenant without one is
//! [`Error::KekNotFound`] on every wrap; the key is made by whoever has
//! custody, [`KeyCustody`].

mod credential;
#[cfg(feature = "login")]
pub mod login;
#[cfg(feature = "reqwest")]
mod reqwest;
pub mod transport;

use std::num::NonZeroU32;

use ascetic_ddd_session::Session;
use ascetic_ddd_session::rest::HttpAccess;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD as BASE64, URL_SAFE_NO_PAD as BASE64_URL};
use futures::future::BoxFuture;
use p256::pkcs8::DecodePublicKey as _;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Value, json};
use zeroize::Zeroize as _;

use crate::domain::{
    Key, KeyLabel, KeyVersions, Mac, MacKey, PublicKey, PublicKeyring, Signature,
    SignatureAlgorithm, SigningKey, is_key_part,
};
use crate::error::Error;
use crate::port::{
    KekOptions, KeyCustody, KeyFacts, KeyFactsService, KeyForm, KeyKind, KeyManagementService,
    KeyOptions, KeyVersionsService, KmsFacts, MacKeyCustody, MacService, Material,
    PublicKeyService, SigningKeyCustody, SigningService,
};

pub use self::credential::{Credential, Token};
pub use self::transport::{VaultRequest, VaultResponse, VaultTransport};

/// A key name in a path: everything but the unreserved characters is
/// encoded, as Python's `quote(safe="")` does.
const KEY_NAME: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// Runs an operation's body under one token of the service's credential,
/// and once more under a newer one when the KMS refused the first as dead
/// (seedwork ADR-0048): `|token| async { … }`, the body an async block over
/// `token`, run at most twice, inline — no closure, so that the port's
/// futures stay `Send` without naming their lifetimes.
macro_rules! under_one_token {
    ($service:expr, $session:expr, $tenant:expr, $operation:literal, |$token:ident| $run:expr) => {{
        let service = $service;
        // A name that would leave its route is refused before any token is
        // fetched, a login among them (ADR-0051 decision 1).
        VaultTransitService::routable($tenant)?;
        let first = service.credential.source().token().await?;
        let outcome = {
            let $token = &first;
            $run.await
        };
        match outcome {
            Err(refused @ Error::Vault { status: 403, .. }) => {
                match service
                    .after_refusal($session, $tenant, $operation, &first, refused)
                    .await
                {
                    Rerun::Under(newer) => {
                        let outcome = {
                            let $token = &newer;
                            $run.await
                        };
                        match outcome {
                            Err(refused @ Error::Vault { status: 403, .. }) => {
                                service
                                    .after_second_refusal(
                                        $session, $tenant, $operation, &newer, refused,
                                    )
                                    .await
                            }
                            outcome => outcome,
                        }
                    }
                    Rerun::Not(error) => Err(error),
                }
            }
            outcome => outcome,
        }
    }};
}

/// What follows a refusal of an operation's first run.
enum Rerun {
    /// Run it once more, under this newer token.
    Under(Token),
    /// Stop, with this.
    Not(Error),
}

/// The key management service over a Vault Transit mount.
pub struct VaultTransitService {
    credential: Credential,
    mount: String,
    key_type: String,
    context: Option<String>,
    derived_keks: Option<bool>,
    managed_keys: bool,
    admits_imported_keys: bool,
}

impl VaultTransitService {
    /// A service over the Vault at `addr` with a fixed `token`, sent
    /// through the session's client, on the `transit` mount, making keys of
    /// type `aes256-gcm96`: [`VaultTransitService::over`] a
    /// [`Credential::fixed`], for tests and development.
    pub fn new(addr: impl Into<String>, token: impl Into<String>) -> Self {
        Self::over(Credential::fixed(addr, token))
    }

    /// A service under `credential`, on the `transit` mount, making keys of
    /// type `aes256-gcm96`. The services of one process share one
    /// credential per KMS (seedwork ADR-0048).
    pub fn over(credential: Credential) -> Self {
        VaultTransitService {
            credential,
            mount: "transit".to_owned(),
            key_type: "aes256-gcm96".to_owned(),
            context: None,
            derived_keks: None,
            managed_keys: false,
            admits_imported_keys: false,
        }
    }

    /// The same service on a derived key, passing `context` with every
    /// KEK operation and making its KEKs `derived`: one instance per
    /// channel of the bus, built in the composition root from the
    /// channel's name (ADR-0017).
    pub fn with_derivation_context(self, context: impl Into<String>) -> Self {
        VaultTransitService {
            context: Some(context.into()),
            ..self
        }
    }

    /// The same service making no key on first use, of any kind: a tenant
    /// without one is [`Error::KekNotFound`] on every wrap,
    /// [`Error::SigningKeyNotFound`] on `sign` and [`Error::MacKeyNotFound`]
    /// on `mac`, each named by one read of the key. For a holder of the use
    /// ports under a token that may not make keys — a producer or a consumer
    /// of the bus, a service that signs and MACs — whose keys are made by
    /// whoever has their custody (ADR-0017, ADR-0020).
    pub fn managed_keys(self) -> Self {
        VaultTransitService {
            managed_keys: true,
            ..self
        }
    }

    /// The same service adopting, as custody, a key whose material was
    /// imported (ADR-0049): a host that admits a Tenant's own key (BYOK)
    /// says so. A key exportable, backed up in the clear or restored from a
    /// backup is never adopted, whatever the host admits.
    pub fn admit_imported_keys(self) -> Self {
        VaultTransitService {
            admits_imported_keys: true,
            ..self
        }
    }

    /// The same service declaring whether the tenants' KEKs on its mount
    /// are derived (ADR-0050): a custodian built without a context makes
    /// and reads keys its users derive under one. By default they are
    /// derived when the service serves a context; a service serving one
    /// that declares them plain refuses every KEK operation, since it can
    /// only use a derived key.
    pub fn with_derived_keks(self, derived: bool) -> Self {
        VaultTransitService {
            derived_keks: Some(derived),
            ..self
        }
    }

    /// Whether the tenants' KEKs on this mount are derived, as declared or
    /// as a context implies; `None` for an instance that declares nothing
    /// and serves no context.
    fn declared_derivation(&self) -> Result<Option<bool>, Error> {
        match (self.derived_keks, &self.context) {
            (Some(false), Some(_)) => Err(Error::Unsupported(
                "a service serving a derivation context uses derived KEKs alone",
            )),
            (Some(derived), _) => Ok(Some(derived)),
            (None, Some(_)) => Ok(Some(true)),
            (None, None) => Ok(None),
        }
    }

    /// Whether the tenants' KEKs on this mount are derived: as declared, as
    /// a context implies, plain otherwise.
    fn kek_derived(&self) -> Result<bool, Error> {
        Ok(self.declared_derivation()?.unwrap_or(false))
    }

    /// The form this service holds a tenant's key of `kind` to (ADR-0050):
    /// a KEK of its type and declared derivation, a signing key of the
    /// algorithm's Transit type, a MAC key `hmac`; the last two plain.
    fn form_for(&self, kind: KeyKind<'_>) -> Result<KeyForm, Error> {
        Ok(match kind {
            KeyKind::Kek => KeyForm::new(self.key_type.clone(), self.kek_derived()?),
            KeyKind::Signing(algorithm) => KeyForm::new(transit_key_type(algorithm), false),
            KeyKind::Mac(_) => KeyForm::new("hmac", false),
        })
    }

    /// What a KEK this service makes is made with: its type and its
    /// declared derivation.
    fn kek_body(&self) -> Result<Value, Error> {
        Ok(json!({ "type": self.key_type, "derived": self.kek_derived()? }))
    }

    /// `body` with the derivation context, base64, when the service serves
    /// one.
    fn in_context(&self, mut body: Value) -> Value {
        if let (Some(context), Some(object)) = (&self.context, body.as_object_mut()) {
            object.insert(
                "context".to_owned(),
                Value::String(BASE64.encode(context.as_bytes())),
            );
        }
        body
    }

    /// The same service on another mount.
    pub fn with_mount(self, mount: impl Into<String>) -> Self {
        VaultTransitService {
            mount: mount.into(),
            ..self
        }
    }

    /// The same service making keys of another Transit type.
    pub fn with_key_type(self, key_type: impl Into<String>) -> Self {
        VaultTransitService {
            key_type: key_type.into(),
            ..self
        }
    }

    /// The Transit key of a tenant.
    fn key_name(tenant_id: &str) -> String {
        utf8_percent_encode(tenant_id, KEY_NAME).to_string()
    }

    /// Whether a tenant's id names a key at all on Vault's routes (ADR-0051
    /// decision 1): the percent-encoding keeps `.` as it is and the URL's
    /// parsing pops a final `..` segment (`url`), so `..` would decrypt at
    /// the mount's root and `.` under an empty name; a `/` is refused too,
    /// whatever the server decodes `%2F` to. The refusal names no tenant
    /// (ADR-0046).
    ///
    /// # Errors
    /// [`Error::Malformed`] for an empty id, `.`, `..`, or one holding `/`.
    fn routable(tenant_id: &str) -> Result<(), Error> {
        if tenant_id.is_empty() || tenant_id == "." || tenant_id == ".." || tenant_id.contains('/')
        {
            Err(Error::Malformed(
                "a tenant id names no key on the KMS's routes: empty, a dot segment, or holding `/`"
                    .into(),
            ))
        } else {
            Ok(())
        }
    }

    /// The tenant's id as the first part of a dotted key name.
    fn tenant_part(tenant_id: &str) -> Result<&str, Error> {
        if is_key_part(tenant_id) {
            Ok(tenant_id)
        } else {
            Err(Error::Malformed(
                "a tenant id in a key name is letters, digits, `_` and `-`".into(),
            ))
        }
    }

    /// The Transit key a tenant signs with, per algorithm: the model's name
    /// for it, once the tenant's id is known to fit a Transit key name.
    fn signing_key_name(tenant_id: &str, algorithm: SignatureAlgorithm) -> Result<String, Error> {
        Ok(SigningKey::name_of(
            Self::tenant_part(tenant_id)?,
            algorithm,
        ))
    }

    /// The Transit key a tenant makes MACs with, per purpose, likewise.
    fn mac_key_name(tenant_id: &str, purpose: &KeyLabel) -> Result<String, Error> {
        Ok(MacKey::name_of(Self::tenant_part(tenant_id)?, purpose))
    }

    /// One call under the mount, classified by status alone: `204` is an
    /// empty answer, any other `2xx` its body, anything else
    /// [`Error::Vault`] — a `404` included, for the callers that name the
    /// key themselves.
    fn transit<'a, S>(
        &'a self,
        session: &'a S,
        token: &'a Token,
        method: &'static str,
        path: &'a str,
        body: Option<Value>,
    ) -> BoxFuture<'a, Result<Value, Error>>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        Box::pin(async move {
            let url = format!("{}/v1/{}{}", self.credential.addr(), self.mount, path);
            let response = self.send(session, token, method, url, body).await?;
            match response.status {
                204 => Ok(json!({})),
                status if (200..300).contains(&status) => {
                    Ok(response.body.unwrap_or_else(|| json!({})))
                }
                status => Err(Error::Vault {
                    status,
                    method,
                    path: path.to_owned(),
                    message: without_key_name(&errors_of(response.body.as_ref()), path),
                }),
            }
        })
    }

    /// One call under `token`, through the credential's transport or, for a
    /// fixed token, the session's client; timed by the session's observer
    /// either way. Boxed, as [`VaultTransitService::transit`] is: the
    /// client's future is checked `Send` here, where its lifetimes are
    /// known, and not by every caller up the chain.
    fn send<'a, S>(
        &'a self,
        session: &'a S,
        token: &'a Token,
        method: &'static str,
        url: String,
        body: Option<Value>,
    ) -> BoxFuture<'a, Result<VaultResponse, Error>>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        Box::pin(async move {
            let observed = url.clone();
            let response = match self.credential.source().transport() {
                Some(transport) => {
                    let call = transport.send_owned(method, url, token.clone(), body);
                    session.request(method, &observed, call).await
                }
                None => {
                    let call =
                        session
                            .http()
                            .send(VaultRequest::new(method, url, token.expose(), body));
                    session.request(method, &observed, call).await
                }
            };
            response.map_err(Error::Transport)
        })
    }

    /// Whether the KMS still takes `token`, by its own `lookup-self`: every
    /// service's policy grants it, so a `403` there is the token's, not a
    /// policy's — expired, revoked or unknown (measured, Vault 1.21.4 and
    /// OpenBao 2.7.2, seedwork ADR-0048). Anything else is the KMS's, as it
    /// came.
    async fn alive<S>(&self, session: &S, token: &Token) -> Result<bool, Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let url = format!("{}/v1/auth/token/lookup-self", self.credential.addr());
        let response = self.send(session, token, "GET", url, None).await?;
        match response.status {
            status if (200..300).contains(&status) => Ok(true),
            403 => Ok(false),
            status => Err(Error::Vault {
                status,
                method: "GET",
                path: "auth/token/lookup-self".to_owned(),
                message: errors_of(response.body.as_ref()),
            }),
        }
    }

    /// What follows a `403` an operation left as it came, under `token`
    /// (seedwork ADR-0048): the token's own `lookup-self` reads it. Alive,
    /// the policy refuses `operation` on the tenant's key,
    /// [`Error::Forbidden`]; dead, the credential is told so, and a newer
    /// token it gives runs the operation once more — safe, since Vault
    /// refuses a call before it executes it, and every step of an operation
    /// converges when run again (a rotation makes one version more, which
    /// serves as well); none, the `403` as it came, the caller's
    /// credentials.
    async fn after_refusal<S>(
        &self,
        session: &S,
        tenant_id: &str,
        operation: &'static str,
        token: &Token,
        refused: Error,
    ) -> Rerun
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        match self.alive(session, token).await {
            Ok(true) => Rerun::Not(forbidden(tenant_id, operation)),
            Ok(false) => match self.credential.source().after_dead(token).await {
                Some(Ok(newer)) => Rerun::Under(newer),
                Some(Err(error)) => Rerun::Not(error),
                None => Rerun::Not(refused),
            },
            Err(error) => Rerun::Not(error),
        }
    }

    /// What follows a `403` the operation's second run left as it came:
    /// read the same way, never a third run.
    async fn after_second_refusal<S, T>(
        &self,
        session: &S,
        tenant_id: &str,
        operation: &'static str,
        token: &Token,
        refused: Error,
    ) -> Result<T, Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        match self.alive(session, token).await {
            Ok(true) => Err(forbidden(tenant_id, operation)),
            Ok(false) => {
                self.credential.source().dead(token);
                Err(refused)
            }
            Err(error) => Err(error),
        }
    }

    /// `POST keys/{name}` with `body`: makes the key, or does nothing to one
    /// that exists.
    async fn ensure_named<S>(
        &self,
        session: &S,
        token: &Token,
        name: &str,
        body: Value,
    ) -> Result<(), Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let path = format!("/keys/{name}");
        self.transit(session, token, "POST", &path, Some(body))
            .await?;
        Ok(())
    }

    /// The key as Vault describes it, `None` when there is none. Transit
    /// answers a missing key's read `404` with no words, and a path no
    /// mount serves `404` with "no handler for route" (measured, Vault
    /// 1.21.4, seedwork ADR-0039): only the first is a key not there; the
    /// second is a missing or misnamed mount, and stays the refusal it is.
    async fn read_named<S>(
        &self,
        session: &S,
        token: &Token,
        name: &str,
    ) -> Result<Option<Value>, Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let path = format!("/keys/{name}");
        match self.transit(session, token, "GET", &path, None).await {
            Ok(answer) => Ok(Some(answer)),
            Err(Error::Vault {
                status: 404,
                ref message,
                ..
            }) if message.is_empty() => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Makes the named key with `body` — `POST keys/{name}`, which Transit
    /// answers for a key that exists without touching it (measured: Vault
    /// 1.21 and OpenBao 2.7 with its description, Vault 1.11 with `204` and
    /// nothing) — then reads it, always, and holds what is there to what was
    /// asked: another type, or another `derived`, is [`Error::Conflict`]; a
    /// material that is or was outside the KMS is [`Error::NotAdoptable`]
    /// (ADR-0049); a rotation period asked and not the key's is set by
    /// `config`. Answers the latest version.
    #[allow(clippy::too_many_arguments)]
    async fn create_named<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        name: &str,
        key_type: &str,
        derived: bool,
        auto_rotate_period: Option<std::time::Duration>,
        mut body: Value,
    ) -> Result<u32, Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        if let (Some(period), Some(object)) = (auto_rotate_period, body.as_object_mut()) {
            object.insert("auto_rotate_period".to_owned(), json!(period.as_secs()));
        }
        let path = format!("/keys/{name}");
        // A making refused is left as it came: the token's own read tells
        // the policy's refusal from a token's death (seedwork ADR-0048).
        self.transit(session, token, "POST", &path, Some(body))
            .await?;
        let answer = self
            .read_named(session, token, name)
            .await?
            .ok_or_else(|| Error::Malformed("the key vanished while being made".into()))?;
        let data = answer.get("data");
        held_to(&answer, KeyForm::new(key_type, derived), tenant_id)?;
        let facts = kms_facts_of(&answer)?;
        if facts.extractable() || facts.restored || (facts.imported && !self.admits_imported_keys) {
            return Err(Error::NotAdoptable {
                tenant_id: tenant_id.to_owned(),
                facts,
            });
        }
        if let Some(period) = auto_rotate_period {
            let found = data
                .and_then(|data| data.get("auto_rotate_period"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if found != period.as_secs() {
                let path = format!("/keys/{name}/config");
                self.transit(
                    session,
                    token,
                    "POST",
                    &path,
                    Some(json!({ "auto_rotate_period": period.as_secs() })),
                )
                .await?;
            }
        }
        version_field(&answer, "latest_version")
    }

    /// The next version of the named key, `POST keys/{name}/rotate`, which
    /// Transit refuses for a key it has not got: a rotation never makes the
    /// first version. Answers the new latest version, from the answer or,
    /// where Vault said nothing, one read.
    async fn rotate_named<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        name: &str,
        missing: Error,
    ) -> Result<u32, Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let path = format!("/keys/{name}/rotate");
        let answer = match self
            .transit(session, token, "POST", &path, Some(json!({})))
            .await
        {
            Ok(answer) => answer,
            Err(error) => {
                return Err(self
                    .explain_custody(session, token, tenant_id, name, "rotate", missing, error)
                    .await);
            }
        };
        if let Ok(version) = version_field(&answer, "latest_version") {
            return Ok(version);
        }
        let answer = self
            .read_named(session, token, name)
            .await?
            .ok_or_else(|| Error::Malformed("the key vanished while rotating".into()))?;
        version_field(&answer, "latest_version")
    }

    /// Retires the named key's versions below `version` by its
    /// `min_decryption_version`, after one read: a bound above the latest
    /// is [`Error::NoKeyOfVersion`] and nothing is written; one at or below
    /// the floor there is writes nothing — Transit lowers the floor when
    /// asked (measured, Vault 1.21), and a retried or a stale retirement
    /// must not bring a version back. Where the key has a signing floor of
    /// its own (`min_encryption_version`, not zero) below the bound, it is
    /// raised with it in the same call: Transit holds it at or above the
    /// decryption floor, and a retired version signs nothing anyway.
    async fn retire_named<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        name: &str,
        version: u32,
        missing: Error,
    ) -> Result<(), Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let Some(answer) = self.read_named(session, token, name).await? else {
            return Err(missing);
        };
        let latest = version_field(&answer, "latest_version")?;
        if version > latest {
            return Err(Error::NoKeyOfVersion(version));
        }
        let floor = version_field(&answer, "min_decryption_version")?;
        if version <= floor {
            return Ok(());
        }
        let mut body = json!({ "min_decryption_version": version });
        let signing_floor = version_field(&answer, "min_encryption_version").unwrap_or(0);
        if (1..version).contains(&signing_floor)
            && let Some(object) = body.as_object_mut()
        {
            object.insert("min_encryption_version".to_owned(), json!(version));
        }
        let path = format!("/keys/{name}/config");
        match self
            .transit(session, token, "POST", &path, Some(body))
            .await
        {
            Ok(_) => Ok(()),
            Err(error) => Err(self
                .explain_custody(session, token, tenant_id, name, "retire", missing, error)
                .await),
        }
    }

    /// What a refusal of a custody operation on the named key means, by one
    /// read on a `400` or a `403`: the key not there, `missing`; a `403`
    /// with the key there, [`Error::Forbidden`] — the identity holds no
    /// custody; a `400` with the key there, the request's own fault,
    /// [`Error::Malformed`] with Vault's words. Anything else, and a read
    /// refused, as it came.
    #[allow(clippy::too_many_arguments)]
    async fn explain_custody<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        name: &str,
        operation: &'static str,
        missing: Error,
        error: Error,
    ) -> Error
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let Error::Vault {
            status: status @ (400 | 403),
            ref message,
            ..
        } = error
        else {
            return error;
        };
        match self.read_named(session, token, name).await {
            Ok(None) => missing,
            Ok(Some(_)) if status == 403 => Error::Forbidden {
                tenant_id: tenant_id.to_owned(),
                operation,
            },
            Ok(Some(_)) => Error::Malformed(format!("vault refused {operation}: {message}")),
            Err(_) => error,
        }
    }

    /// Deletes the named key, every version; none is not an error. A
    /// refusal is left as it came: under a token the KMS still takes, it is
    /// the policy's, [`Error::Forbidden`]; under a dead one, the token's
    /// (seedwork ADR-0048).
    async fn delete_named<S>(&self, session: &S, token: &Token, name: &str) -> Result<(), Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        if self.read_named(session, token, name).await?.is_none() {
            return Ok(());
        }
        let path = format!("/keys/{name}/config");
        self.transit(
            session,
            token,
            "POST",
            &path,
            Some(json!({ "deletion_allowed": true })),
        )
        .await?;
        let path = format!("/keys/{name}");
        self.transit(session, token, "DELETE", &path, None).await?;
        Ok(())
    }

    /// Makes the tenant's KEK unless the keys are managed elsewhere.
    async fn ensure_key<S>(&self, session: &S, token: &Token, tenant_id: &str) -> Result<(), Error>
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        if self.managed_keys {
            return Ok(());
        }
        let path = format!("/keys/{}", Self::key_name(tenant_id));
        self.transit(session, token, "POST", &path, Some(self.kek_body()?))
            .await?;
        Ok(())
    }

    /// What a refusal of a KEK operation means, by one read of the key
    /// (seedwork ADR-0039 decision 8, amending ADR-0017 point 5):
    /// - a `400`, Transit's answer to a key it has not got: the key not
    ///   there, [`Error::KekNotFound`] with no version; the version the
    ///   operation named outside what the key serves,
    ///   [`Error::NoKeyOfVersion`]; the key there and the version served,
    ///   the request's own fault, which no retry mends — on `decrypt` and
    ///   `rewrap` [`Error::Decrypt`] (a wrong context, bytes changed since
    ///   they were sealed), elsewhere [`Error::Malformed`] with Vault's
    ///   words; the read failed, what the `400` means is not known: the
    ///   `400` as it came, of the moment;
    /// - a `403` with the key there, [`Error::Forbidden`]; otherwise the
    ///   `403` as it came — Vault checks the policy before it looks the key
    ///   up (measured, Vault 1.21.4), so a `403` proves nothing of the key,
    ///   and reading it as a key not there would read a policy's drift as
    ///   every Tenant's key shredded.
    async fn explain_kek<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        key_version: Option<u32>,
        operation: &'static str,
        error: Error,
    ) -> Error
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let name = Self::key_name(tenant_id);
        match error {
            Error::Vault {
                status: 400,
                ref message,
                ..
            } => match self.read_named(session, token, &name).await {
                Ok(None) => Error::KekNotFound {
                    tenant_id: tenant_id.to_owned(),
                    key_version: None,
                },
                Ok(Some(answer)) => match key_version {
                    Some(version) if !serves(&answer, version) => Error::NoKeyOfVersion(version),
                    _ if matches!(operation, "decrypt" | "rewrap") => Error::Decrypt,
                    _ => Error::Malformed(format!("vault refused {operation}: {message}")),
                },
                Err(_) => error,
            },
            Error::Vault { status: 403, .. } => {
                match self.read_named(session, token, &name).await {
                    Ok(Some(_)) => Error::Forbidden {
                        tenant_id: tenant_id.to_owned(),
                        operation,
                    },
                    Ok(None) | Err(_) => error,
                }
            }
            error => error,
        }
    }
}

impl VaultTransitService {
    /// What a refusal of signing or of a MAC means, by one read of the key —
    /// on a `400`, a `403` or a `500`, since Transit answers `400` for a key
    /// it has not got and, signing at a named version, `500` for a version
    /// above the latest, retired, or below the one the key signs from
    /// (measured, Vault 1.21): the key not there, `missing`; a `403` with
    /// the key there, [`Error::Forbidden`]; a version asked that the key does
    /// not sign with — or, verifying, does not serve — [`Error::NoKeyOfVersion`];
    /// a `400` the read does not explain, the request's own fault, [`Error::Malformed`] (the rule
    /// ADR-0017 point 5 set for the KEK); a `500` it does not explain stays
    /// Vault's, of the moment; the read refused, the refusal as it came. Any
    /// other status — `429`, `502`, `503`, `504` — is left as it came,
    /// unread: a read would add to the load a rate limit protects, or meet
    /// the same sealed or standby node. Vault's texts are not matched.
    #[allow(clippy::too_many_arguments)]
    async fn explain_use<S>(
        &self,
        session: &S,
        token: &Token,
        tenant_id: &str,
        name: &str,
        operation: &'static str,
        asked: Option<Asked>,
        missing: Error,
        error: Error,
    ) -> Error
    where
        S: Session + HttpAccess + Sync,
        S::Client: VaultTransport,
    {
        let Error::Vault {
            status: status @ (400 | 403 | 500),
            ref message,
            ..
        } = error
        else {
            return error;
        };
        match self.read_named(session, token, name).await {
            Ok(None) => missing,
            Ok(Some(_)) if status == 403 => Error::Forbidden {
                tenant_id: tenant_id.to_owned(),
                operation,
            },
            Ok(Some(answer)) if asked.is_some_and(|asked| !asked.holds(&answer)) => {
                Error::NoKeyOfVersion(asked.map_or(0, Asked::version))
            }
            Ok(Some(_)) if status == 400 => {
                Error::Malformed(format!("vault refused {operation}: {message}"))
            }
            Ok(Some(_)) | Err(_) => error,
        }
    }
}

/// The key's name a Transit `path` names: `/datakey/plaintext/{name}`,
/// `/keys/{name}[/…]`, or `/{operation}/{name}`.
fn key_name_in(path: &str) -> Option<&str> {
    let mut parts = path.trim_start_matches('/').split('/');
    let name = match parts.next()? {
        "datakey" => parts.nth(1),
        _ => parts.next(),
    }?;
    (!name.is_empty()).then_some(name)
}

/// `message` with the name of the key `path` names written as `<key>`: a
/// key's name is its tenant's (seedwork ADR-0042 decision 9), and Vault quotes
/// the request's path in some answers — a rate limit's, a route's — where it
/// would reach a log, a stored failure and a host's answer to a client
/// (seedwork ADR-0046). Only whole names are written over: a name is matched
/// where it stands apart from the characters a name is made of, so that a
/// short one never cuts into another word.
fn without_key_name(message: &str, path: &str) -> String {
    let Some(name) = key_name_in(path) else {
        return message.to_owned();
    };
    let in_name = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '%');
    let mut written = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(at) = rest.find(name) {
        let before = rest[..at].chars().next_back();
        let after = rest[at + name.len()..].chars().next();
        written.push_str(&rest[..at]);
        if before.is_some_and(in_name) || after.is_some_and(in_name) {
            written.push_str(name);
        } else {
            written.push_str("<key>");
        }
        rest = &rest[at + name.len()..];
    }
    written.push_str(rest);
    written
}

/// What Vault said in `{"errors": [...]}`, joined.
fn errors_of(body: Option<&Value>) -> String {
    body.and_then(|body| body.get("errors"))
        .and_then(Value::as_array)
        .map(|errors| {
            errors
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("; ")
        })
        .unwrap_or_default()
}

/// A Vault answer that could not be read, as the answer it was: a `200`
/// with words for what was missing or garbled, of the moment rather than
/// the request's fault (ADR-0039 decision 8). The helpers below read an
/// answer as [`Error::Malformed`], since they do not know the request; the
/// operation that sent it turns that into this, and passes anything else
/// on.
fn unread<'a>(method: &'static str, path: &'a str) -> impl FnOnce(Error) -> Error + 'a {
    move |error| match error {
        Error::Malformed(message) => Error::Vault {
            status: 200,
            method,
            path: path.to_owned(),
            message,
        },
        other => other,
    }
}

/// `data.plaintext` of an answer, decoded into a key, the text in the
/// answer wiped whether or not it decodes: the key's one copy this adapter
/// keeps is the [`Key`]'s, which wipes itself. The transport's buffers it
/// was read from are not this adapter's to wipe.
fn plaintext_of(answer: &mut Value) -> Result<Key, Error> {
    let Some(Value::String(text)) = answer
        .get_mut("data")
        .and_then(|data| data.get_mut("plaintext"))
    else {
        return Err(Error::Malformed(
            "vault answered without `data.plaintext`".into(),
        ));
    };
    let decoded = BASE64.decode(text.as_bytes());
    text.zeroize();
    decoded.map(Key::new).map_err(|error| {
        Error::Malformed(format!("vault's `data.plaintext` is not base64: {error}"))
    })
}

/// `data.<field>` of an answer, as text.
fn text_field<'a>(answer: &'a Value, field: &str) -> Result<&'a str, Error> {
    answer
        .get("data")
        .and_then(|data| data.get(field))
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Malformed(format!("vault answered without `data.{field}`")))
}

/// A wrapped DEK is Vault's ciphertext text.
fn ciphertext_text(encrypted_dek: &[u8]) -> Result<&str, Error> {
    std::str::from_utf8(encrypted_dek)
        .map_err(|_| Error::Malformed("a Vault ciphertext is text, `vault:v1:…`".into()))
}

/// What Transit tells of a key's material in its read `answer`
/// (ADR-0049): `exportable`, `allow_plaintext_backup` and `imported_key`
/// must be there — a Vault below 1.11 answers no `imported_key` — and a
/// missing one is [`Error::Malformed`], never read as false; `restore_info`
/// and `backup_info` are there only for a key restored or backed up.
fn kms_facts_of(answer: &Value) -> Result<KmsFacts, Error> {
    let data = answer.get("data");
    let flag = |field: &str| {
        data.and_then(|data| data.get(field))
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                Error::Malformed(format!(
                    "a key's read carries no `{field}`: a KMS that does not tell it (Vault below 1.11) cannot be held to it"
                ))
            })
    };
    let present = |field: &str| {
        data.and_then(|data| data.get(field))
            .is_some_and(|value| !value.is_null())
    };
    Ok(KmsFacts::made_here()
        .with_exportable(flag("exportable")?)
        .with_plaintext_backup(flag("allow_plaintext_backup")?)
        .with_imported(flag("imported_key")?)
        .with_restored(present("restore_info"))
        .with_backed_up(present("backup_info")))
}

/// The form a key's read `answer` names (ADR-0050): `type` and `derived`
/// must be there, and a missing one is [`Error::Malformed`], never read as
/// empty or plain.
fn form_of(answer: &Value) -> Result<KeyForm, Error> {
    let data = answer.get("data");
    let key_type = data
        .and_then(|data| data.get("type"))
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Malformed("a key's read carries no `type`".into()))?;
    let derived = data
        .and_then(|data| data.get("derived"))
        .and_then(Value::as_bool)
        .ok_or_else(|| Error::Malformed("a key's read carries no `derived`".into()))?;
    Ok(KeyForm::new(key_type, derived))
}

/// The key a read `answer` describes, held to the form `asked`: another is
/// [`Error::Conflict`], carrying the material the read tells when it tells
/// it all (ADR-0050). Both paths that read a key — the facts' read and
/// custody's adoption — hold it here, the form before the material.
fn held_to(answer: &Value, asked: KeyForm, tenant_id: &str) -> Result<(), Error> {
    let found = form_of(answer)?;
    if found == asked {
        return Ok(());
    }
    let material = kms_facts_of(answer).ok().map(Material::Kms);
    Err(Error::conflict(tenant_id, found, asked, material))
}

/// The versions a symmetric key's read `answer` serves, from its floor to
/// its latest, each made when `data.keys.{n}` says, in Unix seconds
/// (measured on OpenBao 2.7.2, Vault 1.21.4 and 1.11.0): a version served
/// without a making, a making of zero or not a count, or no floor, is
/// [`Error::Malformed`].
fn versions_of(answer: &Value) -> Result<KeyVersions, Error> {
    let floor = version_field(answer, "min_decryption_version")?;
    let latest = version_field(answer, "latest_version")?;
    let keys = answer
        .get("data")
        .and_then(|data| data.get("keys"))
        .and_then(Value::as_object)
        .ok_or_else(|| Error::Malformed("a key's read carries no `keys`".into()))?;
    let made = (floor..=latest)
        .map(|version| {
            keys.get(&version.to_string())
                .and_then(Value::as_u64)
                .filter(|seconds| *seconds > 0)
                .map(|seconds| {
                    (
                        version,
                        std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds),
                    )
                })
                .ok_or_else(|| Error::Malformed("a version served carries no making".into()))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    KeyVersions::new(made)
}

/// `data.<field>` of an answer as a version.
fn version_field(answer: &Value, field: &str) -> Result<u32, Error> {
    answer
        .get("data")
        .and_then(|data| data.get(field))
        .and_then(Value::as_u64)
        .and_then(|version| u32::try_from(version).ok())
        .ok_or_else(|| Error::Malformed(format!("vault answered without `data.{field}`")))
}

/// Whether the key, as Vault describes it, serves `version`: made, and not
/// retired by `min_decryption_version`.
fn serves(answer: &Value, version: u32) -> bool {
    let latest = version_field(answer, "latest_version").unwrap_or(0);
    let oldest = version_field(answer, "min_decryption_version").unwrap_or(1);
    (oldest..=latest).contains(&version)
}

/// What a use asks of a version of the key: that it signs with it, or that
/// it serves it — verifies a signature by it. A version below the key's
/// `min_encryption_version` serves and no longer signs, so a refusal of a
/// signature by it is the version's, and a refusal of its verification is
/// the request's own.
#[derive(Clone, Copy)]
enum Asked {
    Signs(u32),
    Serves(u32),
}

impl Asked {
    fn version(self) -> u32 {
        match self {
            Asked::Signs(version) | Asked::Serves(version) => version,
        }
    }

    /// Whether the key, as Vault describes it, holds what was asked.
    fn holds(self, answer: &Value) -> bool {
        match self {
            Asked::Signs(version) => signs(answer, version),
            Asked::Serves(version) => serves(answer, version),
        }
    }
}

/// Whether the key, as Vault describes it, signs with `version`: made, not
/// retired, and not below `min_encryption_version` — which Transit holds as
/// a floor of signing too, `0` or absent meaning no floor of its own
/// (measured, Vault 1.21: a retirement does not raise it).
fn signs(answer: &Value, version: u32) -> bool {
    let latest = version_field(answer, "latest_version").unwrap_or(0);
    let floor = version_field(answer, "min_decryption_version")
        .unwrap_or(1)
        .max(version_field(answer, "min_encryption_version").unwrap_or(0))
        .max(1);
    (floor..=latest).contains(&version)
}

/// The signature of `algorithm` in a `sign` answer: the version Vault
/// names, and the JWS bytes.
fn signature_of(algorithm: SignatureAlgorithm, answer: &Value) -> Result<Signature, Error> {
    let (key_version, payload) = versioned(text_field(answer, "signature")?, "signature")?;
    let bytes = BASE64_URL.decode(payload).map_err(|error| {
        Error::Malformed(format!("vault's signature is not JWS base64: {error}"))
    })?;
    Ok(Signature::new(algorithm, key_version, bytes))
}

/// The public halves of the versions a key described by `answer` serves:
/// `data.keys.{n}.public_key`, base64 of the raw bytes for Ed25519, a PEM
/// SubjectPublicKeyInfo for P-256, each read into the model's form. The key
/// must be of the algorithm's Transit type.
fn public_keyring(algorithm: SignatureAlgorithm, answer: &Value) -> Result<PublicKeyring, Error> {
    let kind = text_field(answer, "type")?;
    if kind != transit_key_type(algorithm) {
        return Err(Error::Malformed(format!(
            "vault describes the key as `{kind}`, not as a {algorithm} key"
        )));
    }
    let keys = answer
        .get("data")
        .and_then(|data| data.get("keys"))
        .and_then(Value::as_object)
        .ok_or_else(|| Error::Malformed("vault answered without `data.keys`".into()))?;
    let mut ring = Vec::with_capacity(keys.len());
    for (version, entry) in keys {
        let version: u32 = version
            .parse()
            .map_err(|_| Error::Malformed(format!("vault names a key version `{version}`")))?;
        if !serves(answer, version) {
            continue;
        }
        let text = entry
            .get("public_key")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::Malformed(format!("vault answered no public key for v{version}"))
            })?;
        ring.push((version, public_key_of(algorithm, text)?));
    }
    PublicKeyring::new(algorithm, ring)
}

/// A public key as Transit publishes it, in the model's form.
fn public_key_of(algorithm: SignatureAlgorithm, text: &str) -> Result<PublicKey, Error> {
    let malformed =
        |what: &str| Error::Malformed(format!("vault's {algorithm} public key: {what}"));
    match algorithm {
        SignatureAlgorithm::Ed25519 => {
            let bytes = BASE64
                .decode(text.trim())
                .map_err(|_| malformed("not base64"))?;
            PublicKey::new(algorithm, bytes)
        }
        SignatureAlgorithm::EcdsaP256 => {
            // The PEM without its armor is the DER of a SubjectPublicKeyInfo,
            // base64; the key inside is the SEC1 point the model holds.
            let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
            if lines.next() != Some("-----BEGIN PUBLIC KEY-----") {
                return Err(malformed("not a PEM public key"));
            }
            let body: String = lines
                .take_while(|line| !line.starts_with("-----"))
                .collect();
            if !text.contains("-----END PUBLIC KEY-----") {
                return Err(malformed("not a PEM public key"));
            }
            let der = BASE64.decode(body).map_err(|_| malformed("not base64"))?;
            let key = p256::ecdsa::VerifyingKey::from_public_key_der(&der)
                .map_err(|_| malformed("not a P-256 SubjectPublicKeyInfo"))?;
            PublicKey::new(algorithm, key.to_sec1_bytes())
        }
    }
}

/// The version and the payload of a `vault:v{n}:{payload}` text.
fn versioned(text: &str, what: &str) -> Result<(u32, String), Error> {
    let malformed = || Error::Malformed(format!("a Vault {what} is `vault:v<n>:…`, not `{text}`"));
    let rest = text.strip_prefix("vault:v").ok_or_else(malformed)?;
    let (version, payload) = rest.split_once(':').ok_or_else(malformed)?;
    let version = version.parse::<u32>().map_err(|_| malformed())?;
    Ok((version, payload.to_owned()))
}

/// The parameters a signing operation names beside the input: JWS
/// marshaling for every algorithm, so the bytes are the algorithm's raw
/// form; the hash where the algorithm takes one.
fn signing_parameters(algorithm: SignatureAlgorithm) -> Value {
    match algorithm {
        SignatureAlgorithm::Ed25519 => json!({ "marshaling_algorithm": "jws" }),
        SignatureAlgorithm::EcdsaP256 => json!({
            "marshaling_algorithm": "jws",
            "hash_algorithm": "sha2-256",
        }),
    }
}

/// The Transit type of the key an algorithm signs with.
fn transit_key_type(algorithm: SignatureAlgorithm) -> &'static str {
    match algorithm {
        SignatureAlgorithm::Ed25519 => "ed25519",
        SignatureAlgorithm::EcdsaP256 => "ecdsa-p256",
    }
}

fn with_input(mut parameters: Value, input: &[u8]) -> Value {
    if let Some(object) = parameters.as_object_mut() {
        object.insert("input".to_owned(), Value::String(BASE64.encode(input)));
    }
    parameters
}

impl<S> KeyFactsService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn key_facts(
        &self,
        session: &S,
        tenant_id: &str,
        kind: KeyKind<'_>,
    ) -> Result<KeyFacts, Error> {
        let asked = self.form_for(kind)?;
        let (name, missing) = Self::named(tenant_id, kind)?;
        let answer = under_one_token!(self, session, tenant_id, "read", |token| async {
            self.read_named(session, token, &name).await
        })?
        .ok_or(missing)?;
        held_to(&answer, asked, tenant_id)?;
        Ok(KeyFacts {
            latest_version: version_field(&answer, "latest_version")?,
            material: Material::Kms(kms_facts_of(&answer)?),
        })
    }
}

impl<S> KeyVersionsService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn key_versions(
        &self,
        session: &S,
        tenant_id: &str,
        kind: KeyKind<'_>,
    ) -> Result<KeyVersions, Error> {
        if let KeyKind::Signing(_) = kind {
            // An asymmetric key's `keys.{n}` is an object whose
            // `creation_time` is RFC 3339 text (measured): read when a
            // signing key is first retired by age (ADR-0050 § Owed).
            return Err(Error::Unsupported(
                "the versions of a signing key are not read",
            ));
        }
        let asked = self.form_for(kind)?;
        let (name, missing) = Self::named(tenant_id, kind)?;
        let answer = under_one_token!(self, session, tenant_id, "read", |token| async {
            self.read_named(session, token, &name).await
        })?
        .ok_or(missing)?;
        held_to(&answer, asked, tenant_id)?;
        versions_of(&answer)
    }
}

impl VaultTransitService {
    /// The name of a tenant's key of `kind`, and the error a read finding
    /// none answers.
    fn named(tenant_id: &str, kind: KeyKind<'_>) -> Result<(String, Error), Error> {
        Ok(match kind {
            KeyKind::Kek => (
                Self::key_name(tenant_id),
                Error::KekNotFound {
                    tenant_id: tenant_id.to_owned(),
                    key_version: None,
                },
            ),
            KeyKind::Signing(algorithm) => (
                Self::signing_key_name(tenant_id, algorithm)?,
                Error::SigningKeyNotFound {
                    tenant_id: tenant_id.to_owned(),
                    algorithm,
                },
            ),
            KeyKind::Mac(purpose) => (
                Self::mac_key_name(tenant_id, purpose)?,
                Error::MacKeyNotFound {
                    tenant_id: tenant_id.to_owned(),
                    purpose: purpose.to_string(),
                },
            ),
        })
    }
}

impl<S> KeyManagementService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn key_exists(&self, session: &S, tenant_id: &str) -> Result<bool, Error> {
        under_one_token!(self, session, tenant_id, "read", |token| async {
            Ok(self
                .read_named(session, token, &Self::key_name(tenant_id))
                .await?
                .is_some())
        })
    }

    async fn encrypt_dek(&self, session: &S, tenant_id: &str, dek: &Key) -> Result<Vec<u8>, Error> {
        under_one_token!(self, session, tenant_id, "encrypt", |token| async {
            self.ensure_key(session, token, tenant_id).await?;
            let path = format!("/encrypt/{}", Self::key_name(tenant_id));
            let body = self.in_context(json!({ "plaintext": BASE64.encode(dek.as_bytes()) }));
            let answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_kek(session, token, tenant_id, None, "encrypt", error)
                        .await);
                }
            };
            Ok(text_field(&answer, "ciphertext")
                .map_err(unread("POST", &path))?
                .as_bytes()
                .to_vec())
        })
    }

    async fn decrypt_dek(
        &self,
        session: &S,
        tenant_id: &str,
        encrypted_dek: &[u8],
    ) -> Result<Key, Error> {
        under_one_token!(self, session, tenant_id, "decrypt", |token| async {
            let text = ciphertext_text(encrypted_dek)?;
            let (key_version, _) = versioned(text, "ciphertext")?;
            let path = format!("/decrypt/{}", Self::key_name(tenant_id));
            let body = self.in_context(json!({ "ciphertext": text }));
            let mut answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_kek(
                            session,
                            token,
                            tenant_id,
                            Some(key_version),
                            "decrypt",
                            error,
                        )
                        .await);
                }
            };
            plaintext_of(&mut answer).map_err(unread("POST", &path))
        })
    }

    async fn generate_dek(&self, session: &S, tenant_id: &str) -> Result<(Key, Vec<u8>), Error> {
        under_one_token!(self, session, tenant_id, "datakey", |token| async {
            self.ensure_key(session, token, tenant_id).await?;
            let path = format!("/datakey/plaintext/{}", Self::key_name(tenant_id));
            let body = self.in_context(json!({ "bits": 256 }));
            let mut answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_kek(session, token, tenant_id, None, "datakey", error)
                        .await);
                }
            };
            let encrypted_dek = text_field(&answer, "ciphertext")
                .map_err(unread("POST", &path))?
                .as_bytes()
                .to_vec();
            let dek = plaintext_of(&mut answer).map_err(unread("POST", &path))?;
            Ok((dek, encrypted_dek))
        })
    }

    async fn rewrap_dek(
        &self,
        session: &S,
        tenant_id: &str,
        encrypted_dek: &[u8],
    ) -> Result<Vec<u8>, Error> {
        under_one_token!(self, session, tenant_id, "rewrap", |token| async {
            let text = ciphertext_text(encrypted_dek)?;
            let (key_version, _) = versioned(text, "ciphertext")?;
            let path = format!("/rewrap/{}", Self::key_name(tenant_id));
            let body = self.in_context(json!({ "ciphertext": text }));
            let answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_kek(
                            session,
                            token,
                            tenant_id,
                            Some(key_version),
                            "rewrap",
                            error,
                        )
                        .await);
                }
            };
            Ok(text_field(&answer, "ciphertext")
                .map_err(unread("POST", &path))?
                .as_bytes()
                .to_vec())
        })
    }
}

impl<S> KeyCustody<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    /// `POST keys/{name}` with the service's key type, `derived` and the
    /// rotation period asked; a key there of another type or another
    /// `derived` is [`Error::Conflict`], since neither can be changed; the
    /// period, which can, is set by `config` when it differs.
    async fn create_kek(
        &self,
        session: &S,
        tenant_id: &str,
        options: &KekOptions,
    ) -> Result<u32, Error> {
        // A KEK's derivation declared by the service, or implied by its
        // context, is not contradicted by the options: asked otherwise,
        // nothing is sent (ADR-0050). An instance that declares nothing and
        // serves no context takes the options' word.
        if self
            .declared_derivation()?
            .is_some_and(|declared| declared != options.derived)
        {
            return Err(Error::Unsupported(
                "a KEK's derivation is the service's, declared with `with_derived_keks`",
            ));
        }
        under_one_token!(self, session, tenant_id, "create", |token| async {
            self.create_named(
                session,
                token,
                tenant_id,
                &Self::key_name(tenant_id),
                &self.key_type,
                options.derived,
                options.auto_rotate_period,
                json!({ "type": self.key_type, "derived": options.derived }),
            )
            .await
        })
    }

    async fn rotate_kek(&self, session: &S, tenant_id: &str) -> Result<u32, Error> {
        under_one_token!(self, session, tenant_id, "rotate", |token| async {
            self.rotate_named(
                session,
                token,
                tenant_id,
                &Self::key_name(tenant_id),
                kek_not_found(tenant_id),
            )
            .await
        })
    }

    /// `min_decryption_version` of the key raised to `version`, never
    /// lowered.
    async fn retire_kek_versions_before(
        &self,
        session: &S,
        tenant_id: &str,
        version: u32,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "retire", |token| async {
            self.retire_named(
                session,
                token,
                tenant_id,
                &Self::key_name(tenant_id),
                version,
                kek_not_found(tenant_id),
            )
            .await
        })
    }

    async fn delete_kek(&self, session: &S, tenant_id: &str) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "delete", |token| async {
            self.delete_named(session, token, &Self::key_name(tenant_id))
                .await
        })
    }
}

/// The policy's refusal of `operation` on the tenant's key: a `403` under
/// a token the KMS still takes.
fn forbidden(tenant_id: &str, operation: &'static str) -> Error {
    Error::Forbidden {
        tenant_id: tenant_id.to_owned(),
        operation,
    }
}

/// The refusal of a tenant without a KEK.
fn kek_not_found(tenant_id: &str) -> Error {
    Error::KekNotFound {
        tenant_id: tenant_id.to_owned(),
        key_version: None,
    }
}

/// The refusal of a tenant without a signing key of the algorithm.
fn signing_key_not_found(tenant_id: &str, algorithm: SignatureAlgorithm) -> Error {
    Error::SigningKeyNotFound {
        tenant_id: tenant_id.to_owned(),
        algorithm,
    }
}

/// The refusal of a tenant without a MAC key for the purpose.
fn mac_key_not_found(tenant_id: &str, purpose: &KeyLabel) -> Error {
    Error::MacKeyNotFound {
        tenant_id: tenant_id.to_owned(),
        purpose: purpose.as_str().to_owned(),
    }
}

impl<S> SigningService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn sign(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        message: &[u8],
    ) -> Result<Signature, Error> {
        under_one_token!(self, session, tenant_id, "sign", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            if !self.managed_keys {
                self.ensure_named(
                    session,
                    token,
                    &name,
                    json!({ "type": transit_key_type(algorithm) }),
                )
                .await?;
            }
            let path = format!("/sign/{name}");
            let body = with_input(signing_parameters(algorithm), message);
            match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => signature_of(algorithm, &answer).map_err(unread("POST", &path)),
                Err(error) => Err(self
                    .explain_use(
                        session,
                        token,
                        tenant_id,
                        &name,
                        "sign",
                        None,
                        signing_key_not_found(tenant_id, algorithm),
                        error,
                    )
                    .await),
            }
        })
    }

    async fn sign_with_version(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        key_version: NonZeroU32,
        message: &[u8],
    ) -> Result<Signature, Error> {
        under_one_token!(self, session, tenant_id, "sign", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            let path = format!("/sign/{name}");
            let mut body = with_input(signing_parameters(algorithm), message);
            if let Some(object) = body.as_object_mut() {
                object.insert("key_version".to_owned(), json!(key_version.get()));
            }
            let answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_use(
                            session,
                            token,
                            tenant_id,
                            &name,
                            "sign",
                            Some(Asked::Signs(key_version.get())),
                            signing_key_not_found(tenant_id, algorithm),
                            error,
                        )
                        .await);
                }
            };
            let signature = signature_of(algorithm, &answer).map_err(unread("POST", &path))?;
            if signature.key_version() == key_version.get() {
                Ok(signature)
            } else {
                Err(Error::Malformed(format!(
                    "vault signed with v{}, v{key_version} was asked",
                    signature.key_version()
                )))
            }
        })
    }

    async fn verify(
        &self,
        session: &S,
        tenant_id: &str,
        message: &[u8],
        signature: &Signature,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "verify", |token| async {
            let algorithm = signature.algorithm();
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            let path = format!("/verify/{name}");
            let mut body = with_input(signing_parameters(algorithm), message);
            if let Some(object) = body.as_object_mut() {
                object.insert(
                    "signature".to_owned(),
                    Value::String(format!(
                        "vault:v{}:{}",
                        signature.key_version(),
                        BASE64_URL.encode(signature.as_bytes())
                    )),
                );
            }
            let answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_use(
                            session,
                            token,
                            tenant_id,
                            &name,
                            "verify",
                            Some(Asked::Serves(signature.key_version())),
                            signing_key_not_found(tenant_id, algorithm),
                            error,
                        )
                        .await);
                }
            };
            match answer
                .get("data")
                .and_then(|data| data.get("valid"))
                .and_then(Value::as_bool)
            {
                Some(true) => Ok(()),
                Some(false) => Err(Error::InvalidSignature),
                None => Err(Error::Malformed(
                    "vault answered without `data.valid`".into(),
                )),
            }
        })
    }
}

/// Custody of the signing keys on the mount: `{tenant}.sign.{algorithm}`,
/// made of the algorithm's Transit type, never derived.
impl<S> SigningKeyCustody<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn create_signing_key(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        options: &KeyOptions,
    ) -> Result<u32, Error> {
        under_one_token!(self, session, tenant_id, "create", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            let key_type = transit_key_type(algorithm);
            self.create_named(
                session,
                token,
                tenant_id,
                &name,
                key_type,
                false,
                options.auto_rotate_period,
                json!({ "type": key_type }),
            )
            .await
        })
    }

    async fn rotate_signing_key(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<u32, Error> {
        under_one_token!(self, session, tenant_id, "rotate", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            self.rotate_named(
                session,
                token,
                tenant_id,
                &name,
                signing_key_not_found(tenant_id, algorithm),
            )
            .await
        })
    }

    async fn retire_signing_versions_before(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        version: u32,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "retire", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            self.retire_named(
                session,
                token,
                tenant_id,
                &name,
                version,
                signing_key_not_found(tenant_id, algorithm),
            )
            .await
        })
    }

    async fn delete_signing_key(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "delete", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            self.delete_named(session, token, &name).await
        })
    }
}

/// The public keys from `GET keys/{name}`: the versions the key serves,
/// read into the model's form. Never makes a key.
impl<S> PublicKeyService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn public_keys(
        &self,
        session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<PublicKeyring, Error> {
        under_one_token!(self, session, tenant_id, "read", |token| async {
            let name = Self::signing_key_name(tenant_id, algorithm)?;
            let answer = self
                .read_named(session, token, &name)
                .await?
                .ok_or_else(|| Error::SigningKeyNotFound {
                    tenant_id: tenant_id.to_owned(),
                    algorithm,
                })?;
            public_keyring(algorithm, &answer)
        })
    }
}

impl<S> MacService<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn mac(
        &self,
        session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        message: &[u8],
    ) -> Result<Mac, Error> {
        under_one_token!(self, session, tenant_id, "hmac", |token| async {
            let name = Self::mac_key_name(tenant_id, purpose)?;
            if !self.managed_keys {
                self.ensure_named(session, token, &name, mac_key_body())
                    .await?;
            }
            let path = format!("/hmac/{name}");
            let body = with_input(json!({ "algorithm": "sha2-256" }), message);
            let answer = match self
                .transit(session, token, "POST", &path, Some(body))
                .await
            {
                Ok(answer) => answer,
                Err(error) => {
                    return Err(self
                        .explain_use(
                            session,
                            token,
                            tenant_id,
                            &name,
                            "hmac",
                            None,
                            mac_key_not_found(tenant_id, purpose),
                            error,
                        )
                        .await);
                }
            };
            let read = || {
                let (key_version, payload) = versioned(text_field(&answer, "hmac")?, "hmac")?;
                let bytes = BASE64.decode(payload).map_err(|error| {
                    Error::Malformed(format!("vault's hmac is not base64: {error}"))
                })?;
                Ok(Mac::new(key_version, bytes))
            };
            read().map_err(unread("POST", &path))
        })
    }
}

/// What a MAC key is made with: HMAC over thirty-two bytes.
fn mac_key_body() -> Value {
    json!({ "type": "hmac", "key_size": 32 })
}

/// Custody of the MAC keys on the mount: `{tenant}.mac.{purpose}`, of type
/// `hmac`, never derived.
impl<S> MacKeyCustody<S> for VaultTransitService
where
    S: Session + HttpAccess + Sync,
    S::Client: VaultTransport,
{
    async fn create_mac_key(
        &self,
        session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        options: &KeyOptions,
    ) -> Result<u32, Error> {
        under_one_token!(self, session, tenant_id, "create", |token| async {
            let name = Self::mac_key_name(tenant_id, purpose)?;
            self.create_named(
                session,
                token,
                tenant_id,
                &name,
                "hmac",
                false,
                options.auto_rotate_period,
                mac_key_body(),
            )
            .await
        })
    }

    async fn rotate_mac_key(
        &self,
        session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
    ) -> Result<u32, Error> {
        under_one_token!(self, session, tenant_id, "rotate", |token| async {
            let name = Self::mac_key_name(tenant_id, purpose)?;
            self.rotate_named(
                session,
                token,
                tenant_id,
                &name,
                mac_key_not_found(tenant_id, purpose),
            )
            .await
        })
    }

    async fn retire_mac_versions_before(
        &self,
        session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        version: u32,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "retire", |token| async {
            let name = Self::mac_key_name(tenant_id, purpose)?;
            self.retire_named(
                session,
                token,
                tenant_id,
                &name,
                version,
                mac_key_not_found(tenant_id, purpose),
            )
            .await
        })
    }

    async fn delete_mac_key(
        &self,
        session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
    ) -> Result<(), Error> {
        under_one_token!(self, session, tenant_id, "delete", |token| async {
            let name = Self::mac_key_name(tenant_id, purpose)?;
            self.delete_named(session, token, &name).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tenant_id_becomes_a_path_segment() {
        assert_eq!(VaultTransitService::key_name("tenant-1"), "tenant-1");
        assert_eq!(VaultTransitService::key_name("a/b c"), "a%2Fb%20c");
        assert_eq!(VaultTransitService::key_name("x.y_z~"), "x.y_z~");
        for leaving in ["", ".", "..", "a/b", "/", "x/../y"] {
            assert!(
                matches!(
                    VaultTransitService::routable(leaving),
                    Err(Error::Malformed(_))
                ),
                "{leaving:?}"
            );
        }
        for routed in ["tenant-1", "x.y_z~", "...", ".hidden", "a..b", "é"] {
            assert!(VaultTransitService::routable(routed).is_ok(), "{routed:?}");
        }
    }

    #[test]
    fn a_trailing_slash_in_the_address_is_dropped() {
        let service = VaultTransitService::new("http://vault:8200/", "t");
        assert_eq!(service.credential.addr(), "http://vault:8200");
    }

    #[test]
    fn a_dotted_name_takes_only_a_plain_tenant_id() {
        let label = KeyLabel::new("draft-etag").unwrap();
        assert_eq!(
            VaultTransitService::signing_key_name("tenant-1", SignatureAlgorithm::Ed25519).unwrap(),
            "tenant-1.sign.ed25519"
        );
        assert_eq!(
            VaultTransitService::mac_key_name("tenant_1", &label).unwrap(),
            "tenant_1.mac.draft-etag"
        );
        for bad in ["a/b", "a.b", "", "a b"] {
            assert!(
                matches!(
                    VaultTransitService::signing_key_name(bad, SignatureAlgorithm::Ed25519),
                    Err(Error::Malformed(_))
                ),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_versioned_text_is_its_version_and_payload() {
        assert_eq!(
            versioned("vault:v12:abc", "signature").unwrap(),
            (12, "abc".to_owned())
        );
        for bad in ["v1:abc", "vault:vx:abc", "vault:v1", ""] {
            assert!(
                matches!(versioned(bad, "hmac"), Err(Error::Malformed(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_key_serves_the_versions_between_the_retired_and_the_latest() {
        let key = json!({ "data": { "latest_version": 3, "min_decryption_version": 2 } });
        assert!(!serves(&key, 1));
        assert!(serves(&key, 2));
        assert!(serves(&key, 3));
        assert!(!serves(&key, 4));
    }

    #[test]
    fn a_key_signs_from_the_higher_of_its_two_floors_to_the_latest() {
        let no_floor = json!({ "data": { "latest_version": 3, "min_decryption_version": 2, "min_encryption_version": 0 } });
        assert!(!signs(&no_floor, 1));
        assert!(signs(&no_floor, 2));
        assert!(signs(&no_floor, 3));
        assert!(!signs(&no_floor, 4));
        let absent = json!({ "data": { "latest_version": 3, "min_decryption_version": 1 } });
        assert!(signs(&absent, 1));
        let raised = json!({ "data": { "latest_version": 3, "min_decryption_version": 1, "min_encryption_version": 3 } });
        assert!(!signs(&raised, 2));
        assert!(signs(&raised, 3));
        // Verifies, no longer signs.
        assert!(serves(&raised, 2));
    }

    #[test]
    fn a_transit_path_names_its_key_in_each_of_its_shapes() {
        assert_eq!(key_name_in("/datakey/plaintext/k-1"), Some("k-1"));
        assert_eq!(key_name_in("/keys/k-1"), Some("k-1"));
        assert_eq!(key_name_in("/keys/k-1/config"), Some("k-1"));
        assert_eq!(key_name_in("/keys/k-1/rotate"), Some("k-1"));
        assert_eq!(key_name_in("/decrypt/k-1"), Some("k-1"));
        assert_eq!(key_name_in("/sign/t.sign.ed25519"), Some("t.sign.ed25519"));
        assert_eq!(key_name_in("/datakey"), None);
        assert_eq!(key_name_in("/keys/"), None);
    }

    /// Vault's own words, as it answers a quota and a route it has no
    /// handler for (seedwork ADR-0039's table, measured): the key's name,
    /// its tenant's, is written over wherever it stands whole.
    #[test]
    fn vault_s_words_name_no_key() {
        const TENANT: &str = "0190a01a-7e5b-7d80-a000-00000000e001";
        let path = format!("/datakey/plaintext/{TENANT}");
        let quota = format!(
            "request path \"transit-bus/datakey/plaintext/{TENANT}\": rate limit quota exceeded"
        );
        assert_eq!(
            without_key_name(&quota, &path),
            "request path \"transit-bus/datakey/plaintext/<key>\": rate limit quota exceeded"
        );
        let route = format!("no handler for route \"transit/keys/{TENANT}\"");
        assert_eq!(
            without_key_name(&route, &format!("/keys/{TENANT}")),
            "no handler for route \"transit/keys/<key>\""
        );
        // A short name never cuts into a word it is part of.
        assert_eq!(
            without_key_name("the transit key \"t\" has no version 2", "/decrypt/t"),
            "the transit key \"<key>\" has no version 2"
        );
        assert_eq!(without_key_name("no key", "/datakey"), "no key");
    }

    #[test]
    fn vault_s_errors_are_joined() {
        assert_eq!(
            errors_of(Some(&json!({ "errors": ["one", "two"] }))),
            "one; two"
        );
        assert_eq!(errors_of(None), "");
    }

    /// The plaintext's text in the answer is wiped once read, whether it
    /// decodes or not: the key's one copy here is the `Key`'s.
    #[test]
    fn the_plaintext_s_text_is_wiped_once_read() {
        let mut answer = json!({ "data": { "plaintext": BASE64.encode([7u8; 32]) } });
        let key = plaintext_of(&mut answer).unwrap();
        assert_eq!(key.as_bytes(), [7u8; 32]);
        assert_eq!(answer["data"]["plaintext"], json!(""));
        let mut garbled = json!({ "data": { "plaintext": "not base64!" } });
        assert!(matches!(
            plaintext_of(&mut garbled),
            Err(Error::Malformed(_))
        ));
        assert_eq!(garbled["data"]["plaintext"], json!(""));
    }
}
