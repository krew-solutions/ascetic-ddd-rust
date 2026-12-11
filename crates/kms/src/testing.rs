//! Keys in memory, for the tests of what consumes the signing and MAC
//! ports: the adapter over them is exercised as it is in production, with
//! the network behind the port and nothing else replaced.
//!
//! The keys are the model's — a [`SigningKey`] per tenant, algorithm and
//! version, registered from a seed so that a test's signatures are the
//! same from run to run, or made from the operating system's randomness on
//! first signing, as Vault would; a [`MacKey`] per tenant, purpose and
//! version, made on first use. Built [`managed_keys`](InMemoryKeys::managed_keys),
//! nothing is made on first use, as with an adapter whose keys are made by
//! custody. The keys' custody is served as the adapters serve it
//! ([`SigningKeyCustody`], [`MacKeyCustody`]): made, rotated, retired and
//! deleted through the ports, with their rules (ADR-0020); a version once
//! used is never numbered again. The KEK is not held here: the stage's and
//! the custody's tests of the KEK run on the PostgreSQL adapter (ADR-0017).
//! Nothing persists past the process.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::sync::{Mutex, PoisonError};

use ascetic_ddd_session::Session;

use crate::domain::{
    KeyLabel, Mac, MacKey, PublicKeyring, Signature, SignatureAlgorithm, SigningKey,
};
use crate::error::Error;
use crate::port::{
    KeyFacts, KeyFactsService, KeyForm, KeyKind, KeyOptions, KmsFacts, MacKeyCustody, MacService,
    Material, PublicKeyService, SigningKeyCustody, SigningService,
};

/// Signing keyrings by tenant and algorithm: the versions that serve, by
/// version, and the next version a rotation makes.
type SigningRings = Mutex<HashMap<(String, SignatureAlgorithm), SigningRing>>;

/// One tenant's key: the versions that serve, by version, and the last
/// version made — the next rotation makes the one after it, so a version
/// retired is never numbered again.
struct Ring<K> {
    versions: BTreeMap<u32, K>,
    made: u32,
}

impl<K> Default for Ring<K> {
    fn default() -> Self {
        Ring {
            versions: BTreeMap::new(),
            made: 0,
        }
    }
}

impl<K> Ring<K> {
    /// The key of a version, if that version serves.
    fn version(&self, version: u32) -> Result<&K, Error> {
        self.versions
            .get(&version)
            .ok_or(Error::NoKeyOfVersion(version))
    }

    /// The latest version's key.
    fn latest(&self) -> Result<&K, Error> {
        self.versions
            .last_key_value()
            .map(|(_, key)| key)
            .ok_or(Error::NoKeyOfVersion(self.made))
    }

    /// The next version, made by `make`; answers it.
    fn push(&mut self, make: impl FnOnce(u32) -> Result<K, Error>) -> Result<u32, Error> {
        let version = self.made.saturating_add(1);
        self.versions.insert(version, make(version)?);
        self.made = version;
        Ok(version)
    }

    /// Retires the versions below `version`: above the latest is
    /// [`Error::NoKeyOfVersion`] and nothing goes; at or below the oldest
    /// kept, nothing goes either. The latest always stays.
    fn retire_before(&mut self, version: u32) -> Result<(), Error> {
        if version > self.made {
            return Err(Error::NoKeyOfVersion(version));
        }
        self.versions.retain(|kept, _| *kept >= version);
        Ok(())
    }
}

/// One tenant's key of one algorithm.
type SigningRing = Ring<SigningKey>;

/// MAC keyrings by tenant and purpose.
type MacRings = Mutex<HashMap<(String, String), Ring<MacKey>>>;

/// The tenants' keys: signing keys by tenant and algorithm, MAC keys by
/// tenant and purpose, each a keyring whose versions count from one.
#[derive(Default)]
pub struct InMemoryKeys {
    signing: SigningRings,
    mac: MacRings,
    managed: bool,
    /// What a test plants as the KMS's word on a key (ADR-0049), by the
    /// key: the kind's name and the tenant.
    planted: Mutex<HashMap<(String, String), KmsFacts>>,
    /// The form a test plants under a key's name in place of the one its
    /// kind asks (ADR-0050), by the key.
    forms: Mutex<HashMap<(String, String), KeyForm>>,
    admits_imported_keys: bool,
}

/// The form this adapter holds a key of `kind` to: the algorithm's name for
/// a signing key, `hmac` for a MAC key, neither derived.
fn form_asked(kind: KeyKind<'_>) -> Option<KeyForm> {
    match kind {
        KeyKind::Signing(algorithm) => Some(KeyForm::new(algorithm.as_str(), false)),
        KeyKind::Mac(_) => Some(KeyForm::new("hmac", false)),
        _ => None,
    }
}

/// A key's name in the planted facts: its kind and purpose.
fn planted_name(kind: KeyKind<'_>) -> Option<String> {
    match kind {
        KeyKind::Signing(algorithm) => Some(format!("sign.{}", algorithm.as_str())),
        KeyKind::Mac(purpose) => Some(format!("mac.{}", purpose.as_str())),
        _ => None,
    }
}

impl std::fmt::Debug for InMemoryKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InMemoryKeys")
    }
}

impl InMemoryKeys {
    /// No keys yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The same keys making none on first use: `sign` and `mac` for a
    /// tenant without a key are [`Error::SigningKeyNotFound`] and
    /// [`Error::MacKeyNotFound`], as with an adapter built `managed_keys()`;
    /// the keys are made through custody, or registered.
    #[must_use]
    pub fn managed_keys(self) -> Self {
        InMemoryKeys {
            managed: true,
            ..self
        }
    }

    /// The same keys adopting, as custody, a key planted imported (ADR-0049),
    /// as an adapter built `admit_imported_keys()` does.
    #[must_use]
    pub fn admit_imported_keys(self) -> Self {
        InMemoryKeys {
            admits_imported_keys: true,
            ..self
        }
    }

    /// Plants `facts` as what the KMS says of the tenant's key of `kind`
    /// (ADR-0049), the key made if it is not there, as a key planted in a
    /// KMS is: [`KeyFactsService::key_facts`] answers them as
    /// [`Material::Kms`], and custody refuses to adopt the key as the Vault
    /// adapter does. A test's stand-in for a key made exportable, imported
    /// or restored, and for a fact that changes under a host that reads it
    /// again. A KEK is not this adapter's: planting one does nothing.
    pub fn plant_facts(&self, tenant_id: &str, kind: KeyKind<'_>, facts: KmsFacts) {
        let Some(name) = planted_name(kind) else {
            return;
        };
        match kind {
            KeyKind::Signing(algorithm) => {
                let mut keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
                let ring = keys.entry((tenant_id.to_owned(), algorithm)).or_default();
                if ring.versions.is_empty() {
                    let _ =
                        ring.push(|version| SigningKey::generate(tenant_id, algorithm, version));
                }
            }
            KeyKind::Mac(purpose) => {
                let mut keys = self.mac.lock().unwrap_or_else(PoisonError::into_inner);
                let ring = keys
                    .entry((tenant_id.to_owned(), purpose.as_str().to_owned()))
                    .or_default();
                if ring.versions.is_empty() {
                    let _ = ring.push(|version| MacKey::generate(tenant_id, purpose, version));
                }
            }
            _ => {}
        }
        self.planted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((tenant_id.to_owned(), name), facts);
    }

    /// Plants `found` as the form the KMS holds under the tenant's key of
    /// `kind` (ADR-0050), the key made if it is not there: the facts' read
    /// and custody's adoption then answer [`Error::Conflict`] with it and
    /// the material planted, as the Vault adapter does for a key replaced
    /// under its name by another type. A KEK is not this adapter's.
    pub fn plant_another_form(&self, tenant_id: &str, kind: KeyKind<'_>, found: KeyForm) {
        let Some(name) = planted_name(kind) else {
            return;
        };
        let facts = self
            .planted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(tenant_id.to_owned(), name.clone()))
            .copied()
            .unwrap_or_else(KmsFacts::made_here);
        self.plant_facts(tenant_id, kind, facts);
        self.forms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((tenant_id.to_owned(), name), found);
    }

    /// The key held to its kind's form (ADR-0050): a form planted in its
    /// place is [`Error::Conflict`] carrying the material planted.
    fn held_to_form(&self, tenant_id: &str, kind: KeyKind<'_>) -> Result<(), Error> {
        let (Some(name), Some(asked)) = (planted_name(kind), form_asked(kind)) else {
            return Ok(());
        };
        let key = (tenant_id.to_owned(), name);
        let Some(found) = self
            .forms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .cloned()
        else {
            return Ok(());
        };
        let material = self
            .planted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .copied()
            .map_or(Material::Process, Material::Kms);
        Err(Error::conflict(tenant_id, found, asked, Some(material)))
    }

    /// Custody's adoption of a key planted (ADR-0049, ADR-0050): refused, as
    /// the Vault adapter refuses it, when its form is another — the form
    /// first — or its material is or was outside.
    fn adoptable(&self, tenant_id: &str, kind: KeyKind<'_>) -> Result<(), Error> {
        self.held_to_form(tenant_id, kind)?;
        let facts = planted_name(kind).and_then(|name| {
            self.planted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&(tenant_id.to_owned(), name))
                .copied()
        });
        match facts {
            Some(facts)
                if facts.extractable()
                    || facts.restored
                    || (facts.imported && !self.admits_imported_keys) =>
            {
                Err(Error::NotAdoptable {
                    tenant_id: tenant_id.to_owned(),
                    facts,
                })
            }
            _ => Ok(()),
        }
    }

    /// Registers the next version of the tenant's Ed25519 key, derived from
    /// `seed`; answers the version (one for the first).
    pub fn register(&self, tenant_id: &str, seed: &[u8; 32]) -> u32 {
        self.push(tenant_id, SignatureAlgorithm::Ed25519, |version| {
            SigningKey::from_seed(tenant_id, SignatureAlgorithm::Ed25519, version, seed)
        })
        .unwrap_or_else(|_| unreachable!("any seed is an Ed25519 key"))
    }

    /// The next version of the tenant's keyring of `algorithm`, made by
    /// `make` for that version.
    fn push(
        &self,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        make: impl FnOnce(u32) -> Result<SigningKey, Error>,
    ) -> Result<u32, Error> {
        let mut keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
        keys.entry((tenant_id.to_owned(), algorithm))
            .or_default()
            .push(make)
    }

    /// What `f` answers of the tenant's keyring of `algorithm`, without
    /// making one.
    fn with_ring<T>(
        &self,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        f: impl FnOnce(&SigningRing) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys
            .get(&(tenant_id.to_owned(), algorithm))
            .filter(|ring| !ring.versions.is_empty())
            .ok_or_else(|| signing_key_not_found(tenant_id, algorithm))?;
        f(ring)
    }

    /// What `f` makes of the tenant's keyring of `algorithm` that has a
    /// key, without making one.
    fn with_ring_mut<T>(
        &self,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        f: impl FnOnce(&mut SigningRing) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys
            .get_mut(&(tenant_id.to_owned(), algorithm))
            .filter(|ring| !ring.versions.is_empty())
            .ok_or_else(|| signing_key_not_found(tenant_id, algorithm))?;
        f(ring)
    }

    /// What `f` makes of the tenant's MAC keyring for `purpose` that has a
    /// key, without making one.
    fn with_mac_ring_mut<T>(
        &self,
        tenant_id: &str,
        purpose: &KeyLabel,
        f: impl FnOnce(&mut Ring<MacKey>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut keys = self.mac.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys
            .get_mut(&(tenant_id.to_owned(), purpose.as_str().to_owned()))
            .filter(|ring| !ring.versions.is_empty())
            .ok_or_else(|| mac_key_not_found(tenant_id, purpose))?;
        f(ring)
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

/// A rotation period, which nothing here could keep.
fn no_scheduler(options: &KeyOptions) -> Result<(), Error> {
    match options.auto_rotate_period {
        Some(_) => Err(Error::Unsupported(
            "automatic rotation: the in-memory keys rotate on request only",
        )),
        None => Ok(()),
    }
}

impl<S: Session> SigningService<S> for InMemoryKeys {
    async fn sign(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        message: &[u8],
    ) -> Result<Signature, Error> {
        if self.managed {
            return self.with_ring(tenant_id, algorithm, |ring| ring.latest()?.sign(message));
        }
        let mut keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys.entry((tenant_id.to_owned(), algorithm)).or_default();
        if ring.versions.is_empty() {
            ring.push(|version| SigningKey::generate(tenant_id, algorithm, version))?;
        }
        ring.latest()?.sign(message)
    }

    async fn sign_with_version(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        key_version: NonZeroU32,
        message: &[u8],
    ) -> Result<Signature, Error> {
        self.with_ring(tenant_id, algorithm, |ring| {
            ring.version(key_version.get())?.sign(message)
        })
    }

    async fn verify(
        &self,
        _session: &S,
        tenant_id: &str,
        message: &[u8],
        signature: &Signature,
    ) -> Result<(), Error> {
        self.with_ring(tenant_id, signature.algorithm(), |ring| {
            ring.version(signature.key_version())?
                .public()
                .verify(message, signature)
        })
    }
}

impl<S: Session> SigningKeyCustody<S> for InMemoryKeys {
    async fn create_signing_key(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        options: &KeyOptions,
    ) -> Result<u32, Error> {
        no_scheduler(options)?;
        self.adoptable(tenant_id, KeyKind::Signing(algorithm))?;
        let mut keys = self.signing.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys.entry((tenant_id.to_owned(), algorithm)).or_default();
        if ring.versions.is_empty() {
            ring.push(|version| SigningKey::generate(tenant_id, algorithm, version))
        } else {
            Ok(ring.made)
        }
    }

    async fn rotate_signing_key(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<u32, Error> {
        self.with_ring_mut(tenant_id, algorithm, |ring| {
            ring.push(|version| SigningKey::generate(tenant_id, algorithm, version))
        })
    }

    async fn retire_signing_versions_before(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
        version: u32,
    ) -> Result<(), Error> {
        self.with_ring_mut(tenant_id, algorithm, |ring| ring.retire_before(version))
    }

    async fn delete_signing_key(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<(), Error> {
        self.signing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(tenant_id.to_owned(), algorithm));
        Ok(())
    }
}

impl<S: Session> KeyFactsService<S> for InMemoryKeys {
    async fn key_facts(
        &self,
        _session: &S,
        tenant_id: &str,
        kind: KeyKind<'_>,
    ) -> Result<KeyFacts, Error> {
        let latest = match kind {
            KeyKind::Signing(algorithm) => self
                .signing
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&(tenant_id.to_owned(), algorithm))
                .filter(|ring| !ring.versions.is_empty())
                .map(|ring| ring.made)
                .ok_or_else(|| Error::SigningKeyNotFound {
                    tenant_id: tenant_id.to_owned(),
                    algorithm,
                })?,
            KeyKind::Mac(purpose) => self
                .mac
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&(tenant_id.to_owned(), purpose.as_str().to_owned()))
                .filter(|ring| !ring.versions.is_empty())
                .map(|ring| ring.made)
                .ok_or_else(|| Error::MacKeyNotFound {
                    tenant_id: tenant_id.to_owned(),
                    purpose: purpose.as_str().to_owned(),
                })?,
            _ => return Err(Error::Unsupported("a KEK's facts in memory")),
        };
        self.held_to_form(tenant_id, kind)?;
        let planted = planted_name(kind).and_then(|name| {
            self.planted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&(tenant_id.to_owned(), name))
                .copied()
        });
        Ok(KeyFacts {
            latest_version: latest,
            material: planted.map_or(Material::Process, Material::Kms),
        })
    }
}

impl<S: Session> PublicKeyService<S> for InMemoryKeys {
    async fn public_keys(
        &self,
        _session: &S,
        tenant_id: &str,
        algorithm: SignatureAlgorithm,
    ) -> Result<PublicKeyring, Error> {
        self.with_ring(tenant_id, algorithm, |ring| {
            PublicKeyring::new(
                algorithm,
                ring.versions
                    .iter()
                    .map(|(version, key)| (*version, key.public().clone())),
            )
        })
    }
}

impl<S: Session> MacService<S> for InMemoryKeys {
    async fn mac(
        &self,
        _session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        message: &[u8],
    ) -> Result<Mac, Error> {
        if self.managed {
            return self.with_mac_ring_mut(tenant_id, purpose, |ring| ring.latest()?.mac(message));
        }
        let mut keys = self.mac.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys
            .entry((tenant_id.to_owned(), purpose.as_str().to_owned()))
            .or_default();
        if ring.versions.is_empty() {
            ring.push(|version| MacKey::generate(tenant_id, purpose, version))?;
        }
        ring.latest()?.mac(message)
    }
}

impl<S: Session> MacKeyCustody<S> for InMemoryKeys {
    async fn create_mac_key(
        &self,
        _session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        options: &KeyOptions,
    ) -> Result<u32, Error> {
        no_scheduler(options)?;
        self.adoptable(tenant_id, KeyKind::Mac(purpose))?;
        let mut keys = self.mac.lock().unwrap_or_else(PoisonError::into_inner);
        let ring = keys
            .entry((tenant_id.to_owned(), purpose.as_str().to_owned()))
            .or_default();
        if ring.versions.is_empty() {
            ring.push(|version| MacKey::generate(tenant_id, purpose, version))
        } else {
            Ok(ring.made)
        }
    }

    async fn rotate_mac_key(
        &self,
        _session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
    ) -> Result<u32, Error> {
        self.with_mac_ring_mut(tenant_id, purpose, |ring| {
            ring.push(|version| MacKey::generate(tenant_id, purpose, version))
        })
    }

    async fn retire_mac_versions_before(
        &self,
        _session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
        version: u32,
    ) -> Result<(), Error> {
        self.with_mac_ring_mut(tenant_id, purpose, |ring| ring.retire_before(version))
    }

    async fn delete_mac_key(
        &self,
        _session: &S,
        tenant_id: &str,
        purpose: &KeyLabel,
    ) -> Result<(), Error> {
        self.mac
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(tenant_id.to_owned(), purpose.as_str().to_owned()));
        Ok(())
    }
}
