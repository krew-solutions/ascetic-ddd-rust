//! What can go wrong with keys.

use std::fmt;
#[cfg(feature = "vault")]
use std::time::Duration;

use ascetic_ddd_session::SessionError;

use crate::domain::SignatureAlgorithm;
use crate::port::{KeyForm, KmsFacts, Material};

/// An error of a transport this crate does not know the inside of, boxed.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Errors of key management.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The tenant has no key-encryption key, or none of that version.
    KekNotFound {
        /// The tenant asked for.
        tenant_id: String,
        /// The version asked for; `None` when any would do.
        key_version: Option<u32>,
    },
    /// The ciphertext did not open: the wrong key, another tenant's, or bytes
    /// changed since it was sealed. Authenticated encryption tells no more
    /// than that, by design.
    Decrypt,
    /// The ciphertext was sealed under another version of the key than the
    /// one asked to open it.
    WrongKeyVersion {
        /// The version of the key that was asked.
        expected: u32,
        /// The version the ciphertext names.
        found: u32,
    },
    /// A version of the key named — by a ciphertext, a signature, a request
    /// to sign with it, or a retirement's bound — that the holder does not
    /// have, or no longer serves for that operation: a keyring without that
    /// version, a version an operator retired, a version below the one the
    /// key signs from (Transit's `min_encryption_version`), which may still
    /// verify; a retirement's bound above the latest version.
    NoKeyOfVersion(u32),
    /// The tenant has no signing key of the algorithm.
    SigningKeyNotFound {
        /// The tenant asked for.
        tenant_id: String,
        /// The algorithm asked for.
        algorithm: SignatureAlgorithm,
    },
    /// The tenant has no MAC key for the purpose.
    MacKeyNotFound {
        /// The tenant asked for.
        tenant_id: String,
        /// The purpose asked for.
        purpose: String,
    },
    /// The signature is not the key's over these bytes: tampering, another
    /// message, or another key of the same version.
    InvalidSignature,
    /// An algorithm name this crate does not implement, read from storage.
    UnsupportedAlgorithm(String),
    /// Bytes that are not what they were taken for: a ciphertext too short to
    /// carry its version, a nonce and a tag; a key of the wrong length for
    /// its algorithm; a version that is not a count.
    Malformed(String),
    /// The key under the name is of another form than the one asked for —
    /// another type, derived where a plain one was asked, or the reverse —
    /// and a form is fixed at creation (ADR-0020, ADR-0050). It carries what
    /// the read found, the material included, so that a host judges the
    /// material as it judges [`Error::NotAdoptable`]'s.
    #[non_exhaustive]
    Conflict {
        /// The tenant whose key it is.
        tenant_id: String,
        /// The form the KMS holds under the name.
        found: KeyForm,
        /// The form asked for.
        asked: KeyForm,
        /// What the KMS said of the key's material; `None` when its read
        /// lacked a flag (a Vault below 1.11).
        material: Option<Material>,
    },
    /// The custodian found the key it was to make already there, and its
    /// material is or was outside the KMS: made exportable or backed up in
    /// the clear, restored from a backup, or imported where the service
    /// admits no imported key (ADR-0049). The two flags only go one way, so
    /// such a key is never adopted; a fresh one is made under another name.
    NotAdoptable {
        /// The tenant whose key it is.
        tenant_id: String,
        /// What the KMS told of the key.
        facts: KmsFacts,
    },
    /// The KMS refused the operation under this identity: the policy does
    /// not allow it on this key — wrapping, unwrapping, signing, or a
    /// custody operation the identity does not hold — or the derivation
    /// context is not one the policy admits. The key exists, or the
    /// operation refused is its making; no retry under the same identity
    /// and context will mend it.
    Forbidden {
        /// The tenant whose key it is.
        tenant_id: String,
        /// The operation refused.
        operation: &'static str,
    },
    /// An option this adapter cannot execute: it has no scheduler for
    /// automatic rotation, say. Named so that it is refused, not ignored.
    Unsupported(&'static str),
    /// The operating system gave no randomness.
    Entropy(getrandom::Error),
    /// The session could not be opened or closed.
    Session(SessionError),
    /// The database refused a statement.
    #[cfg(feature = "pg")]
    Database(tokio_postgres::Error),
    /// The tables could not be migrated (ADR-0029).
    #[cfg(feature = "pg")]
    Migration(ascetic_ddd_migration::MigrationError),
    /// Vault could not be reached, or its answer could not be read.
    #[cfg(feature = "vault")]
    Transport(BoxError),
    /// Vault answered, and refused.
    #[cfg(feature = "vault")]
    Vault {
        /// The HTTP status.
        status: u16,
        /// The method of the request refused.
        method: &'static str,
        /// The path of the request refused, under the mount.
        path: String,
        /// What Vault said, joined; empty when it said nothing.
        message: String,
    },
    /// The credential holds no token to send: its login failed, is still
    /// in flight past the caller's wait, or the credential was closed
    /// (seedwork ADR-0048). Of the moment: a login that fails now may land
    /// later, and no login failure is a key's or a message's fault.
    #[cfg(feature = "vault")]
    Unauthenticated {
        /// Why there is no token.
        failure: LoginFailure,
        /// When a login may be tried again, if the credential knows.
        retry_after: Option<Duration>,
    },
}

/// An error with no tenant in it ([`Error::fault`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Fault {
    /// The KMS answered with this status.
    Status(u16),
    /// The KMS's policy refused the context.
    Forbidden,
    /// The KMS could not be reached.
    Transport,
    /// No session within the bound.
    Session,
    /// No token: the credential's login failed or is in flight.
    Unauthenticated,
    /// Anything else.
    Other,
}

/// Why a credential holds no token (seedwork ADR-0048). Read by its status
/// and its kind, never by the KMS's words, which a login's answer may echo
/// a proof into.
#[cfg(feature = "vault")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LoginFailure {
    /// The KMS answered the login with a `4xx` (other than `412` and
    /// `429`) to a proof that was fresh by the process's clock: the role,
    /// the binding or the proof is not admitted.
    #[non_exhaustive]
    Refused {
        /// The HTTP status.
        status: u16,
    },
    /// The same refusal of a proof whose own expiry, read without
    /// verifying it, is past by the process's clock: the proof was not
    /// renewed where it is delivered — a projected token's mount, a node's
    /// clock — rather than refused for what it says.
    #[non_exhaustive]
    ProofStale {
        /// The HTTP status.
        status: u16,
    },
    /// The KMS answered the login `412`, `429` or `5xx`: not consistent
    /// yet, rate limited, sealed, failing over.
    #[non_exhaustive]
    Unavailable {
        /// The HTTP status.
        status: u16,
    },
    /// The KMS could not be reached.
    Unreachable,
    /// The login ran past its timeout.
    Abandoned,
    /// A login is in flight, and the caller's wait for it ended first.
    Waiting,
    /// The proof could not be read where it is delivered.
    Proof,
    /// The KMS answered the login `2xx` without a token or a lease.
    Malformed,
    /// The lease the KMS granted is shorter than the credential's floor —
    /// a mount's `max_lease_ttl` below the role's TTL: logging in again so
    /// often is refused rather than served.
    #[non_exhaustive]
    LeaseTooShort {
        /// The lease granted, in seconds.
        lease_seconds: u64,
    },
    /// The token the login gave was refused its own `lookup-self`: the
    /// identity lacks the grant every token needs to be told alive from
    /// dead, or the token was revoked at once.
    Unverified,
    /// No runtime would run the login.
    Unspawned,
    /// The credential was closed.
    Closed,
}

#[cfg(feature = "vault")]
impl LoginFailure {
    /// Every outcome [`LoginFailure::outcome`] names, for a reader that
    /// renders each series before the first failure.
    pub const OUTCOMES: &'static [&'static str] = &[
        "refused",
        "proof_stale",
        "unavailable",
        "unreachable",
        "abandoned",
        "waiting",
        "proof",
        "malformed",
        "lease_too_short",
        "unverified",
        "unspawned",
        "closed",
    ];

    /// The failure's name, as a label: one of [`LoginFailure::OUTCOMES`].
    #[must_use]
    pub const fn outcome(self) -> &'static str {
        match self {
            LoginFailure::Refused { .. } => "refused",
            LoginFailure::ProofStale { .. } => "proof_stale",
            LoginFailure::Unavailable { .. } => "unavailable",
            LoginFailure::Unreachable => "unreachable",
            LoginFailure::Abandoned => "abandoned",
            LoginFailure::Waiting => "waiting",
            LoginFailure::Proof => "proof",
            LoginFailure::Malformed => "malformed",
            LoginFailure::LeaseTooShort { .. } => "lease_too_short",
            LoginFailure::Unverified => "unverified",
            LoginFailure::Unspawned => "unspawned",
            LoginFailure::Closed => "closed",
        }
    }

    /// Whether the failure is the identity's own: the KMS refused the
    /// proof or the token it gave, or the proof cannot be read. Not when
    /// the KMS, or the way to it, could not answer, nor when the proof was
    /// merely stale (seedwork ADR-0048).
    #[must_use]
    pub const fn refuses(self) -> bool {
        match self {
            LoginFailure::Refused { .. } | LoginFailure::Proof | LoginFailure::Unverified => true,
            LoginFailure::ProofStale { .. }
            | LoginFailure::Unavailable { .. }
            | LoginFailure::Unreachable
            | LoginFailure::Abandoned
            | LoginFailure::Waiting
            | LoginFailure::Malformed
            | LoginFailure::LeaseTooShort { .. }
            | LoginFailure::Unspawned
            | LoginFailure::Closed => false,
        }
    }
}

#[cfg(feature = "vault")]
impl fmt::Display for LoginFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoginFailure::Refused { status } => write!(f, "the KMS refused the login ({status})"),
            LoginFailure::ProofStale { status } => write!(
                f,
                "the KMS refused a proof already expired by this process's clock ({status})"
            ),
            LoginFailure::Unavailable { status } => {
                write!(f, "the KMS could not serve the login now ({status})")
            }
            LoginFailure::Unreachable => write!(f, "the KMS could not be reached to log in"),
            LoginFailure::Abandoned => write!(f, "the login ran past its timeout"),
            LoginFailure::Waiting => write!(f, "a login is in flight past the caller's wait"),
            LoginFailure::Proof => write!(f, "the proof could not be read"),
            LoginFailure::Malformed => write!(f, "the KMS answered the login without a token"),
            LoginFailure::LeaseTooShort { lease_seconds } => write!(
                f,
                "the KMS granted a lease of {lease_seconds} s, below the credential's floor"
            ),
            LoginFailure::Unverified => write!(
                f,
                "the token the login gave was refused its own lookup-self"
            ),
            LoginFailure::Unspawned => write!(f, "no runtime would run the login"),
            LoginFailure::Closed => write!(f, "the credential is closed"),
        }
    }
}

/// What an [`Error`] means for whoever acts on it (seedwork ADR-0039
/// decision 8): the table is this crate's, total over every variant and
/// the fields that tell them apart, so that no caller matches a
/// `#[non_exhaustive]` enum with a `_` arm that would read a variant added
/// later as anything at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// The key the operation needs is not there — never made, or destroyed
    /// (crypto-shredding): only a key-encryption key not found at any
    /// version, or a signing or MAC key not found. Asking again finds
    /// nothing until the key is made.
    Gone,
    /// The KMS answered and refused this operation for a reason of the
    /// request, the key's version or the identity's policy: asking again
    /// unchanged is refused again. Whether that refusal is the message's
    /// fault or a deployment's is the caller's to say: at sealing a
    /// policy's drift is mended by a deploy, at opening a ciphertext that
    /// does not open never will.
    Refused,
    /// The KMS, or what reaches it, could not answer now: unreachable, rate
    /// limited, sealed, failing over, a connection the pool could not hand
    /// out. Asking again later may succeed.
    Unavailable,
    /// Something the caller cannot attribute: a refusal Vault did not
    /// explain, a route no mount serves, a database's refusal that is not
    /// of the connection, the operating system's randomness. Of the moment
    /// for a retry's purposes; a defect or a misconfiguration for the
    /// operator's.
    Moment,
}

impl Error {
    /// [`Error::Conflict`]: the key under the name is a `found`, a `asked`
    /// was asked, its material as the read told it.
    #[must_use]
    pub fn conflict(
        tenant_id: impl Into<String>,
        found: KeyForm,
        asked: KeyForm,
        material: Option<Material>,
    ) -> Self {
        Error::Conflict {
            tenant_id: tenant_id.into(),
            found,
            asked,
            material,
        }
    }

    /// Whether this is a refusal of the caller's own credentials: a `403`
    /// under a token the KMS refused its own `lookup-self` — expired,
    /// revoked, unknown — or a login the KMS refused (seedwork ADR-0048).
    /// A `403` under a token the KMS says is alive is the policy's, and
    /// reads as [`Error::Forbidden`]; a login that could not be served now
    /// is of the moment, never the identity's.
    #[must_use]
    pub fn unauthorized(&self) -> bool {
        match self {
            #[cfg(feature = "vault")]
            Error::Vault { status, .. } => *status == 403,
            #[cfg(feature = "vault")]
            Error::Unauthenticated { failure, .. } => failure.refuses(),
            #[cfg(feature = "vault")]
            Error::Transport(_) => false,
            #[cfg(feature = "pg")]
            Error::Database(_) | Error::Migration(_) => false,
            Error::KekNotFound { .. }
            | Error::Decrypt
            | Error::WrongKeyVersion { .. }
            | Error::NoKeyOfVersion(_)
            | Error::SigningKeyNotFound { .. }
            | Error::MacKeyNotFound { .. }
            | Error::InvalidSignature
            | Error::UnsupportedAlgorithm(_)
            | Error::Malformed(_)
            | Error::Conflict { .. }
            | Error::NotAdoptable { .. }
            | Error::Forbidden { .. }
            | Error::Unsupported(_)
            | Error::Entropy(_)
            | Error::Session(_) => false,
        }
    }

    /// The error with no tenant in it (ADR-0051 decision 4): what a host
    /// tells causes apart by - this error's own `Debug` carries the tenant's
    /// id.
    #[must_use]
    pub fn fault(&self) -> Fault {
        match self {
            #[cfg(feature = "vault")]
            Self::Vault { status, .. } => Fault::Status(*status),
            Self::Forbidden { .. } => Fault::Forbidden,
            #[cfg(feature = "vault")]
            Self::Transport(_) => Fault::Transport,
            Self::Session(_) => Fault::Session,
            #[cfg(feature = "vault")]
            Self::Unauthenticated { .. } => Fault::Unauthenticated,
            _ => Fault::Other,
        }
    }

    /// What this error means for whoever acts on it.
    #[must_use]
    pub fn class(&self) -> Class {
        match self {
            Error::KekNotFound {
                key_version: None, ..
            }
            | Error::SigningKeyNotFound { .. }
            | Error::MacKeyNotFound { .. } => Class::Gone,
            // A version retired or never made: the message's, not the
            // Tenant's — its other keys still serve.
            Error::KekNotFound {
                key_version: Some(_),
                ..
            }
            | Error::Decrypt
            | Error::WrongKeyVersion { .. }
            | Error::NoKeyOfVersion(_)
            | Error::InvalidSignature
            | Error::UnsupportedAlgorithm(_)
            | Error::Malformed(_)
            | Error::Conflict { .. }
            | Error::NotAdoptable { .. }
            | Error::Forbidden { .. }
            | Error::Unsupported(_) => Class::Refused,
            Error::Entropy(_) => Class::Moment,
            Error::Session(error) => {
                if error.is_transient() {
                    Class::Unavailable
                } else {
                    Class::Moment
                }
            }
            #[cfg(feature = "pg")]
            Error::Database(error) => {
                if ascetic_ddd_session::pg::transient(error) {
                    Class::Unavailable
                } else {
                    Class::Moment
                }
            }
            #[cfg(feature = "pg")]
            Error::Migration(_) => Class::Moment,
            #[cfg(feature = "vault")]
            Error::Transport(_) => Class::Unavailable,
            // 307: a standby that cannot forward, the seconds of an election
            // (a client that follows no redirect - seedwork ADR-0052); 412: a
            // node not yet consistent (Enterprise); 429: a quota; 5xx:
            // sealed, failing over, overloaded. Another 3xx is a proxy's,
            // not a standby's: of the moment.
            #[cfg(feature = "vault")]
            Error::Vault {
                status: 307 | 412 | 429 | 500..=599,
                ..
            } => Class::Unavailable,
            #[cfg(feature = "vault")]
            Error::Vault { .. } => Class::Moment,
            // No token to send, whatever the reason: no key is gone and no
            // request is at fault; a login that fails now may land later
            // (seedwork ADR-0048).
            #[cfg(feature = "vault")]
            Error::Unauthenticated { .. } => Class::Unavailable,
        }
    }
}

/// An error's text names no tenant and no address (seedwork ADR-0046): it
/// reaches logs, stored failures and, through a host, a client's answer. The
/// tenant stays a field, for code that matches on it.
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::KekNotFound {
                key_version: None, ..
            } => write!(f, "the tenant has no key-encryption key"),
            Error::KekNotFound {
                key_version: Some(version),
                ..
            } => write!(
                f,
                "the tenant has no key-encryption key of version {version}"
            ),
            Error::Decrypt => write!(
                f,
                "the ciphertext did not open: wrong key, wrong tenant, or changed bytes"
            ),
            Error::WrongKeyVersion { expected, found } => write!(
                f,
                "the ciphertext was sealed under key version {found}, this key is version {expected}"
            ),
            Error::NoKeyOfVersion(version) => write!(f, "no key of version {version} at hand"),
            Error::SigningKeyNotFound { algorithm, .. } => {
                write!(f, "the tenant has no {algorithm} signing key")
            }
            Error::MacKeyNotFound { purpose, .. } => {
                write!(f, "the tenant has no MAC key for `{purpose}`")
            }
            Error::InvalidSignature => {
                write!(f, "the signature is not the key's over these bytes")
            }
            Error::UnsupportedAlgorithm(name) => write!(f, "unsupported algorithm `{name}`"),
            Error::Conflict { found, asked, .. } => {
                write!(f, "the tenant's key is a {found}, a {asked} was asked")
            }
            Error::NotAdoptable { facts, .. } => {
                let ways: Vec<&str> = [
                    (facts.exportable, "exportable"),
                    (facts.allow_plaintext_backup, "backed up in the clear"),
                    (facts.restored, "restored from a backup"),
                    (facts.imported, "imported"),
                ]
                .into_iter()
                .filter_map(|(fact, word)| fact.then_some(word))
                .collect();
                write!(
                    f,
                    "the tenant's key exists, and its material is or was outside the KMS: {}",
                    ways.join(", ")
                )
            }
            Error::Forbidden { operation, .. } => write!(
                f,
                "the KMS refused {operation} on the tenant's key under this identity or context"
            ),
            Error::Unsupported(what) => write!(f, "unsupported here: {what}"),
            Error::Malformed(what) => write!(f, "malformed: {what}"),
            Error::Entropy(error) => write!(f, "no randomness from the operating system: {error}"),
            Error::Session(error) => write!(f, "session: {error}"),
            #[cfg(feature = "pg")]
            Error::Database(error) => write!(f, "database: {error}"),
            #[cfg(feature = "pg")]
            Error::Migration(error) => write!(f, "{error}"),
            #[cfg(feature = "vault")]
            Error::Transport(error) => write!(f, "vault unreachable: {error}"),
            #[cfg(feature = "vault")]
            // No path: a key's name is its tenant's (seedwork ADR-0042
            // decision 9), and this text reaches logs and stored errors.
            Error::Vault {
                status,
                method,
                message,
                ..
            } => write!(f, "vault: {status} for {method}: {message}"),
            #[cfg(feature = "vault")]
            Error::Unauthenticated { failure, .. } => write!(f, "no KMS token: {failure}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Entropy(error) => Some(error),
            Error::Session(error) => Some(error),
            #[cfg(feature = "pg")]
            Error::Database(error) => Some(error),
            #[cfg(feature = "pg")]
            Error::Migration(error) => Some(error),
            #[cfg(feature = "vault")]
            Error::Transport(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

impl From<SessionError> for Error {
    fn from(error: SessionError) -> Self {
        Error::Session(error)
    }
}

#[cfg(feature = "pg")]
impl From<tokio_postgres::Error> for Error {
    fn from(error: tokio_postgres::Error) -> Self {
        Error::Database(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The variant an error is, by an exhaustive match: a variant added
    /// without a case below fails to compile here first, then fails the
    /// test's count.
    fn variant(error: &Error) -> usize {
        match error {
            Error::KekNotFound { .. } => 0,
            Error::Decrypt => 1,
            Error::WrongKeyVersion { .. } => 2,
            Error::NoKeyOfVersion(_) => 3,
            Error::SigningKeyNotFound { .. } => 4,
            Error::MacKeyNotFound { .. } => 5,
            Error::InvalidSignature => 6,
            Error::UnsupportedAlgorithm(_) => 7,
            Error::Malformed(_) => 8,
            Error::Conflict { .. } => 9,
            Error::NotAdoptable { .. } => 19,
            Error::Forbidden { .. } => 10,
            Error::Unsupported(_) => 11,
            Error::Entropy(_) => 12,
            Error::Session(_) => 13,
            #[cfg(feature = "pg")]
            Error::Database(_) => 14,
            #[cfg(feature = "pg")]
            Error::Migration(_) => 15,
            #[cfg(feature = "vault")]
            Error::Transport(_) => 16,
            #[cfg(feature = "vault")]
            Error::Vault { .. } => 17,
            #[cfg(feature = "vault")]
            Error::Unauthenticated { .. } => 18,
        }
    }

    /// No error's text names its tenant (seedwork ADR-0046). The variants
    /// that wrap another library's error — `Entropy`, `Session`, `Database`,
    /// `Migration`, `Transport` — carry no tenant of this crate's; `Vault`'s
    /// words are written over where Transit answers (`vault::without_key_name`,
    /// tested there and through `vault_mapping`). Every variant with a tenant
    /// field is built here.
    #[test]
    fn no_error_s_text_names_its_tenant() {
        const TENANT: &str = "0190a01a-7e5b-7d80-a000-00000000e001";
        let tenant = || TENANT.to_owned();
        let named: Vec<Error> = vec![
            Error::KekNotFound {
                tenant_id: tenant(),
                key_version: None,
            },
            Error::KekNotFound {
                tenant_id: tenant(),
                key_version: Some(2),
            },
            Error::SigningKeyNotFound {
                tenant_id: tenant(),
                algorithm: SignatureAlgorithm::Ed25519,
            },
            Error::MacKeyNotFound {
                tenant_id: tenant(),
                purpose: "p".to_owned(),
            },
            Error::conflict(
                tenant(),
                KeyForm::new("ed25519", false),
                KeyForm::new("ecdsa-p256", false),
                None,
            ),
            Error::Forbidden {
                tenant_id: tenant(),
                operation: "datakey",
            },
            Error::NotAdoptable {
                tenant_id: tenant(),
                facts: KmsFacts::made_here().with_exportable(true),
            },
        ];
        for error in &named {
            assert!(!error.to_string().contains(TENANT), "{error}");
        }
        let with_a_tenant: std::collections::BTreeSet<usize> = named.iter().map(variant).collect();
        assert_eq!(
            with_a_tenant,
            [0, 4, 5, 9, 10, 19].into_iter().collect(),
            "every variant that carries a tenant is built above"
        );
    }

    #[test]
    fn the_class_of_every_error() {
        let tenant = || "t".to_owned();
        let cases: Vec<(Error, Class)> = vec![
            (
                Error::KekNotFound {
                    tenant_id: tenant(),
                    key_version: None,
                },
                Class::Gone,
            ),
            (
                Error::KekNotFound {
                    tenant_id: tenant(),
                    key_version: Some(2),
                },
                Class::Refused,
            ),
            (
                Error::SigningKeyNotFound {
                    tenant_id: tenant(),
                    algorithm: SignatureAlgorithm::Ed25519,
                },
                Class::Gone,
            ),
            (
                Error::MacKeyNotFound {
                    tenant_id: tenant(),
                    purpose: "p".to_owned(),
                },
                Class::Gone,
            ),
            (Error::Decrypt, Class::Refused),
            (
                Error::WrongKeyVersion {
                    expected: 1,
                    found: 2,
                },
                Class::Refused,
            ),
            (Error::NoKeyOfVersion(1), Class::Refused),
            (Error::InvalidSignature, Class::Refused),
            (Error::UnsupportedAlgorithm("x".to_owned()), Class::Refused),
            (Error::Malformed("x".to_owned()), Class::Refused),
            (
                Error::conflict(
                    tenant(),
                    KeyForm::new("ed25519", false),
                    KeyForm::new("ecdsa-p256", false),
                    None,
                ),
                Class::Refused,
            ),
            (
                Error::Forbidden {
                    tenant_id: tenant(),
                    operation: "datakey",
                },
                Class::Refused,
            ),
            (Error::Unsupported("x"), Class::Refused),
            (
                Error::NotAdoptable {
                    tenant_id: tenant(),
                    facts: KmsFacts::made_here().with_imported(true),
                },
                Class::Refused,
            ),
            (
                Error::Session(SessionError::Acquire("pool".into())),
                Class::Unavailable,
            ),
            (Error::Session(SessionError::Abandoned), Class::Moment),
        ];
        for (error, class) in cases {
            assert_eq!(error.class(), class, "{error:?}");
        }
    }

    #[cfg(feature = "vault")]
    #[test]
    fn the_class_of_vault_s_answers() {
        let vault = |status| Error::Vault {
            status,
            method: "POST",
            path: "/datakey/plaintext/k".to_owned(),
            message: String::new(),
        };
        for (status, class) in [
            (302, Class::Moment),
            (307, Class::Unavailable),
            (308, Class::Moment),
            (400, Class::Moment),
            (403, Class::Moment),
            (404, Class::Moment),
            (412, Class::Unavailable),
            (429, Class::Unavailable),
            (500, Class::Unavailable),
            (503, Class::Unavailable),
            (599, Class::Unavailable),
        ] {
            assert_eq!(vault(status).class(), class, "{status}");
        }
        assert_eq!(Error::Transport("reset".into()).class(), Class::Unavailable);
    }

    /// Every login failure, by an exhaustive match: a failure added without
    /// a case below fails to compile here first.
    #[cfg(feature = "vault")]
    fn failures() -> Vec<LoginFailure> {
        let all = vec![
            LoginFailure::Refused { status: 400 },
            LoginFailure::ProofStale { status: 400 },
            LoginFailure::Unavailable { status: 503 },
            LoginFailure::Unreachable,
            LoginFailure::Abandoned,
            LoginFailure::Waiting,
            LoginFailure::Proof,
            LoginFailure::Malformed,
            LoginFailure::LeaseTooShort { lease_seconds: 10 },
            LoginFailure::Unverified,
            LoginFailure::Unspawned,
            LoginFailure::Closed,
        ];
        for failure in &all {
            match failure {
                LoginFailure::Refused { .. }
                | LoginFailure::ProofStale { .. }
                | LoginFailure::Unavailable { .. }
                | LoginFailure::Unreachable
                | LoginFailure::Abandoned
                | LoginFailure::Waiting
                | LoginFailure::Proof
                | LoginFailure::Malformed
                | LoginFailure::LeaseTooShort { .. }
                | LoginFailure::Unverified
                | LoginFailure::Unspawned
                | LoginFailure::Closed => {}
            }
        }
        all
    }

    /// No login failure parks a message or reads as a key gone: each is
    /// of the moment, whatever its cause (seedwork ADR-0048).
    #[cfg(feature = "vault")]
    #[test]
    fn the_class_of_every_login_failure_is_unavailable() {
        for failure in failures() {
            let error = Error::Unauthenticated {
                failure,
                retry_after: None,
            };
            assert_eq!(error.class(), Class::Unavailable, "{failure:?}");
        }
    }

    /// Only a refusal of the identity is unauthorized: the KMS refused the
    /// proof or the token it gave, or the proof cannot be read. A KMS that
    /// could not answer, a stale proof, a wait that ended, are not — an
    /// alert on refusals would blame the binding for an outage.
    #[cfg(feature = "vault")]
    #[test]
    fn only_a_refusal_of_the_identity_is_unauthorized() {
        for failure in failures() {
            let expected = matches!(
                failure,
                LoginFailure::Refused { .. } | LoginFailure::Proof | LoginFailure::Unverified
            );
            let error = Error::Unauthenticated {
                failure,
                retry_after: None,
            };
            assert_eq!(error.unauthorized(), expected, "{failure:?}");
        }
        let vault = |status| Error::Vault {
            status,
            method: "POST",
            path: "/encrypt/k".to_owned(),
            message: String::new(),
        };
        assert!(vault(403).unauthorized());
        assert!(!vault(400).unauthorized());
        assert!(!vault(503).unauthorized());
        assert!(!Error::Transport("reset".into()).unauthorized());
        assert!(
            !Error::Forbidden {
                tenant_id: "t".to_owned(),
                operation: "encrypt"
            }
            .unauthorized()
        );
    }

    /// Each failure has its own label, and the list names every one.
    #[cfg(feature = "vault")]
    #[test]
    fn every_login_failure_has_its_own_outcome() {
        let named: Vec<&str> = failures().into_iter().map(LoginFailure::outcome).collect();
        assert_eq!(named, LoginFailure::OUTCOMES);
        let distinct: std::collections::BTreeSet<&str> = named.iter().copied().collect();
        assert_eq!(distinct.len(), named.len());
    }
}
