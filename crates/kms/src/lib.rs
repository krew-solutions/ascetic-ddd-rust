#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::all)]

pub mod domain;
mod error;
#[cfg(feature = "pg")]
pub mod pg;
mod port;
pub mod testing;
#[cfg(feature = "vault")]
pub mod vault;

pub use crate::domain::{
    Aes256Gcm, Algorithm, Cipher, Kek, Key, KeyLabel, MASTER_KEY_VERSION, Mac, MacKey, MasterKey,
    PublicKey, PublicKeyring, Signature, SignatureAlgorithm, SigningKey, WrappedKey,
};
#[cfg(feature = "vault")]
pub use crate::error::LoginFailure;
pub use crate::error::{BoxError, Class, Error};
#[cfg(feature = "pg")]
pub use crate::pg::PgKeyManagementService;
pub use crate::port::{
    KekOptions, KeyCustody, KeyFacts, KeyFactsService, KeyKind, KeyManagementService, KeyOptions,
    KmsFacts, MacKeyCustody, MacService, Material, PublicKeyService, SigningKeyCustody,
    SigningService,
};
#[cfg(feature = "vault")]
pub use crate::vault::{Credential, Token, VaultTransitService};
