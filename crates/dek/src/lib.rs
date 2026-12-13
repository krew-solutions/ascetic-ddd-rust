#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(clippy::all)]

pub mod domain;
#[cfg(feature = "bus")]
mod draws;
mod error;
#[cfg(feature = "bus")]
mod opens;
mod pace;
#[cfg(feature = "pg")]
pub mod pg;
mod port;
#[cfg(feature = "bus")]
pub mod sealing;
#[cfg(feature = "bus")]
pub mod stage;
pub mod supply;
#[cfg(feature = "bus")]
mod told;
pub mod unwraps;

pub use crate::supply::{InvalidParameters, Scope};

pub use crate::domain::{Keyring, Resource, VersionedCipher};
#[cfg(feature = "bus")]
pub use crate::draws::{Flight, Held, Landed, Last, SealingObserver, Unavailable, causes};
pub use crate::error::Error;
#[cfg(feature = "bus")]
pub use crate::opens::{OpeningHeld, OpeningState};
#[cfg(feature = "pg")]
pub use crate::pg::PgDekStore;
pub use crate::port::DekStore;
#[cfg(feature = "bus")]
pub use crate::sealing::{
    ByDestination, Sealing, SealingOptions, SealingParameters, Unroutable, UnsealedChannel,
};
#[cfg(feature = "bus")]
pub use crate::stage::{
    EnvelopeStage, Pacing, Reuse, TenantGrammar, WRAPPED_KEY_WIDTH, any_tenant,
};
#[cfg(feature = "bus")]
pub use crate::told::{
    End, OpenOutcome, OpenTold, OpeningObserver, Sentinel, SentinelObserver, StageObserver,
    UnwrapOutcome, Unwrapped,
};
pub use crate::unwraps::Opening;
