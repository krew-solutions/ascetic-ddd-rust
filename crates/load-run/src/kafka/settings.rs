//! A client's settings and the library's beside them (ADR-0055 decision 4).
//!
//! The host gives a role's client its brokers and settings of its own — a
//! principal's SASL, say. Each key is classified by what librdkafka makes of
//! it, never by its spelling: set alone on a configuration of its own to two
//! values of a property's, the key is that property when the property reads
//! back each, an alias included.
//!
//! - **Owned**: what the library's outcomes rest on — the brokers, the
//!   producer's idempotence and delivery timeout, no topic made by asking for
//!   it; the reader's group, its offsets neither committed nor stored, an
//!   offset out of range a failure, its fetch queue's backoff. A host key
//!   that is one is refused.
//! - **Defaulted**: the library's value unless the host sets the property —
//!   every replica's acknowledgement, no lingering. No acknowledgement at all
//!   is refused under any spelling: a publish would be judged on nothing.
//! - **Forbidden**: a plugin's libraries, loaded as the key is set, and able
//!   to rewrite any setting after it.
//! - **Passed through**: anything else.
//!
//! An error names a key and librdkafka's words, never a value: librdkafka's
//! own error text carries the value, a secret's too.

use std::fmt;

use rdkafka::ClientConfig;
use rdkafka::error::KafkaError;

/// A client's settings: its brokers and the host's own.
#[derive(Clone, PartialEq, Eq)]
pub struct Settings {
    brokers: String,
    host: Vec<(String, String)>,
}

impl Settings {
    /// A client of `brokers` (`host:port,…`), nothing of the host's yet.
    pub fn new(brokers: impl Into<String>) -> Settings {
        Settings {
            brokers: brokers.into(),
            host: Vec::new(),
        }
    }

    /// The same and `key` set to `value`, after the ones before.
    #[must_use]
    pub fn with(mut self, key: impl Into<String>, value: impl Into<String>) -> Settings {
        self.host.push((key.into(), value.into()));
        self
    }

    /// Its brokers.
    pub fn brokers(&self) -> &str {
        &self.brokers
    }

    /// The host's keys, in order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.host.iter().map(|(k, _)| k.as_str())
    }
}

impl fmt::Debug for Settings {
    /// Its brokers and its keys: never a value, which may be a secret.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settings")
            .field("brokers", &self.brokers)
            .field("keys", &self.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// Why a client's settings are not taken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unsettled {
    /// `key` is `property`, which the library sets.
    Owned {
        /// The host's key.
        key: String,
        /// The property it is.
        property: &'static str,
    },
    /// `key` is never taken.
    Forbidden {
        /// The host's key.
        key: String,
    },
    /// `key` asks for no acknowledgement.
    Unacknowledged {
        /// The host's key.
        key: String,
    },
    /// librdkafka refused `key`: its words, never the value.
    Refused {
        /// The key.
        key: String,
        /// librdkafka's words.
        why: String,
    },
    /// `property` read back from the client's configuration is not the
    /// library's.
    Changed {
        /// The property.
        property: &'static str,
    },
    /// A producer with no delivery timeout.
    NoDelivery,
    /// Readers with no group prefix.
    NoPrefix,
    /// The client was not made: librdkafka's words.
    Client(String),
}

impl fmt::Display for Unsettled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Unsettled::Owned { key, property } => {
                write!(f, "{key} is {property}, which the library sets")
            }
            Unsettled::Forbidden { key } => write!(f, "{key} is never taken"),
            Unsettled::Unacknowledged { key } => {
                write!(f, "{key} asks for no acknowledgement")
            }
            Unsettled::Refused { key, why } => write!(f, "{key} refused: {why}"),
            Unsettled::Changed { property } => {
                write!(f, "{property} read back is not the library's")
            }
            Unsettled::NoDelivery => f.write_str("no delivery timeout"),
            Unsettled::NoPrefix => f.write_str("no group prefix"),
            Unsettled::Client(why) => write!(f, "the client: {why}"),
        }
    }
}

impl std::error::Error for Unsettled {}

/// A property the library sets: its name, and two of its values that read
/// back apart, to tell a key that is it from one that only leaves it as it
/// was.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Property {
    pub(crate) name: &'static str,
    probes: [&'static str; 2],
}

const fn property(name: &'static str, probes: [&'static str; 2]) -> Property {
    Property { name, probes }
}

/// The brokers.
pub(crate) const BROKERS: Property = property("bootstrap.servers", ["probe-a:1", "probe-b:2"]);
/// The producer's.
pub(crate) const IDEMPOTENCE: Property = property("enable.idempotence", ["true", "false"]);
pub(crate) const DELIVERY: Property = property("message.timeout.ms", ["1234567", "7654321"]);
pub(crate) const AUTO_CREATE: Property = property("allow.auto.create.topics", ["true", "false"]);
pub(crate) const ACKS: Property = property("request.required.acks", ["2", "3"]);
pub(crate) const LINGER: Property = property("linger.ms", ["7", "11"]);
/// The reader's.
pub(crate) const GROUP: Property = property("group.id", ["probe-a", "probe-b"]);
pub(crate) const AUTO_COMMIT: Property = property("enable.auto.commit", ["true", "false"]);
pub(crate) const OFFSET_STORE: Property = property("enable.auto.offset.store", ["true", "false"]);
pub(crate) const OFFSET_RESET: Property = property("auto.offset.reset", ["earliest", "latest"]);
pub(crate) const PARTITION_EOF: Property = property("enable.partition.eof", ["true", "false"]);
pub(crate) const FETCH_BACKOFF: Property = property("fetch.queue.backoff.ms", ["13", "17"]);

/// The keys never taken: librdkafka loads a plugin's libraries as the key is
/// set, and a plugin may rewrite any setting after it.
const FORBIDDEN: &[&str] = &["plugin.library.paths"];

/// What `property` reads back with `key` alone set to `value`; none when
/// either is refused, or the property is a topic's and nothing made one.
fn reads(key: &str, value: &str, property: &str) -> Option<String> {
    let mut c = ClientConfig::new();
    c.set(key, value);
    c.create_native_config().ok()?.get(property).ok()
}

/// Whether `key` is `p`: each of its probes, set under `key`, reads back as
/// it does set under its own name.
fn is(key: &str, p: &Property) -> bool {
    p.probes.iter().all(|v| match reads(p.name, v, p.name) {
        Some(own) => reads(key, v, p.name).as_deref() == Some(own.as_str()),
        None => false,
    })
}

/// `e` in the library's words: the key and librdkafka's description, never
/// the value its text carries.
pub(crate) fn unsettled(e: &KafkaError) -> Unsettled {
    match e {
        KafkaError::ClientConfig(_, why, key, _) => Unsettled::Refused {
            key: key.clone(),
            why: why.clone(),
        },
        KafkaError::ClientCreation(why) => Unsettled::Client(why.clone()),
        other => Unsettled::Client(
            other
                .rdkafka_error_code()
                .map_or_else(|| "an error".to_owned(), |c| c.to_string()),
        ),
    }
}

/// A role's configuration: the host's keys, each classified against
/// `owned`, `reserved` — owned, set later, a reader's group by each reader —
/// and `defaulted`; then the owned values, and each defaulted one the host
/// did not set; refused as soon as a key may not be taken, and read back.
pub(crate) fn configured(
    settings: &Settings,
    owned: &[(Property, String)],
    reserved: &[Property],
    defaulted: &[(Property, &'static str)],
) -> Result<ClientConfig, Unsettled> {
    let mut set_by_host = vec![false; defaulted.len()];
    for (key, value) in &settings.host {
        if FORBIDDEN.contains(&key.as_str()) {
            return Err(Unsettled::Forbidden { key: key.clone() });
        }
        // Refused alone, before any probe: its own words.
        let mut alone = ClientConfig::new();
        alone.set(key, value);
        if let Err(e) = alone.create_native_config() {
            return Err(unsettled(&e));
        }
        if let Some(p) = owned
            .iter()
            .map(|(p, _)| p)
            .chain(reserved)
            .chain(std::iter::once(&BROKERS))
            .find(|p| is(key, p))
        {
            return Err(Unsettled::Owned {
                key: key.clone(),
                property: p.name,
            });
        }
        for (i, (p, _)) in defaulted.iter().enumerate() {
            if is(key, p) {
                set_by_host[i] = true;
                if p.name == ACKS.name && reads(key, value, ACKS.name).as_deref() == Some("0") {
                    return Err(Unsettled::Unacknowledged { key: key.clone() });
                }
            }
        }
    }
    let mut config = ClientConfig::new();
    for (key, value) in &settings.host {
        config.set(key, value);
    }
    config.set(BROKERS.name, &settings.brokers);
    for (p, value) in owned {
        config.set(p.name, value);
    }
    for ((p, value), host) in defaulted.iter().zip(set_by_host) {
        if !host {
            config.set(p.name, *value);
        }
    }
    let mut all = vec![(BROKERS, settings.brokers.clone())];
    all.extend(owned.iter().cloned());
    read_back(&config, &all)?;
    Ok(config)
}

/// Each of `owned` as `config` holds it, read back as librdkafka will:
/// whatever its map's order, the library's value.
pub(crate) fn read_back(
    config: &ClientConfig,
    owned: &[(Property, String)],
) -> Result<(), Unsettled> {
    let native = config.create_native_config().map_err(|e| unsettled(&e))?;
    for (p, value) in owned {
        let wanted = reads(p.name, value, p.name);
        let held = native.get(p.name).ok();
        if wanted.is_none() || held != wanted {
            return Err(Unsettled::Changed { property: p.name });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every property of librdkafka 2.12.1 and every one the library sets:
    /// each pair classified as the table below says, and no other — an alias
    /// found, a property that only leaves the library's as it was never taken
    /// for it (ADR-0055 decision 4). Kills a classification by one probe.
    #[test]
    fn every_property_of_librdkafka_is_classified_exactly() {
        let ours = [
            BROKERS,
            IDEMPOTENCE,
            DELIVERY,
            AUTO_CREATE,
            ACKS,
            LINGER,
            GROUP,
            AUTO_COMMIT,
            OFFSET_STORE,
            OFFSET_RESET,
            PARTITION_EOF,
            FETCH_BACKOFF,
        ];
        let listed = include_str!("../../golden/librdkafka-2.12.1-properties.txt");
        let mut found = Vec::new();
        for name in listed.lines().filter(|l| !l.starts_with('#')) {
            for p in &ours {
                if is(name, p) {
                    found.push((name, p.name));
                }
            }
        }
        // Each the library's own name, and the aliases CONFIGURATION.md
        // gives — `auto.commit.enable`, the legacy consumer's topic property,
        // is not `enable.auto.commit`.
        let expected = [
            ("metadata.broker.list", "bootstrap.servers"),
            ("bootstrap.servers", "bootstrap.servers"),
            ("allow.auto.create.topics", "allow.auto.create.topics"),
            ("group.id", "group.id"),
            ("enable.auto.commit", "enable.auto.commit"),
            ("enable.auto.offset.store", "enable.auto.offset.store"),
            ("fetch.queue.backoff.ms", "fetch.queue.backoff.ms"),
            ("enable.partition.eof", "enable.partition.eof"),
            ("enable.idempotence", "enable.idempotence"),
            ("queue.buffering.max.ms", "linger.ms"),
            ("linger.ms", "linger.ms"),
            ("request.required.acks", "request.required.acks"),
            ("acks", "request.required.acks"),
            ("message.timeout.ms", "message.timeout.ms"),
            ("delivery.timeout.ms", "message.timeout.ms"),
            ("auto.offset.reset", "auto.offset.reset"),
        ];
        assert_eq!(found, expected);
        // The list is the build's: every name in it a property librdkafka
        // knows — one it does not is refused as no such property.
        for name in listed.lines().filter(|l| !l.starts_with('#')) {
            let mut c = ClientConfig::new();
            c.set(name, "");
            if let Err(KafkaError::ClientConfig(code, ..)) = c.create_native_config() {
                assert_ne!(
                    code,
                    rdkafka::types::RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN,
                    "{name}"
                );
            }
        }
    }

    fn reader_owned() -> Vec<(Property, String)> {
        [
            (AUTO_COMMIT, "false"),
            (OFFSET_STORE, "false"),
            (OFFSET_RESET, "error"),
            (PARTITION_EOF, "false"),
            (FETCH_BACKOFF, "1"),
        ]
        .into_iter()
        .map(|(p, v)| (p, v.to_owned()))
        .collect()
    }

    /// A key is its property under any spelling, and only then.
    #[test]
    fn a_key_is_its_property_under_any_spelling() {
        assert!(is("message.timeout.ms", &DELIVERY));
        assert!(is("delivery.timeout.ms", &DELIVERY));
        assert!(is("metadata.broker.list", &BROKERS));
        assert!(is("acks", &ACKS));
        assert!(is("queue.buffering.max.ms", &LINGER));
        assert!(!is("socket.timeout.ms", &DELIVERY));
        // An unrelated flag leaves every flag at its default: one probe alone
        // would take it for whichever flag defaults to the value it set.
        for p in [
            IDEMPOTENCE,
            AUTO_CREATE,
            AUTO_COMMIT,
            OFFSET_STORE,
            PARTITION_EOF,
        ] {
            assert!(!is("socket.keepalive.enable", &p), "{}", p.name);
        }
    }

    /// A map that misvalues an owned property, or lacks it, is refused when
    /// read back.
    #[test]
    fn a_map_read_back_other_than_the_library_s_is_refused() {
        let owned = reader_owned();
        let mut c = ClientConfig::new();
        for (p, v) in &owned {
            c.set(p.name, v);
        }
        assert_eq!(read_back(&c, &owned), Ok(()));
        let mut changed = c.clone();
        changed.set("auto.offset.reset", "earliest");
        assert_eq!(
            read_back(&changed, &owned),
            Err(Unsettled::Changed {
                property: "auto.offset.reset"
            })
        );
        let mut lacking = c;
        lacking.remove("fetch.queue.backoff.ms");
        assert_eq!(
            read_back(&lacking, &owned),
            Err(Unsettled::Changed {
                property: "fetch.queue.backoff.ms"
            })
        );
    }
}
