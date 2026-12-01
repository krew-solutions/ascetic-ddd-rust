//! The identity the Vault adapter speaks under (seedwork ADR-0048): where
//! the KMS is, the token it is sent, and the transport that carries it.
//!
//! A [`Credential`] is one value a process shares among every adapter
//! that speaks to the same KMS: a fixed token, for tests and development,
//! or a login the process keeps alive itself ([`login`](super::login),
//! under the `login` feature). Its token never leaves it but in a request:
//! an operation takes one [`Token`] and sends every call of its own under
//! it, so that a refusal and the read that explains it speak of the same
//! token; the token itself is opaque here and in every `Debug`.
//!
//! The source of tokens is sealed: the crate's own two kinds, which keeps
//! the rule of what a refusal means — and when the credential logs in
//! again — the crate's to hold.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use zeroize::Zeroizing;

use super::transport::DynTransport;
use crate::error::Error;

/// A token the KMS gave, or the fixed one, and its generation: the count
/// of the credential's tokens it is, which tells a newer token from the
/// one an operation was refused under. Its `Debug` names the generation
/// only, and it has no `Display`.
#[derive(Clone)]
pub struct Token(Arc<Held>);

struct Held {
    secret: Zeroizing<String>,
    generation: u64,
}

impl Token {
    pub(crate) fn new(secret: String, generation: u64) -> Self {
        Token(Arc::new(Held {
            secret: Zeroizing::new(secret),
            generation,
        }))
    }

    /// The count of the credential's tokens this one is.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.0.generation
    }

    /// The token, for the `X-Vault-Token` header and nowhere else.
    pub(crate) fn expose(&self) -> &str {
        &self.0.secret
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Token(#{})", self.0.generation)
    }
}

/// Where the tokens of a credential come from: sealed, the crate's own.
pub(crate) trait TokenSource: Send + Sync {
    /// The KMS's address, without a trailing `/`.
    fn addr(&self) -> &str;

    /// The transport the credential's calls go out through; `None` for the
    /// session's client.
    fn transport(&self) -> Option<&dyn DynTransport>;

    /// The token to send now, or why there is none.
    fn token(&self) -> BoxFuture<'_, Result<Token, Error>>;

    /// Evidence that the KMS refused `token` its own `lookup-self`: it is
    /// dead. Told once per refusal, without waiting.
    fn dead(&self, token: &Token);

    /// After `refused` was found dead: a newer token, waited for within
    /// the credential's bound; `None` when none is to be had now — a fixed
    /// token, or a login held back because the tokens die as they come.
    fn after_dead<'a>(&'a self, refused: &'a Token) -> BoxFuture<'a, Option<Result<Token, Error>>>;

    /// Resolves once the credential has held a token.
    fn ready(&self) -> BoxFuture<'_, ()>;

    /// Gives the credential's tokens back and serves no more.
    fn close(&self) -> BoxFuture<'_, ()>;

    /// What kind of credential it is, for its `Debug`.
    fn kind(&self) -> &'static str;
}

/// The identity a [`VaultTransitService`](super::VaultTransitService)
/// speaks under: the KMS's address, its tokens and their transport. Cheap
/// to clone; every clone is the same credential.
#[derive(Clone)]
pub struct Credential(Arc<dyn TokenSource>);

impl Credential {
    pub(crate) fn of(source: Arc<dyn TokenSource>) -> Self {
        Credential(source)
    }

    /// A fixed token at `addr`, sent through the session's client: for
    /// tests and development, where nothing logs in. It is never renewed,
    /// a refusal of it is final for the operation, and closing it gives
    /// nothing back.
    #[must_use]
    pub fn fixed(addr: impl Into<String>, token: impl Into<String>) -> Self {
        Credential(Arc::new(Fixed {
            addr: normalized(addr.into()),
            token: Token::new(token.into(), 1),
        }))
    }

    /// The KMS's address, without a trailing `/`.
    #[must_use]
    pub fn addr(&self) -> &str {
        self.0.addr()
    }

    /// Resolves once the credential has held a token: at once for a fixed
    /// one; for a login, at its first landing, however many failures come
    /// before it. A caller bounds it with a deadline of its own.
    pub fn ready(&self) -> BoxFuture<'_, ()> {
        self.0.ready()
    }

    /// Revokes the tokens the credential holds and serves no more: an
    /// operation after it is [`Error::Unauthenticated`] with
    /// [`LoginFailure::Closed`](crate::LoginFailure::Closed). Nothing for a
    /// fixed token, which is not the credential's to give back. Called once
    /// a process has stopped every user of the credential.
    pub fn close(&self) -> BoxFuture<'_, ()> {
        self.0.close()
    }

    pub(crate) fn source(&self) -> &dyn TokenSource {
        self.0.as_ref()
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credential")
            .field("addr", &self.0.addr())
            .field("kind", &self.0.kind())
            .finish_non_exhaustive()
    }
}

/// An address without its trailing `/`: `{addr}/v1/…` must not be
/// `//v1/…`, which Vault answers `301` and OpenBao `404` (measured, Vault
/// 1.21.4 and OpenBao 2.7.2, seedwork ADR-0048).
pub(crate) fn normalized(addr: String) -> String {
    match addr.trim_end_matches('/') {
        trimmed if trimmed.len() == addr.len() => addr,
        trimmed => trimmed.to_owned(),
    }
}

/// A fixed token, sent through the session's client.
struct Fixed {
    addr: String,
    token: Token,
}

impl TokenSource for Fixed {
    fn addr(&self) -> &str {
        &self.addr
    }

    fn transport(&self) -> Option<&dyn DynTransport> {
        None
    }

    fn token(&self) -> BoxFuture<'_, Result<Token, Error>> {
        Box::pin(futures::future::ready(Ok(self.token.clone())))
    }

    fn dead(&self, _token: &Token) {}

    fn after_dead<'a>(
        &'a self,
        _refused: &'a Token,
    ) -> BoxFuture<'a, Option<Result<Token, Error>>> {
        Box::pin(futures::future::ready(None))
    }

    fn ready(&self) -> BoxFuture<'_, ()> {
        Box::pin(futures::future::ready(()))
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(futures::future::ready(()))
    }

    fn kind(&self) -> &'static str {
        "fixed"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_is_written_by_its_generation_only() {
        let token = Token::new("s.the-token".to_owned(), 7);
        assert_eq!(format!("{token:?}"), "Token(#7)");
        assert_eq!(token.generation(), 7);
        assert_eq!(token.expose(), "s.the-token");
    }

    #[test]
    fn a_credential_is_written_without_its_token() {
        let credential = Credential::fixed("http://vault:8200/", "s.the-token");
        let shown = format!("{credential:?}");
        assert!(!shown.contains("s.the-token"), "{shown}");
        assert!(shown.contains("http://vault:8200"), "{shown}");
        assert!(shown.contains("fixed"), "{shown}");
    }

    #[test]
    fn a_trailing_slash_in_the_address_is_dropped() {
        assert_eq!(
            Credential::fixed("http://vault:8200/", "t").addr(),
            "http://vault:8200"
        );
        assert_eq!(
            Credential::fixed("http://vault:8200//", "t").addr(),
            "http://vault:8200"
        );
        assert_eq!(
            Credential::fixed("http://vault:8200", "t").addr(),
            "http://vault:8200"
        );
    }

    /// A fixed credential is served at once, is never renewed after a
    /// refusal, and gives nothing back when closed.
    #[tokio::test]
    async fn a_fixed_credential_serves_its_token_and_nothing_else() {
        let credential = Credential::fixed("http://vault", "t");
        credential.ready().await;
        let token = credential.source().token().await.unwrap();
        assert_eq!(token.expose(), "t");
        credential.source().dead(&token);
        assert!(credential.source().after_dead(&token).await.is_none());
        credential.close().await;
        assert_eq!(credential.source().token().await.unwrap().expose(), "t");
        assert!(credential.source().transport().is_none());
    }
}
