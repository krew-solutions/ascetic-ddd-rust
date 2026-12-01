//! What the Vault adapter needs of an HTTP client.

use futures::future::BoxFuture;
use serde_json::Value;

use crate::error::BoxError;

/// One call to Vault: method, full URL, the token for the `X-Vault-Token`
/// header, and a JSON body if there is one. Its `Debug` names neither the
/// token nor the body, which may carry a key's plaintext (seedwork
/// ADR-0039 decision 2). Built by [`VaultRequest::new`]: a field added
/// later — a namespace, a consistency header — breaks no transport
/// (seedwork ADR-0048).
#[non_exhaustive]
pub struct VaultRequest<'a> {
    /// The HTTP method, upper-case.
    pub method: &'static str,
    /// The full URL, `https://vault:8200/v1/transit/keys/tenant-1`.
    pub url: String,
    /// The token, for the `X-Vault-Token` header.
    pub token: &'a str,
    /// The JSON body, if the call has one.
    pub body: Option<Value>,
}

/// What Vault answered: the status, and the body when there was one. Its
/// `Debug` does not show the body, which may carry a key's plaintext.
/// Built by [`VaultResponse::new`].
#[non_exhaustive]
pub struct VaultResponse {
    /// The HTTP status.
    pub status: u16,
    /// The body as JSON; `None` for an empty body, such as a `204`.
    pub body: Option<Value>,
}

impl<'a> VaultRequest<'a> {
    /// A call of `method` to `url` under `token`, with `body` if any.
    #[must_use]
    pub fn new(method: &'static str, url: String, token: &'a str, body: Option<Value>) -> Self {
        VaultRequest {
            method,
            url,
            token,
            body,
        }
    }
}

impl VaultResponse {
    /// Vault's answer: its status, and its body when there was one.
    #[must_use]
    pub fn new(status: u16, body: Option<Value>) -> Self {
        VaultResponse { status, body }
    }
}

/// What `Debug` shows of a body: whether there is one.
fn shown(body: Option<&Value>) -> &'static str {
    if body.is_some() { "<redacted>" } else { "none" }
}

impl std::fmt::Debug for VaultRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultRequest")
            .field("method", &self.method)
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("body", &shown(self.body.as_ref()))
            .finish()
    }
}

impl std::fmt::Debug for VaultResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultResponse")
            .field("status", &self.status)
            .field("body", &shown(self.body.as_ref()))
            .finish()
    }
}

/// An HTTP client as the Vault adapter uses it. Implemented for
/// `reqwest::Client` under the `reqwest` feature; any other client is a
/// few lines in the application.
pub trait VaultTransport: Send + Sync {
    /// Sends the request and reads the whole answer. A status Vault chose,
    /// whatever it is, is a response; only not reaching Vault, or an answer
    /// that is not JSON, is an error.
    fn send(
        &self,
        request: VaultRequest<'_>,
    ) -> impl Future<Output = Result<VaultResponse, BoxError>> + Send;
}

/// A [`VaultTransport`] a [`Credential`](super::Credential) carries,
/// whatever its type (seedwork ADR-0048): shared, and sending a request it
/// owns, so that the call's future borrows nothing and holds no lifetime a
/// caller's `Send` would have to name.
pub(crate) trait DynTransport: Send + Sync {
    /// [`VaultTransport::send`] of a request this call owns, under `token`.
    fn send_owned(
        &self,
        method: &'static str,
        url: String,
        token: super::Token,
        body: Option<Value>,
    ) -> BoxFuture<'static, Result<VaultResponse, BoxError>>;
}

/// A transport shared by the credential's calls.
pub(crate) struct Shared<T>(pub(crate) std::sync::Arc<T>);

impl<T: VaultTransport + 'static> DynTransport for Shared<T> {
    fn send_owned(
        &self,
        method: &'static str,
        url: String,
        token: super::Token,
        body: Option<Value>,
    ) -> BoxFuture<'static, Result<VaultResponse, BoxError>> {
        let transport = std::sync::Arc::clone(&self.0);
        Box::pin(async move {
            transport
                .send(VaultRequest::new(method, url, token.expose(), body))
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_names_neither_the_token_nor_a_body() {
        let request = VaultRequest::new(
            "POST",
            "https://vault/v1/transit-bus/encrypt/k".to_owned(),
            "s.the-token",
            Some(serde_json::json!({ "plaintext": "a2V5LW1hdGVyaWFs" })),
        );
        let response = VaultResponse::new(
            200,
            Some(serde_json::json!({ "data": { "plaintext": "a2V5LW1hdGVyaWFs" } })),
        );
        for shown in [format!("{request:?}"), format!("{response:?}")] {
            assert!(!shown.contains("s.the-token"), "{shown}");
            assert!(!shown.contains("a2V5LW1hdGVyaWFs"), "{shown}");
        }
        assert!(format!("{request:?}").contains("transit-bus/encrypt/k"));
    }
}
