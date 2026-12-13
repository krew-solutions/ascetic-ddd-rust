//! [`VaultTransport`] for `reqwest::Client`.

use super::transport::{VaultRequest, VaultResponse, VaultTransport};
use crate::error::BoxError;

/// The `X-Vault-Token` header of `token`, marked sensitive: `reqwest` and
/// `http` then write it as `Sensitive` in their `Debug` (seedwork ADR-0048).
fn token_header(token: &str) -> Result<reqwest::header::HeaderValue, BoxError> {
    let mut value = reqwest::header::HeaderValue::from_str(token)?;
    value.set_sensitive(true);
    Ok(value)
}

impl VaultTransport for reqwest::Client {
    async fn send(&self, request: VaultRequest<'_>) -> Result<VaultResponse, BoxError> {
        let method = reqwest::Method::from_bytes(request.method.as_bytes())?;
        let mut builder = self
            .request(method, &request.url)
            .header("X-Vault-Token", token_header(request.token)?);
        if let Some(body) = &request.body {
            builder = builder.json(body);
        }
        // reqwest's error names the URL, whose last part is the key's name,
        // its tenant's (seedwork ADR-0046): it goes without it.
        let response = builder.send().await.map_err(reqwest::Error::without_url)?;
        let status = response.status().as_u16();
        // The answer may carry a key's plaintext: its text is wiped when it
        // goes. The JSON read from it is out of this crate's reach until the
        // caller drops it (seedwork ADR-0039 decision 2).
        let text =
            zeroize::Zeroizing::new(response.text().await.map_err(reqwest::Error::without_url)?);
        let body = match text.trim() {
            "" => None,
            json => Some(serde_json::from_str(json)?),
        };
        Ok(VaultResponse::new(status, body))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// reqwest refuses a scheme it does not serve before any I/O, naming the
    /// URL: the error goes without it (seedwork ADR-0046), offline.
    #[tokio::test]
    async fn a_refused_call_names_no_url() {
        const TENANT: &str = "0190a01a-7e5b-7d80-a000-00000000e001";
        let refused = reqwest::Client::new()
            .send(VaultRequest::new(
                "POST",
                format!("ftp://vault:8200/v1/transit-bus/datakey/plaintext/{TENANT}"),
                "a-token-nobody-reads",
                None,
            ))
            .await
            .expect_err("an ftp URL is refused");
        let text = format!("{refused} {refused:?}");
        assert!(!text.contains(TENANT), "{text}");
        assert!(!text.contains("ftp://"), "{text}");
    }

    /// The token's header is sensitive, so that no `Debug` of a request
    /// built from it shows it (seedwork ADR-0048).
    #[test]
    fn the_token_s_header_is_sensitive() {
        let value = token_header("s.the-token").unwrap();
        assert!(value.is_sensitive());
        assert!(!format!("{value:?}").contains("s.the-token"));
        let request = reqwest::Client::new()
            .get("https://vault:8200/v1/sys/health")
            .header("X-Vault-Token", value)
            .build()
            .unwrap();
        assert!(request.headers()["x-vault-token"].is_sensitive());
        assert!(!format!("{request:?}").contains("s.the-token"));
    }

    /// The premise of the adapter's route rule (ADR-0051 decision 1): a key
    /// named `..` pops the operation off the path, `.` leaves it with no
    /// name, and an encoded `/` stays encoded on the client's side.
    #[test]
    fn a_dot_segment_leaves_its_route_in_the_url() {
        let path = |url: &str| reqwest::Url::parse(url).unwrap().path().to_owned();
        assert_eq!(
            path("http://v/v1/transit-bus/decrypt/.."),
            "/v1/transit-bus/"
        );
        assert_eq!(
            path("http://v/v1/transit-bus/decrypt/."),
            "/v1/transit-bus/decrypt/"
        );
        assert_eq!(
            path("http://v/v1/transit-bus/decrypt/a%2Fb"),
            "/v1/transit-bus/decrypt/a%2Fb"
        );
    }
}
