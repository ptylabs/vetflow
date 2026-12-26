//! TLS for the connections that vetflow opens itself.

use std::sync::Arc;

use rustls::ClientConfig;
use rustls::crypto::ring;
use rustls_platform_verifier::BuilderVerifierExt as _;

/// Verifies the server with the certificates that the machine trusts.
pub(crate) fn client() -> Result<ClientConfig, String> {
    // The other provider is a C library, see `telemetry.rs`.
    #[expect(deprecated)]
    let crypto = Arc::new(ring::default_provider());
    let failed = |err: rustls::Error| format!("TLS: {err}");
    Ok(ClientConfig::builder_with_provider(crypto)
        .with_safe_default_protocol_versions()
        .map_err(failed)?
        .with_platform_verifier()
        .map_err(failed)?
        .with_no_client_auth())
}
