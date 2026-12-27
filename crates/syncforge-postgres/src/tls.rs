//! TLS client configuration (rustls, ring provider). Adapted from Weftcheck (same author, MIT).
//!
//! `verify-full` verifies the certificate chain against the system's trust store plus an optional `ca_file`, and
//! the host name (or IP address) in the URL against the certificate. `require` encrypts without verifying the
//! certificate, like libpq's `sslmode=require`: it protects against passive eavesdropping only.

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use std::sync::Arc;
use syncforge_core::config::{Endpoint, TlsMode};
use syncforge_core::{Error, Result};

pub fn client_config(ep: &Endpoint) -> Result<ClientConfig> {
    // shortcut: ring has no post-quantum key exchange (hence the deprecation); aws-lc-rs has it but needs cmake and
    // nasm to build on Windows. Switch providers when that build cost is acceptable.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::internal(format!("TLS setup: {e}")))?;
    Ok(match ep.tls {
        TlsMode::VerifyFull => {
            let mut roots = RootCertStore::empty();
            // Unreadable system certificates are skipped; an empty store is refused below.
            for c in rustls_native_certs::load_native_certs().certs {
                let _ = roots.add(c);
            }
            if let Some(path) = &ep.ca_file {
                let certs = CertificateDer::pem_file_iter(path)
                    .and_then(|it| it.collect::<std::result::Result<Vec<_>, _>>())
                    .map_err(|e| Error::config(format!("cannot read ca_file {}: {e}", path.display())))?;
                if certs.is_empty() {
                    return Err(Error::config(format!(
                        "ca_file {} contains no certificates",
                        path.display()
                    )));
                }
                for c in certs {
                    roots
                        .add(c)
                        .map_err(|e| Error::config(format!("ca_file {}: {e}", path.display())))?;
                }
            }
            if roots.is_empty() {
                return Err(
                    Error::config("no trusted CA certificates for tls = \"verify-full\"")
                        .with_hint("set ca_file to the server's CA certificate (PEM)"),
                );
            }
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        TlsMode::Require => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(EncryptOnly(provider)))
            .with_no_client_auth(),
        TlsMode::Disable => return Err(Error::internal("TLS configuration requested for tls = disable")),
    })
}

/// Accepts any certificate but still checks the handshake signatures, so the session key is bound to the
/// certificate presented (no authentication of the server).
#[derive(Debug)]
struct EncryptOnly(Arc<CryptoProvider>);

impl ServerCertVerifier for EncryptOnly {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
