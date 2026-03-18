//! TLS configuration for QUIC transport
//!
//! Provides certificate generation and TLS configuration for both
//! server and client endpoints.

use rcgen::{generate_simple_self_signed, CertifiedKey};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::sync::Arc;
use thiserror::Error;
use tracing::debug;

/// TLS-related errors
#[derive(Debug, Error)]
pub enum TlsError {
    #[error("Certificate generation failed: {0}")]
    CertGeneration(#[from] rcgen::Error),

    #[error("TLS configuration failed: {0}")]
    TlsConfig(#[from] rustls::Error),

    #[error("Invalid certificate: {0}")]
    InvalidCert(String),

    #[error("Client CA verification error: {0}")]
    ClientCaError(String),
}

/// Result type for TLS operations
pub type TlsResult<T> = Result<T, TlsError>;

/// Self-signed certificate with private key
#[derive(Clone)]
pub struct SelfSignedCert {
    /// DER-encoded certificate
    pub cert_der: Vec<u8>,
    /// DER-encoded private key (PKCS#8)
    pub key_der: Vec<u8>,
    /// Certificate fingerprint (SHA-256)
    pub fingerprint: [u8; 32],
}

impl SelfSignedCert {
    /// Generate a new self-signed certificate
    ///
    /// # Arguments
    /// * `subject_alt_names` - DNS names or IP addresses for the certificate
    pub fn generate(subject_alt_names: Vec<String>) -> TlsResult<Self> {
        let CertifiedKey { cert, key_pair } = generate_simple_self_signed(subject_alt_names)?;

        let cert_der = cert.der().to_vec();
        let key_der = key_pair.serialize_der();

        // Calculate SHA-256 fingerprint
        let fingerprint = Self::calculate_fingerprint(&cert_der);

        Ok(Self {
            cert_der,
            key_der,
            fingerprint,
        })
    }

    /// Generate certificate for localhost (development)
    pub fn generate_localhost() -> TlsResult<Self> {
        Self::generate(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
            "::1".to_string(),
        ])
    }

    /// Load certificate and key from PEM-encoded bytes.
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8]) -> TlsResult<Self> {
        use rustls_pemfile::{certs, pkcs8_private_keys, rsa_private_keys};
        use std::io::Cursor;

        // Parse certificate(s)
        let cert_chain: Vec<_> = certs(&mut Cursor::new(cert_pem))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| TlsError::InvalidCert(format!("Failed to parse cert PEM: {}", e)))?;

        if cert_chain.is_empty() {
            return Err(TlsError::InvalidCert("No certificates found in PEM".into()));
        }

        let cert_der = cert_chain[0].as_ref().to_vec();

        // Try PKCS#8 first, then RSA
        let key_der = {
            let pkcs8: Vec<_> = pkcs8_private_keys(&mut Cursor::new(key_pem))
                .collect::<Result<Vec<_>, _>>()
                .unwrap_or_default();

            if let Some(key) = pkcs8.into_iter().next() {
                key.secret_pkcs8_der().to_vec()
            } else {
                let rsa: Vec<_> = rsa_private_keys(&mut Cursor::new(key_pem))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| {
                        TlsError::InvalidCert(format!("Failed to parse key PEM: {}", e))
                    })?;

                rsa.into_iter()
                    .next()
                    .map(|k| k.secret_pkcs1_der().to_vec())
                    .ok_or_else(|| TlsError::InvalidCert("No private key found in PEM".into()))?
            }
        };

        let fingerprint = Self::calculate_fingerprint(&cert_der);

        Ok(Self {
            cert_der,
            key_der,
            fingerprint,
        })
    }

    /// Calculate SHA-256 fingerprint of certificate
    fn calculate_fingerprint(cert_der: &[u8]) -> [u8; 32] {
        use ring::digest::{digest, SHA256};

        let hash = digest(&SHA256, cert_der);
        let mut fingerprint = [0u8; 32];
        fingerprint.copy_from_slice(hash.as_ref());
        fingerprint
    }

    /// Get fingerprint as hex string
    pub fn fingerprint_hex(&self) -> String {
        self.fingerprint
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect()
    }

    /// Get certificate as rustls type
    pub fn certificate(&self) -> CertificateDer<'static> {
        CertificateDer::from(self.cert_der.clone())
    }

    /// Get private key as rustls type
    pub fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key_der.clone()))
    }
}

/// Server TLS configuration
pub struct ServerTlsConfig {
    inner: Arc<rustls::ServerConfig>,
}

impl ServerTlsConfig {
    /// Create server TLS config with optional mTLS client verification.
    ///
    /// * `client_ca_pem` — when `Some`, enables mTLS using the given CA PEM bytes.
    /// * `require_client_cert` — when `true`, the TLS handshake fails if the
    ///   client does not present a valid certificate.  When `false`, client certs
    ///   are verified if presented but unauthenticated clients are still allowed.
    pub fn new(
        cert: &SelfSignedCert,
        client_ca_pem: Option<&[u8]>,
        require_client_cert: bool,
    ) -> TlsResult<Self> {
        let mut config = if let Some(ca_pem) = client_ca_pem {
            let roots = load_root_cert_store(ca_pem)?;
            let mut builder = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots));
            if !require_client_cert {
                builder = builder.allow_unauthenticated();
            }
            let verifier = builder
                .build()
                .map_err(|e| TlsError::ClientCaError(e.to_string()))?;

            rustls::ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![cert.certificate()], cert.private_key())?
        } else {
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert.certificate()], cert.private_key())?
        };

        // QUIC RFC 9001 §8.1 requires ALPN.  We advertise "laic" so that
        // all SDK clients (Python/aioquic, TypeScript/quiche) can negotiate.
        config.alpn_protocols = vec![b"laic".to_vec()];

        Ok(Self {
            inner: Arc::new(config),
        })
    }

    /// Create server TLS config from self-signed certificate (no client auth).
    ///
    /// Convenience wrapper for backward compatibility.
    pub fn from_self_signed(cert: &SelfSignedCert) -> TlsResult<Self> {
        Self::new(cert, None, false)
    }

    /// Get inner rustls config
    pub fn into_inner(self) -> Arc<rustls::ServerConfig> {
        self.inner
    }
}

/// Load CA certificates from PEM bytes into a `RootCertStore`.
pub fn load_root_cert_store(pem_bytes: &[u8]) -> TlsResult<rustls::RootCertStore> {
    use rustls_pemfile::certs;
    use std::io::Cursor;

    let cert_chain: Vec<_> = certs(&mut Cursor::new(pem_bytes))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::ClientCaError(format!("Failed to parse CA PEM: {}", e)))?;

    if cert_chain.is_empty() {
        return Err(TlsError::ClientCaError(
            "No certificates found in CA PEM".into(),
        ));
    }

    let mut store = rustls::RootCertStore::empty();
    for cert in cert_chain {
        store
            .add(cert)
            .map_err(|e| TlsError::ClientCaError(format!("Failed to add CA cert: {}", e)))?;
    }

    debug!(count = store.len(), "Loaded CA root certificates");
    Ok(store)
}

/// Client TLS configuration with optional certificate pinning
pub struct ClientTlsConfig {
    inner: Arc<rustls::ClientConfig>,
}

impl ClientTlsConfig {
    /// Create client TLS config that accepts any certificate (development only)
    ///
    /// # Safety
    /// This completely disables certificate verification!
    /// Only use for development/testing. Never in production.
    #[cfg(any(test, feature = "dangerous-insecure-tls"))]
    pub fn insecure() -> TlsResult<Self> {
        let mut config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureVerifier))
            .with_no_client_auth();

        // QUIC RFC 9001 §8.1 requires ALPN. Keep it consistent with the server.
        config.alpn_protocols = vec![b"laic".to_vec()];

        Ok(Self {
            inner: Arc::new(config),
        })
    }

    /// Create client TLS config that accepts any server certificate and
    /// presents a client certificate for mTLS.
    ///
    /// # Safety
    /// Server certificate verification is disabled!
    /// Only use for development/testing.
    #[cfg(any(test, feature = "dangerous-insecure-tls"))]
    pub fn insecure_with_client_cert(
        client_cert: CertificateDer<'static>,
        client_key: PrivateKeyDer<'static>,
    ) -> TlsResult<Self> {
        let mut config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureVerifier))
            .with_client_auth_cert(vec![client_cert], client_key)?;

        // QUIC RFC 9001 §8.1 requires ALPN. Keep it consistent with the server.
        config.alpn_protocols = vec![b"laic".to_vec()];

        Ok(Self {
            inner: Arc::new(config),
        })
    }

    /// Get inner rustls config
    pub fn into_inner(self) -> Arc<rustls::ClientConfig> {
        self.inner
    }
}

/// Insecure certificate verifier for development
/// WARNING: Do not use in production!
#[cfg(any(test, feature = "dangerous-insecure-tls"))]
#[derive(Debug)]
struct InsecureVerifier;

#[cfg(any(test, feature = "dangerous-insecure-tls"))]
impl rustls::client::danger::ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Test Certificate Authority for mTLS integration tests.
///
/// Generates a self-signed CA and issues client certificates signed by it.
/// Only available in test and `dangerous-insecure-tls` feature builds.
#[cfg(any(test, feature = "dangerous-insecure-tls"))]
pub struct TestCa {
    /// PEM-encoded CA certificate (for loading into RootCertStore)
    pub cert_pem: Vec<u8>,
    /// The CA certificate (for signing client certs)
    cert: rcgen::Certificate,
    /// The CA key pair (for signing client certs)
    key_pair: rcgen::KeyPair,
}

#[cfg(any(test, feature = "dangerous-insecure-tls"))]
impl TestCa {
    /// Generate a new test CA with a self-signed certificate.
    pub fn generate() -> TlsResult<Self> {
        let key_pair = rcgen::KeyPair::generate()?;

        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::DigitalSignature,
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::CrlSign,
        ];
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "LAIC Test CA");

        let cert = params.self_signed(&key_pair)?;
        let cert_pem = cert.pem().into_bytes();

        Ok(Self {
            cert_pem,
            cert,
            key_pair,
        })
    }

    /// Issue a client certificate signed by this CA.
    ///
    /// Returns `(cert_der, key_der)` suitable for passing to
    /// `ClientTlsConfig::insecure_with_client_cert`.
    pub fn issue_client_cert(
        &self,
        cn: &str,
    ) -> TlsResult<(CertificateDer<'static>, PrivateKeyDer<'static>)> {
        let client_key = rcgen::KeyPair::generate()?;

        let mut params = rcgen::CertificateParams::default();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];

        let client_cert = params.signed_by(&client_key, &self.cert, &self.key_pair)?;

        let cert_der = CertificateDer::from(client_cert.der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(client_key.serialize_der()));

        Ok((cert_der, key_der))
    }
}

/// Extract SHA-256 fingerprint of the peer's client certificate from a
/// QUIC connection.
///
/// Returns `None` if the peer did not present a certificate (e.g. mTLS
/// is optional and the client connected without one).
pub fn peer_cert_fingerprint(conn: &quinn::Connection) -> Option<String> {
    let identity = conn.peer_identity()?;
    let certs = identity.downcast::<Vec<CertificateDer<'static>>>().ok()?;
    let first_cert = certs.first()?;
    let fingerprint = SelfSignedCert::calculate_fingerprint(first_cert.as_ref());
    Some(fingerprint.iter().map(|b| format!("{:02x}", b)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sha256_fingerprint_known_vector() {
        // SHA-256 of empty input is a well-known value
        let empty_hash = SelfSignedCert::calculate_fingerprint(b"");
        let expected: [u8; 32] = [
            0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f,
            0xb9, 0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b,
            0x78, 0x52, 0xb8, 0x55,
        ];
        assert_eq!(empty_hash, expected, "SHA-256 of empty input mismatch");
    }

    #[test]
    fn test_sha256_fingerprint_abc() {
        // SHA-256("abc") is another well-known test vector
        let abc_hash = SelfSignedCert::calculate_fingerprint(b"abc");
        let expected: [u8; 32] = [
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ];
        assert_eq!(abc_hash, expected, "SHA-256 of 'abc' mismatch");
    }

    #[test]
    fn test_fingerprint_deterministic() {
        let data = b"test certificate data";
        let fp1 = SelfSignedCert::calculate_fingerprint(data);
        let fp2 = SelfSignedCert::calculate_fingerprint(data);
        assert_eq!(fp1, fp2, "Fingerprint should be deterministic");
    }

    #[test]
    fn test_self_signed_cert_generation() {
        let cert = SelfSignedCert::generate_localhost().unwrap();
        assert!(!cert.cert_der.is_empty());
        assert!(!cert.key_der.is_empty());
        assert_eq!(cert.fingerprint.len(), 32);
    }

    #[test]
    fn test_load_root_cert_store_valid() {
        let ca = TestCa::generate().unwrap();
        let store = load_root_cert_store(&ca.cert_pem).unwrap();
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn test_load_root_cert_store_empty() {
        let result = load_root_cert_store(b"");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("No certificates"), "got: {}", err);
    }

    #[test]
    fn test_server_tls_config_with_client_auth() {
        let cert = SelfSignedCert::generate_localhost().unwrap();
        let ca = TestCa::generate().unwrap();
        let config = ServerTlsConfig::new(&cert, Some(&ca.cert_pem), true);
        assert!(config.is_ok());
    }

    #[test]
    fn test_server_tls_config_optional_client_auth() {
        let cert = SelfSignedCert::generate_localhost().unwrap();
        let ca = TestCa::generate().unwrap();
        let config = ServerTlsConfig::new(&cert, Some(&ca.cert_pem), false);
        assert!(config.is_ok());
    }

    #[test]
    fn test_server_tls_config_no_client_auth() {
        let cert = SelfSignedCert::generate_localhost().unwrap();
        let config = ServerTlsConfig::new(&cert, None, false);
        assert!(config.is_ok());
    }

    #[test]
    fn test_ca_issue_client_cert() {
        let ca = TestCa::generate().unwrap();
        let (cert_der, key_der) = ca.issue_client_cert("test-client").unwrap();
        assert!(!cert_der.as_ref().is_empty());
        assert!(!key_der.secret_der().is_empty());
    }

    #[test]
    fn test_client_tls_config_with_client_cert() {
        let ca = TestCa::generate().unwrap();
        let (cert, key) = ca.issue_client_cert("test-client").unwrap();
        let config = ClientTlsConfig::insecure_with_client_cert(cert, key);
        assert!(config.is_ok());
    }
}
