//! Transport layer - QUIC and TLS

pub mod quic;
pub mod tls;

pub use quic::{QuicClient, QuicError, QuicResult, QuicServer, QuicServerConfig};
pub use tls::{
    load_root_cert_store, peer_cert_fingerprint, ClientTlsConfig, SelfSignedCert, ServerTlsConfig,
    TlsError, TlsResult,
};

#[cfg(any(test, feature = "dangerous-insecure-tls"))]
pub use tls::TestCa;
