//! LAIC Gateway binary
//!
//! Bridges remote QUIC clients to local iceoryx2 providers.
//!
//! Configuration priority (highest wins):
//! 1. CLI flags
//! 2. Environment variables (`LAIC_GATEWAY_*`)
//! 3. TOML config file (`--config <path>`)
//! 4. Built-in defaults

use clap::Parser;
use laic_gateway::config::GatewayConfig;
use laic_gateway::server::Gateway;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tokio::signal;
use tracing::{error, info, warn};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

/// LAIC Gateway - Remote access to local providers
#[derive(Parser, Debug)]
#[command(name = "laic-gateway")]
#[command(about = "LAIC Gateway server for remote provider access")]
struct Args {
    /// Path to TOML configuration file
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Bind address (overrides config file)
    #[arg(short, long)]
    bind: Option<SocketAddr>,

    /// Maximum concurrent connections (overrides config file)
    #[arg(short, long)]
    max_connections: Option<u32>,

    /// Idle timeout in seconds (overrides config file)
    #[arg(long)]
    idle_timeout: Option<u64>,

    /// Cleanup interval in seconds (overrides config file)
    #[arg(long)]
    cleanup_interval: Option<u64>,

    /// Graceful shutdown timeout in seconds (overrides config file)
    #[arg(long)]
    shutdown_timeout: Option<u64>,

    /// Prometheus metrics endpoint bind address (e.g. "127.0.0.1:9090").
    /// Requires the `prometheus` feature flag.
    #[arg(long)]
    metrics_bind: Option<SocketAddr>,

    /// Path to PEM-encoded CA certificate for client verification (mTLS).
    /// When set, the gateway verifies client certificates signed by this CA.
    #[arg(long)]
    client_ca: Option<PathBuf>,

    /// Require a valid client certificate for mTLS.
    /// Only effective when --client-ca is also set.
    #[arg(long)]
    require_client_cert: bool,

    /// Enable verbose logging
    #[arg(short, long)]
    verbose: bool,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();

    // Initialize logging
    let filter = if args.verbose {
        EnvFilter::new("debug")
    } else {
        EnvFilter::new("info")
    };

    tracing_subscriber::registry()
        .with(fmt::layer())
        .with(filter)
        .init();

    // Build configuration: file → env → CLI
    let mut config = match &args.config {
        Some(path) => match GatewayConfig::from_toml_file(path) {
            Ok(c) => {
                info!(path = %path.display(), "Loaded configuration file");
                c
            }
            Err(e) => {
                error!("Failed to load config file {}: {}", path.display(), e);
                std::process::exit(1);
            }
        },
        None => GatewayConfig::default(),
    };

    // Apply environment variable overrides
    config.apply_env_overrides();

    // Apply CLI flag overrides (highest priority)
    if let Some(bind) = args.bind {
        config.bind_addr = bind;
    }
    if let Some(max) = args.max_connections {
        config.max_connections = max;
    }
    if let Some(secs) = args.idle_timeout {
        config.idle_timeout = Duration::from_secs(secs);
    }
    if let Some(secs) = args.cleanup_interval {
        config.cleanup_interval = Duration::from_secs(secs);
    }
    if let Some(secs) = args.shutdown_timeout {
        config.shutdown_timeout = Duration::from_secs(secs);
    }
    if let Some(addr) = args.metrics_bind {
        config.metrics_bind = Some(addr);
    }
    if let Some(path) = args.client_ca {
        config.tls.client_ca_path = Some(path);
    }
    if args.require_client_cert {
        config.tls.require_client_cert = true;
    }

    // Register metric descriptions before any metrics are emitted.
    laic_gateway::server::metrics::describe_metrics();

    // Start optional Prometheus exporter
    #[cfg(feature = "prometheus")]
    if let Some(metrics_addr) = config.metrics_bind {
        match start_prometheus_endpoint(metrics_addr) {
            Ok(()) => info!("  Metrics: http://{}/metrics", metrics_addr),
            Err(e) => {
                error!("Failed to start metrics endpoint: {}", e);
                std::process::exit(1);
            }
        }
    }
    #[cfg(not(feature = "prometheus"))]
    if config.metrics_bind.is_some() {
        warn!("metrics_bind is set but the `prometheus` feature is not enabled; ignoring");
    }

    info!("Starting LAIC Gateway");
    info!("  Bind address: {}", config.bind_addr);
    info!("  Max connections: {}", config.max_connections);
    info!("  Shutdown timeout: {:?}", config.shutdown_timeout);

    if config.tls.use_file_certs() {
        info!(
            "  TLS: file-based (cert={}, key={})",
            config.tls.cert_path.as_ref().unwrap().display(),
            config.tls.key_path.as_ref().unwrap().display()
        );
    } else {
        info!("  TLS: self-signed (development mode)");
    }

    if config.tls.has_client_ca() {
        info!(
            "  mTLS: enabled (CA={}, required={})",
            config.tls.client_ca_path.as_ref().unwrap().display(),
            config.tls.require_client_cert
        );
    } else {
        info!("  mTLS: disabled");
    }

    // Create and start gateway
    let gateway = Gateway::new(config.clone());

    if let Err(e) = gateway.start().await {
        error!("Failed to start gateway: {}", e);
        std::process::exit(1);
    }

    // Print ready marker for test harness (explicit flush for piped stdout)
    println!("GATEWAY_READY");
    std::io::stdout().flush().ok();

    // Run gateway with graceful shutdown
    tokio::select! {
        result = gateway.run() => {
            if let Err(e) = result {
                error!("Gateway error: {}", e);
            }
        }
        _ = shutdown_signal() => {
            info!("Shutdown signal received, waiting up to {:?} for in-flight requests...",
                  config.shutdown_timeout);
        }
    }

    // Graceful shutdown with timeout
    let shutdown_result = tokio::time::timeout(config.shutdown_timeout, gateway.stop()).await;

    if shutdown_result.is_err() {
        warn!("Shutdown timeout exceeded, forcing stop");
        gateway.stop().await;
    }

    info!("Gateway stopped");
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("Failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("Failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

/// Install the Prometheus metrics exporter.
///
/// The exporter spawns its own HTTP server that serves `/metrics` at the
/// given address.  It keeps running for the lifetime of the process.
#[cfg(feature = "prometheus")]
fn start_prometheus_endpoint(addr: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
    use metrics_exporter_prometheus::PrometheusBuilder;

    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()?;

    Ok(())
}
