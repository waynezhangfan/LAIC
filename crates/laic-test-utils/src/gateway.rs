//! Gateway process management utilities for cross-process testing.

use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::timeout;
use tracing::{debug, info, warn};

/// Handle to a spawned gateway process.
pub struct GatewayHandle {
    child: Child,
    bind_addr: SocketAddr,
}

impl GatewayHandle {
    /// Creates a new gateway handle.
    fn new(child: Child, bind_addr: SocketAddr) -> Self {
        Self { child, bind_addr }
    }

    /// Returns the process ID.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Returns the bind address.
    pub fn bind_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    /// Checks if the process is still running.
    pub fn is_running(&mut self) -> bool {
        self.child.try_wait().ok().flatten().is_none()
    }

    /// Waits for the process to exit.
    pub fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        self.child.wait()
    }

    /// Kills the process.
    pub fn kill(&mut self) -> std::io::Result<()> {
        info!("Killing gateway (pid: {})", self.child.id());
        self.child.kill()
    }

    /// Terminates the process gracefully.
    #[cfg(windows)]
    pub fn terminate(&mut self) -> std::io::Result<()> {
        self.child.kill()
    }

    #[cfg(unix)]
    pub fn terminate(&self) -> std::io::Result<()> {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;

        let pid = Pid::from_raw(self.child.id() as i32);
        kill(pid, Signal::SIGTERM).map_err(std::io::Error::other)
    }
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        if self.is_running() {
            warn!(
                "Gateway (pid: {}) still running on drop, killing",
                self.child.id()
            );
            let _ = self.kill();
            let _ = self.wait();
        }
    }
}

/// Spawns a gateway process with the given bind address.
///
/// # Arguments
///
/// * `bind_addr` - The address to bind the gateway to
/// * `verbose` - Enable verbose logging
///
/// # Returns
///
/// A handle to the spawned process.
pub fn spawn_gateway(bind_addr: SocketAddr, verbose: bool) -> std::io::Result<GatewayHandle> {
    let exe_path = get_gateway_exe_path()?;

    let mut cmd = Command::new(&exe_path);
    cmd.arg("--bind").arg(bind_addr.to_string());

    if verbose {
        cmd.arg("--verbose");
        cmd.stderr(Stdio::inherit()); // Show gateway logs when verbose
    } else {
        cmd.stderr(Stdio::null());
    }

    cmd.stdout(Stdio::piped());

    info!("Spawning gateway at {}", bind_addr);
    debug!("Gateway executable: {:?}", exe_path);

    let child = cmd.spawn()?;
    Ok(GatewayHandle::new(child, bind_addr))
}

/// Waits for the gateway to be ready by looking for GATEWAY_READY marker.
///
/// Uses async I/O to ensure timeout works correctly even if the process hangs.
/// After finding GATEWAY_READY, spawns a background thread to drain stdout
/// to prevent broken pipe errors in the gateway process.
pub async fn wait_for_gateway_ready(
    handle: &mut GatewayHandle,
    wait_timeout: Duration,
) -> Result<(), crate::timeout::TimeoutError> {
    let stdout = handle
        .child
        .stdout
        .take()
        .ok_or_else(|| crate::timeout::TimeoutError {
            duration: wait_timeout,
            description: "No stdout available".to_string(),
        })?;

    // Convert std::process::ChildStdout to tokio::process::ChildStdout for async I/O
    let stdout = tokio::process::ChildStdout::from_std(stdout).map_err(|e| {
        crate::timeout::TimeoutError {
            duration: wait_timeout,
            description: format!("Failed to convert stdout to async: {}", e),
        }
    })?;

    let reader = BufReader::new(stdout);
    let mut lines = reader.lines();

    let ready_future = async {
        while let Some(line) =
            lines
                .next_line()
                .await
                .map_err(|e| crate::timeout::TimeoutError {
                    duration: wait_timeout,
                    description: format!("Read error: {}", e),
                })?
        {
            debug!("Gateway output: {}", line);
            if line.contains("GATEWAY_READY") {
                return Ok(lines);
            }
        }
        Err(crate::timeout::TimeoutError {
            duration: wait_timeout,
            description: "Gateway exited without GATEWAY_READY".to_string(),
        })
    };

    let lines =
        timeout(wait_timeout, ready_future)
            .await
            .map_err(|_| crate::timeout::TimeoutError {
                duration: wait_timeout,
                description: "Timeout waiting for GATEWAY_READY".to_string(),
            })??;

    // Spawn a background task to drain remaining stdout to prevent broken pipe
    tokio::spawn(async move {
        let mut lines = lines;
        while let Ok(Some(_)) = lines.next_line().await {
            // Discard any additional output
        }
    });

    Ok(())
}

/// Gets the path to the gateway executable.
fn get_gateway_exe_path() -> std::io::Result<std::path::PathBuf> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().unwrap());

    let workspace_root = manifest_dir
        .ancestors()
        .find(|p| p.join("Cargo.toml").exists() && p.join("crates").exists())
        .map(|p| p.to_path_buf())
        .unwrap_or(manifest_dir);

    let exe_name = if cfg!(windows) {
        "laic-gateway.exe"
    } else {
        "laic-gateway"
    };

    let debug_path = workspace_root.join("target/debug").join(exe_name);
    let release_path = workspace_root.join("target/release").join(exe_name);

    if debug_path.exists() {
        Ok(debug_path)
    } else if release_path.exists() {
        Ok(release_path)
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "Gateway executable not found. Run 'cargo build -p laic-gateway' first. Searched: {:?}, {:?}",
                debug_path, release_path
            ),
        ))
    }
}
