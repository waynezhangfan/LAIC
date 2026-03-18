//! Process management utilities for cross-process testing.

use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::time::sleep;
use tracing::{debug, info, warn};

/// Handle to a spawned test process.
pub struct ProcessHandle {
    child: Child,
    name: String,
}

impl ProcessHandle {
    /// Creates a new process handle.
    fn new(child: Child, name: String) -> Self {
        Self { child, name }
    }

    /// Returns the process ID.
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Returns the process name.
    pub fn name(&self) -> &str {
        &self.name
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
        info!("Killing process {} (pid: {})", self.name, self.child.id());
        self.child.kill()
    }

    /// Terminates the process gracefully (platform-specific).
    #[cfg(unix)]
    pub fn terminate(&self) -> std::io::Result<()> {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;

        let pid = Pid::from_raw(self.child.id() as i32);
        kill(pid, Signal::SIGTERM).map_err(std::io::Error::other)
    }

    /// Terminates the process gracefully (Windows version).
    #[cfg(windows)]
    pub fn terminate(&mut self) -> std::io::Result<()> {
        // On Windows, we use kill() as there's no direct SIGTERM equivalent
        self.child.kill()
    }
}

impl Drop for ProcessHandle {
    fn drop(&mut self) {
        if self.is_running() {
            warn!(
                "Process {} (pid: {}) still running on drop, killing",
                self.name,
                self.child.id()
            );
            let _ = self.kill();
            let _ = self.wait();
        }
    }
}

/// Spawns a provider process with the given service name.
///
/// # Arguments
///
/// * `service_name` - The unique service name for this provider
/// * `timeout_secs` - Optional timeout in seconds after which the provider exits
///
/// # Returns
///
/// A handle to the spawned process.
pub fn spawn_provider(
    service_name: &str,
    timeout_secs: Option<u64>,
) -> std::io::Result<ProcessHandle> {
    let exe_path = get_provider_exe_path()?;

    let mut cmd = Command::new(&exe_path);
    cmd.arg("--name").arg(service_name);

    if let Some(timeout) = timeout_secs {
        cmd.arg("--timeout").arg(timeout.to_string());
    }

    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    info!("Spawning provider with service name: {}", service_name);
    debug!("Provider executable: {:?}", exe_path);

    let child = cmd.spawn()?;
    Ok(ProcessHandle::new(
        child,
        format!("provider-{}", service_name),
    ))
}

/// Spawns a consumer process that connects to the given provider.
///
/// # Arguments
///
/// * `service_name` - The service name of the provider to connect to
/// * `message` - The message to send
/// * `timeout_secs` - Optional timeout in seconds
///
/// # Returns
///
/// A handle to the spawned process.
pub fn spawn_consumer(
    service_name: &str,
    message: &str,
    timeout_secs: Option<u64>,
) -> std::io::Result<ProcessHandle> {
    let exe_path = get_consumer_exe_path()?;

    let mut cmd = Command::new(&exe_path);
    cmd.arg("--name").arg(service_name);
    cmd.arg("--message").arg(message);

    if let Some(timeout) = timeout_secs {
        cmd.arg("--timeout").arg(timeout.to_string());
    }

    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    info!(
        "Spawning consumer for service: {} with message: {}",
        service_name, message
    );
    debug!("Consumer executable: {:?}", exe_path);

    let child = cmd.spawn()?;
    Ok(ProcessHandle::new(
        child,
        format!("consumer-{}", service_name),
    ))
}

/// Waits for a provider to be ready using a simple delay-based approach.
///
/// This function waits for a fixed startup delay and verifies the process is still running.
/// For more robust ready detection, use stdout parsing with PROVIDER_READY marker.
pub async fn wait_for_provider_ready(
    handle: &mut ProcessHandle,
    timeout: Duration,
) -> Result<(), crate::timeout::TimeoutError> {
    // Use a simple delay-based approach
    // The actual ready detection via stdout is done in spawn_provider_and_wait in tests
    let startup_delay = Duration::from_millis(500).min(timeout);
    sleep(startup_delay).await;

    if !handle.is_running() {
        return Err(crate::timeout::TimeoutError {
            duration: timeout,
            description: format!("provider {} exited unexpectedly", handle.name()),
        });
    }

    Ok(())
}

/// Gets the path to the provider executable.
fn get_provider_exe_path() -> std::io::Result<std::path::PathBuf> {
    // Look for the executable in target/debug or target/release
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().unwrap());

    // Navigate to workspace root
    let workspace_root = manifest_dir
        .ancestors()
        .find(|p| p.join("Cargo.toml").exists() && p.join("crates").exists())
        .map(|p| p.to_path_buf())
        .unwrap_or(manifest_dir);

    let exe_name = if cfg!(windows) {
        "provider.exe"
    } else {
        "provider"
    };

    // Try debug first, then release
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
                "Provider executable not found. Run 'cargo build -p hello-skill' first. Searched: {:?}, {:?}",
                debug_path, release_path
            ),
        ))
    }
}

/// Gets the path to the consumer executable.
fn get_consumer_exe_path() -> std::io::Result<std::path::PathBuf> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().unwrap());

    let workspace_root = manifest_dir
        .ancestors()
        .find(|p| p.join("Cargo.toml").exists() && p.join("crates").exists())
        .map(|p| p.to_path_buf())
        .unwrap_or(manifest_dir);

    let exe_name = if cfg!(windows) {
        "consumer.exe"
    } else {
        "consumer"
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
                "Consumer executable not found. Run 'cargo build -p hello-skill' first. Searched: {:?}, {:?}",
                debug_path, release_path
            ),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_exe_paths() {
        // These tests just verify the path logic doesn't panic
        // The actual executables may not exist in all test environments
        let _ = get_provider_exe_path();
        let _ = get_consumer_exe_path();
    }
}
