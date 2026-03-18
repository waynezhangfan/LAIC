//! Shared memory cleanup utilities.
//!
//! IMPORTANT: Destructive cleanup operations are opt-in only.
//! Set `LAIC_TEST_ALLOW_DESTRUCTIVE_CLEANUP=1` to enable file deletion.

use std::path::Path;
use tracing::{debug, info, warn};

/// Environment variable to enable destructive cleanup operations.
pub const DESTRUCTIVE_CLEANUP_ENV: &str = "LAIC_TEST_ALLOW_DESTRUCTIVE_CLEANUP";

/// Checks if destructive cleanup is allowed.
fn is_destructive_cleanup_allowed() -> bool {
    std::env::var(DESTRUCTIVE_CLEANUP_ENV)
        .map(|v| v == "1" || v.to_lowercase() == "true")
        .unwrap_or(false)
}

/// Cleans up shared memory resources for a given service name.
///
/// This function removes leftover shared memory files from previous
/// test runs that may have crashed or not cleaned up properly.
///
/// # Safety
///
/// This function only performs destructive operations if the environment
/// variable `LAIC_TEST_ALLOW_DESTRUCTIVE_CLEANUP=1` is set. Without this,
/// it will only log what would be cleaned up.
///
/// # Platform-specific behavior
///
/// - **Windows**: Cleans `c:\Temp\iceoryx2\` and `c:\Temp\iox2_*.shm_state`
/// - **Unix**: Cleans `/tmp/iceoryx2/`
pub fn cleanup_shm(service_name: Option<&str>) {
    if !is_destructive_cleanup_allowed() {
        debug!(
            "Destructive cleanup disabled. Set {}=1 to enable.",
            DESTRUCTIVE_CLEANUP_ENV
        );
        return;
    }

    if let Err(e) = cleanup_shm_inner(service_name) {
        warn!("Failed to cleanup shared memory: {}", e);
    }
}

fn cleanup_shm_inner(service_name: Option<&str>) -> std::io::Result<()> {
    let base_path = get_iceoryx2_path();

    if !base_path.exists() {
        debug!("Iceoryx2 path does not exist: {:?}", base_path);
        return Ok(());
    }

    info!("Cleaning up shared memory at: {:?}", base_path);

    // Clean services directory
    let services_path = base_path.join("services");
    if services_path.exists() {
        cleanup_directory(&services_path, service_name)?;
    }

    // Clean nodes directory
    let nodes_path = base_path.join("nodes");
    if nodes_path.exists() {
        cleanup_directory(&nodes_path, service_name)?;
    }

    // On Windows, also clean shm_state files in temp root
    #[cfg(windows)]
    {
        let temp_dir = std::path::PathBuf::from(r"c:\Temp");
        if temp_dir.exists() {
            cleanup_shm_state_files(&temp_dir, service_name)?;
        }
    }

    Ok(())
}

fn cleanup_directory(dir: &Path, service_name: Option<&str>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();

        // If a service name filter is provided, only delete matching files
        if let Some(name) = service_name {
            if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
                if !file_name.contains(name) {
                    continue;
                }
            }
        }

        if path.is_file() {
            debug!("Removing file: {:?}", path);
            std::fs::remove_file(&path)?;
        } else if path.is_dir() {
            debug!("Removing directory: {:?}", path);
            std::fs::remove_dir_all(&path)?;
        }
    }

    Ok(())
}

#[cfg(windows)]
fn cleanup_shm_state_files(temp_dir: &Path, service_name: Option<&str>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(temp_dir)? {
        let entry = entry?;
        let path = entry.path();

        if let Some(file_name) = path.file_name().and_then(|n| n.to_str()) {
            if file_name.starts_with("iox2_") && file_name.ends_with(".shm_state") {
                // If service name filter provided, skip non-matching files
                if let Some(name) = service_name {
                    if !file_name.contains(name) {
                        continue;
                    }
                }
                debug!("Removing shm_state file: {:?}", path);
                let _ = std::fs::remove_file(&path);
            }
        }
    }

    Ok(())
}

/// Gets the platform-specific iceoryx2 base path.
fn get_iceoryx2_path() -> std::path::PathBuf {
    #[cfg(windows)]
    {
        std::path::PathBuf::from(r"c:\Temp\iceoryx2")
    }

    #[cfg(not(windows))]
    {
        std::path::PathBuf::from("/tmp/iceoryx2")
    }
}

/// Cleans up all iceoryx2 resources.
///
/// # Warning
///
/// This is a destructive operation that requires `LAIC_TEST_ALLOW_DESTRUCTIVE_CLEANUP=1`.
/// Use with caution as it may affect other processes using iceoryx2.
pub fn cleanup_all_shm() {
    cleanup_shm(None);
}

/// Lists iceoryx2 resources without deleting them.
///
/// This is safe to call without the destructive cleanup environment variable.
pub fn list_shm_resources() -> Vec<String> {
    let mut resources = Vec::new();
    let base_path = get_iceoryx2_path();

    if !base_path.exists() {
        return resources;
    }

    // List services
    let services_path = base_path.join("services");
    if services_path.exists() {
        if let Ok(entries) = std::fs::read_dir(&services_path) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    resources.push(format!("service: {}", name));
                }
            }
        }
    }

    // List nodes
    let nodes_path = base_path.join("nodes");
    if nodes_path.exists() {
        if let Ok(entries) = std::fs::read_dir(&nodes_path) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    resources.push(format!("node: {}", name));
                }
            }
        }
    }

    resources
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_iceoryx2_path() {
        let path = get_iceoryx2_path();
        #[cfg(windows)]
        assert_eq!(path, std::path::PathBuf::from(r"c:\Temp\iceoryx2"));
        #[cfg(not(windows))]
        assert_eq!(path, std::path::PathBuf::from("/tmp/iceoryx2"));
    }

    #[test]
    fn test_cleanup_disabled_by_default() {
        // Without env var, cleanup should be a no-op
        assert!(!is_destructive_cleanup_allowed());
    }

    #[test]
    fn test_list_shm_resources_safe() {
        // This should be safe to call without any env vars
        let _ = list_shm_resources();
    }
}
