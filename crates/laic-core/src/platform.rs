//! Platform-specific utilities and abstractions
//!
//! This module provides platform-specific functionality for LAIC,
//! including path handling, permission checks, and shared memory paths.

use std::path::PathBuf;

/// Get the platform-specific shared memory path prefix
#[cfg(target_os = "windows")]
pub fn shm_path_prefix() -> &'static str {
    "Global\\"
}

/// Get the platform-specific shared memory path prefix
#[cfg(not(target_os = "windows"))]
pub fn shm_path_prefix() -> &'static str {
    "/dev/shm/"
}

/// Get the platform-specific temporary directory for LAIC
pub fn laic_temp_dir() -> PathBuf {
    let base = std::env::temp_dir();
    base.join("laic")
}

/// Check if the current process has elevated privileges
#[cfg(target_os = "windows")]
pub fn is_elevated() -> bool {
    use std::ffi::c_void;
    use std::mem;
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::Security::{
        GetTokenInformation, TokenElevation, TOKEN_ELEVATION, TOKEN_QUERY,
    };
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

    unsafe {
        let mut token: HANDLE = std::ptr::null_mut();
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return false;
        }
        let mut elevation = TOKEN_ELEVATION { TokenIsElevated: 0 };
        let mut size = mem::size_of::<TOKEN_ELEVATION>() as u32;
        let ok = GetTokenInformation(
            token,
            TokenElevation,
            &mut elevation as *mut TOKEN_ELEVATION as *mut c_void,
            size,
            &mut size,
        );
        CloseHandle(token);
        ok != 0 && elevation.TokenIsElevated != 0
    }
}

/// Check if the current process has elevated privileges
#[cfg(not(target_os = "windows"))]
pub fn is_elevated() -> bool {
    // On Unix, check if running as root
    unsafe { libc::geteuid() == 0 }
}

/// Get the current platform name
pub fn platform_name() -> &'static str {
    #[cfg(target_os = "windows")]
    {
        "windows"
    }
    #[cfg(target_os = "linux")]
    {
        "linux"
    }
    #[cfg(target_os = "macos")]
    {
        "macos"
    }
    #[cfg(not(any(target_os = "windows", target_os = "linux", target_os = "macos")))]
    {
        "unknown"
    }
}

/// Check if the current platform is supported
pub fn is_supported_platform() -> bool {
    matches!(platform_name(), "windows" | "linux")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_platform_name() {
        let name = platform_name();
        // Should be one of the known platforms
        assert!(["windows", "linux", "macos", "unknown"].contains(&name));
    }

    #[test]
    fn test_is_supported_platform() {
        // Windows and Linux are supported
        #[cfg(any(target_os = "windows", target_os = "linux"))]
        assert!(is_supported_platform());
    }

    #[test]
    fn test_laic_temp_dir() {
        let temp_dir = laic_temp_dir();
        assert!(temp_dir.ends_with("laic"));
    }

    #[test]
    fn test_shm_path_prefix() {
        let prefix = shm_path_prefix();
        #[cfg(target_os = "windows")]
        assert_eq!(prefix, "Global\\");
        #[cfg(not(target_os = "windows"))]
        assert_eq!(prefix, "/dev/shm/");
    }

    #[test]
    #[cfg(target_os = "windows")]
    fn test_windows_specific() {
        assert_eq!(platform_name(), "windows");
        assert!(is_supported_platform());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn test_linux_specific() {
        assert_eq!(platform_name(), "linux");
        assert!(is_supported_platform());
    }

    #[test]
    fn test_is_elevated() {
        // Just verify it doesn't panic
        let _ = is_elevated();
    }
}
