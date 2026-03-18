//! Service name generation utilities for test isolation.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Counter for generating unique names within the same millisecond.
static COUNTER: AtomicU32 = AtomicU32::new(0);

/// Generates a unique service name to avoid conflicts between parallel tests.
///
/// The generated name follows the pattern: `laic-test-{hex}` where hex is a
/// combination of timestamp and counter. This format is safe for Iceoryx2
/// service names (alphanumeric + hyphen only, reasonable length).
///
/// # Example
///
/// ```
/// use laic_test_utils::unique_service_name;
///
/// let name = unique_service_name();
/// assert!(name.starts_with("laic-test-"));
/// assert!(name.len() < 64); // Iceoryx2 has length limits
/// ```
pub fn unique_service_name() -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);

    // Use hex encoding for compact, safe characters
    format!("laic-test-{:x}{:04x}", timestamp, counter)
}

/// Generates a unique service name with a custom prefix.
///
/// The prefix should only contain alphanumeric characters and hyphens
/// to be compatible with Iceoryx2 service naming requirements.
///
/// # Example
///
/// ```
/// use laic_test_utils::unique_service_name_with_prefix;
///
/// let name = unique_service_name_with_prefix("echo");
/// assert!(name.starts_with("echo-"));
/// ```
pub fn unique_service_name_with_prefix(prefix: &str) -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);

    format!("{}-{:x}{:04x}", prefix, timestamp, counter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unique_service_name() {
        let name1 = unique_service_name();
        let name2 = unique_service_name();

        assert!(name1.starts_with("laic-test-"));
        assert!(name2.starts_with("laic-test-"));
        assert_ne!(name1, name2);
        // Verify safe characters only (alphanumeric + hyphen)
        assert!(name1.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'));
        // Verify reasonable length for Iceoryx2
        assert!(name1.len() < 64);
    }

    #[test]
    fn test_unique_service_name_with_prefix() {
        let name = unique_service_name_with_prefix("custom");
        assert!(name.starts_with("custom-"));
        assert!(name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'));
    }
}
