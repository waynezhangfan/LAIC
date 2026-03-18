//! Test timeout utilities.

use std::time::Duration;
use tokio::time::timeout;

/// Default timeout for cross-process tests (30 seconds).
pub const DEFAULT_TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Default timeout for process startup (10 seconds).
pub const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

/// A wrapper for test timeouts that provides better error messages.
pub struct TestTimeout {
    duration: Duration,
    description: String,
}

impl TestTimeout {
    /// Creates a new test timeout with the given duration and description.
    pub fn new(duration: Duration, description: impl Into<String>) -> Self {
        Self {
            duration,
            description: description.into(),
        }
    }

    /// Creates a default test timeout (30 seconds).
    pub fn default_test() -> Self {
        Self::new(DEFAULT_TEST_TIMEOUT, "test")
    }

    /// Creates a default startup timeout (10 seconds).
    pub fn default_startup() -> Self {
        Self::new(DEFAULT_STARTUP_TIMEOUT, "process startup")
    }

    /// Runs the given future with this timeout.
    ///
    /// # Errors
    ///
    /// Returns an error if the future times out.
    pub async fn run<F, T>(&self, future: F) -> Result<T, TimeoutError>
    where
        F: std::future::Future<Output = T>,
    {
        timeout(self.duration, future)
            .await
            .map_err(|_| TimeoutError {
                duration: self.duration,
                description: self.description.clone(),
            })
    }
}

/// Error returned when a test operation times out.
#[derive(Debug, thiserror::Error)]
#[error("timeout after {:?} waiting for {}", duration, description)]
pub struct TimeoutError {
    pub duration: Duration,
    pub description: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_timeout_success() {
        let timeout = TestTimeout::new(Duration::from_secs(1), "test");
        let result = timeout.run(async { 42 }).await;
        assert_eq!(result.unwrap(), 42);
    }

    #[tokio::test]
    async fn test_timeout_failure() {
        let timeout = TestTimeout::new(Duration::from_millis(10), "test");
        let result = timeout
            .run(async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                42
            })
            .await;
        assert!(result.is_err());
    }
}
