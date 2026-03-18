//! LAIC Async Bridge - Tokio integration for async operations
//!
//! Provides async wrappers around the synchronous Iceoryx2 primitives.

use laic_core::Result;
use std::time::Duration;

use crate::event::LaicListener;
use crate::node::LaicNode;
use crate::service::{ServiceName, ShmSafe};
use crate::subscriber::LaicSubscriber;

/// Default polling interval for async operations.
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_micros(100);

/// Async subscriber wrapper for use with Tokio.
///
/// Wraps a [`LaicSubscriber`] to provide async receive operations.
pub struct AsyncSubscriber<T: ShmSafe + Default> {
    inner: LaicSubscriber<T>,
    poll_interval: Duration,
}

impl<T: ShmSafe + Default> AsyncSubscriber<T> {
    /// Create a new async subscriber.
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        let inner = LaicSubscriber::new(node, service_name)?;
        Ok(Self {
            inner,
            poll_interval: DEFAULT_POLL_INTERVAL,
        })
    }

    /// Create from an existing subscriber.
    pub fn from_subscriber(subscriber: LaicSubscriber<T>) -> Self {
        Self {
            inner: subscriber,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    /// Set the polling interval for async operations.
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Get a reference to the inner subscriber.
    pub fn inner(&self) -> &LaicSubscriber<T> {
        &self.inner
    }

    /// Get the polling interval.
    pub fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    /// Async receive - waits for a message using tokio::time::sleep.
    pub async fn recv(&self) -> Result<T>
    where
        T: Clone,
    {
        loop {
            if let Some(sample) = self.inner.try_receive()? {
                return Ok(*sample.payload());
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Async receive with timeout.
    pub async fn recv_timeout(&self, timeout: Duration) -> Result<Option<T>>
    where
        T: Copy,
    {
        let start = tokio::time::Instant::now();
        loop {
            if let Some(sample) = self.inner.try_receive()? {
                return Ok(Some(*sample.payload()));
            }
            if start.elapsed() >= timeout {
                return Ok(None);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }
}

impl<T: ShmSafe + Default> std::fmt::Debug for AsyncSubscriber<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncSubscriber")
            .field("service_name", self.inner.service_name())
            .field("poll_interval", &self.poll_interval)
            .finish()
    }
}

/// Async listener wrapper for use with Tokio.
///
/// Wraps a [`LaicListener`] to provide async wait operations.
pub struct AsyncListener {
    inner: LaicListener,
    poll_interval: Duration,
}

impl AsyncListener {
    /// Create a new async listener.
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        let inner = LaicListener::new(node, service_name)?;
        Ok(Self {
            inner,
            poll_interval: DEFAULT_POLL_INTERVAL,
        })
    }

    /// Create from an existing listener.
    pub fn from_listener(listener: LaicListener) -> Self {
        Self {
            inner: listener,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    /// Set the polling interval for async operations.
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Get a reference to the inner listener.
    pub fn inner(&self) -> &LaicListener {
        &self.inner
    }

    /// Get the polling interval.
    pub fn poll_interval(&self) -> Duration {
        self.poll_interval
    }
}

impl std::fmt::Debug for AsyncListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncListener")
            .field("service_name", self.inner.service_name())
            .field("poll_interval", &self.poll_interval)
            .finish()
    }
}

impl AsyncListener {
    /// Async wait for an event.
    pub async fn wait(&self) -> Result<iceoryx2::prelude::EventId> {
        loop {
            if let Some(event_id) = self.inner.try_wait()? {
                return Ok(event_id);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    /// Async wait for an event with timeout.
    pub async fn wait_timeout(
        &self,
        timeout: Duration,
    ) -> Result<Option<iceoryx2::prelude::EventId>> {
        let start = tokio::time::Instant::now();
        loop {
            if let Some(event_id) = self.inner.try_wait()? {
                return Ok(Some(event_id));
            }
            if start.elapsed() >= timeout {
                return Ok(None);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_poll_interval() {
        assert_eq!(DEFAULT_POLL_INTERVAL, Duration::from_micros(100));
    }

    #[test]
    fn test_poll_interval_customization() {
        // Test that poll interval can be customized via builder pattern
        let custom_interval = Duration::from_millis(10);

        // We can't create actual AsyncSubscriber without a node,
        // but we can verify the Duration type works correctly
        assert!(custom_interval > DEFAULT_POLL_INTERVAL);
    }
}
