//! LAIC Publisher - Zero-copy message publishing
//!
//! Provides a publisher abstraction for sending messages via shared memory.

use iceoryx2::port::publisher::Publisher;
use iceoryx2::prelude::*;
use iceoryx2::sample_mut::SampleMut;
use laic_core::{LaicError, Result, TransportError};
use tracing::{debug, instrument, trace};

use crate::node::LaicNode;
use crate::service::{ServiceName, ShmSafe};

/// LAIC Publisher - sends messages via zero-copy shared memory.
///
/// The publisher uses Iceoryx2's loan-based API to achieve zero-copy
/// message passing. Messages are written directly into shared memory
/// and made available to subscribers without any copying.
pub struct LaicPublisher<T: ShmSafe + Default> {
    inner: Publisher<ipc::Service, T, ()>,
    service_name: ServiceName,
}

impl<T: ShmSafe + Default> LaicPublisher<T> {
    /// Create a new publisher for the given service.
    #[instrument(level = "debug", skip(node), fields(service_name = %service_name))]
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        debug!(service_name = %service_name, "Creating publisher");

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .publish_subscribe::<T>()
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to open service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let publisher = service.publisher_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::PublisherCreation(format!(
                "Failed to create publisher for '{}': {:?}",
                service_name, e
            )))
        })?;

        debug!(service_name = %service_name, "Publisher created successfully");

        Ok(Self {
            inner: publisher,
            service_name,
        })
    }

    /// Loan a sample from shared memory for zero-copy writing.
    ///
    /// Returns a mutable reference to initialized memory in the shared
    /// memory segment. Modify the sample as needed, then call `send()`
    /// to publish it.
    ///
    /// # Errors
    /// Returns `LoanFailed` if no slots are available in the shared memory.
    ///
    /// # Example
    /// ```ignore
    /// let mut sample = publisher.loan()?;
    /// sample.payload_mut().value = 42;
    /// publisher.send(sample)?;
    /// ```
    #[instrument(level = "trace", skip(self))]
    pub fn loan(&self) -> Result<SampleMut<ipc::Service, T, ()>> {
        trace!(service_name = %self.service_name, "Loaning sample");
        self.inner
            .loan()
            .map_err(|_| LaicError::Transport(TransportError::LoanFailed))
    }

    /// Send a loaned sample to all subscribers.
    ///
    /// This is a zero-copy operation - the sample is already in shared
    /// memory, so sending just updates metadata to make it visible.
    #[instrument(level = "trace", skip(self, sample))]
    pub fn send(&self, sample: SampleMut<ipc::Service, T, ()>) -> Result<()> {
        trace!(service_name = %self.service_name, "Sending sample");
        sample.send().map_err(|e| {
            LaicError::Transport(TransportError::Send(format!(
                "Failed to send on '{}': {:?}",
                self.service_name, e
            )))
        })?;
        Ok(())
    }

    /// Convenience method to publish data in one call.
    ///
    /// This loans a sample, copies the data into it, and sends it.
    /// For maximum performance with large payloads, use `loan()`
    /// and `send()` separately to write directly into shared memory.
    #[instrument(level = "debug", skip(self, data))]
    pub fn publish(&self, data: T) -> Result<()> {
        debug!(service_name = %self.service_name, "Publishing data");
        let mut sample = self.loan()?;
        *sample.payload_mut() = data;
        self.send(sample)
    }

    /// Get the service name this publisher is associated with.
    pub fn service_name(&self) -> &ServiceName {
        &self.service_name
    }
}

impl<T: ShmSafe + Default> std::fmt::Debug for LaicPublisher<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaicPublisher")
            .field("service_name", &self.service_name)
            .field("type", &std::any::type_name::<T>())
            .finish()
    }
}
