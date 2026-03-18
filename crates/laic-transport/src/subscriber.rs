//! LAIC Subscriber - Zero-copy message receiving
//!
//! Provides a subscriber abstraction for receiving messages via shared memory.

use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::sample::Sample;
use laic_core::{LaicError, Result, TransportError};
use std::time::Duration;
use tracing::{debug, instrument, trace};

use crate::node::LaicNode;
use crate::service::{ServiceName, ShmSafe};

/// LAIC Subscriber - receives messages via zero-copy shared memory.
///
/// The subscriber uses Iceoryx2's sample-based API to achieve zero-copy
/// message receiving. Messages are read directly from shared memory
/// without any copying.
pub struct LaicSubscriber<T: ShmSafe + Default> {
    inner: Subscriber<ipc::Service, T, ()>,
    service_name: ServiceName,
}

impl<T: ShmSafe + Default> LaicSubscriber<T> {
    /// Create a new subscriber for the given service.
    #[instrument(level = "debug", skip(node), fields(service_name = %service_name))]
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        debug!(service_name = %service_name, "Creating subscriber");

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

        let subscriber = service.subscriber_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::SubscriberCreation(format!(
                "Failed to create subscriber for '{}': {:?}",
                service_name, e
            )))
        })?;

        debug!(service_name = %service_name, "Subscriber created successfully");

        Ok(Self {
            inner: subscriber,
            service_name,
        })
    }

    /// Try to receive a sample without blocking.
    ///
    /// Returns `Ok(Some(sample))` if a message is available,
    /// `Ok(None)` if no message is available,
    /// or an error if receiving failed.
    ///
    /// The returned sample provides zero-copy access to the data
    /// in shared memory.
    #[instrument(level = "trace", skip(self))]
    pub fn try_receive(&self) -> Result<Option<Sample<ipc::Service, T, ()>>> {
        trace!(service_name = %self.service_name, "Trying to receive");
        self.inner.receive().map_err(|e| {
            LaicError::Transport(TransportError::Receive(format!(
                "Failed to receive on '{}': {:?}",
                self.service_name, e
            )))
        })
    }

    /// Receive a sample, blocking until one is available or timeout expires.
    ///
    /// This polls the subscriber at regular intervals until a message
    /// arrives or the timeout is reached.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait for a message
    ///
    /// # Returns
    /// * `Ok(Some(sample))` - A message was received
    /// * `Ok(None)` - Timeout expired without receiving a message
    /// * `Err(_)` - An error occurred
    #[instrument(level = "debug", skip(self))]
    pub fn receive_blocking(
        &self,
        timeout: Duration,
    ) -> Result<Option<Sample<ipc::Service, T, ()>>> {
        debug!(service_name = %self.service_name, timeout_ms = timeout.as_millis(), "Blocking receive");

        let poll_interval = Duration::from_micros(100);
        let start = std::time::Instant::now();

        loop {
            if let Some(sample) = self.try_receive()? {
                return Ok(Some(sample));
            }

            if start.elapsed() >= timeout {
                return Ok(None);
            }

            std::thread::sleep(poll_interval);
        }
    }

    /// Create an iterator over received samples.
    ///
    /// The iterator yields samples as they become available,
    /// returning `None` when no more samples are currently available.
    pub fn iter(&self) -> SubscriberIter<'_, T> {
        SubscriberIter { subscriber: self }
    }

    /// Get the service name this subscriber is associated with.
    pub fn service_name(&self) -> &ServiceName {
        &self.service_name
    }
}

impl<T: ShmSafe + Default> std::fmt::Debug for LaicSubscriber<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaicSubscriber")
            .field("service_name", &self.service_name)
            .field("type", &std::any::type_name::<T>())
            .finish()
    }
}

/// Iterator over received samples.
pub struct SubscriberIter<'a, T: ShmSafe + Default> {
    subscriber: &'a LaicSubscriber<T>,
}

impl<'a, T: ShmSafe + Default> Iterator for SubscriberIter<'a, T> {
    type Item = Result<Sample<ipc::Service, T, ()>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.subscriber.try_receive() {
            Ok(Some(sample)) => Some(Ok(sample)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}
