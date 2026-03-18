//! LAIC Event - Event notification mechanism
//!
//! Provides event-based notification for signaling between processes.

use iceoryx2::port::listener::Listener;
use iceoryx2::port::notifier::Notifier;
use iceoryx2::prelude::*;
use laic_core::{LaicError, Result, TransportError};
use std::time::Duration;
use tracing::{debug, instrument, trace};

use crate::node::LaicNode;
use crate::service::ServiceName;

/// LAIC Notifier - sends event notifications.
///
/// Used to signal events to listeners without transferring data.
/// Useful for wakeup signals, shutdown notifications, etc.
pub struct LaicNotifier {
    inner: Notifier<ipc::Service>,
    service_name: ServiceName,
}

impl LaicNotifier {
    /// Create a new notifier for the given event service.
    #[instrument(level = "debug", skip(node), fields(service_name = %service_name))]
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        debug!(service_name = %service_name, "Creating notifier");

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .event()
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to open event service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let notifier = service.notifier_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::ServiceCreation(format!(
                "Failed to create notifier for '{}': {:?}",
                service_name, e
            )))
        })?;

        debug!(service_name = %service_name, "Notifier created successfully");

        Ok(Self {
            inner: notifier,
            service_name,
        })
    }

    /// Send a notification to all listeners.
    #[instrument(level = "trace", skip(self))]
    pub fn notify(&self) -> Result<()> {
        trace!(service_name = %self.service_name, "Sending notification");
        self.inner.notify().map_err(|e| {
            LaicError::Transport(TransportError::Send(format!(
                "Failed to notify on '{}': {:?}",
                self.service_name, e
            )))
        })?;
        Ok(())
    }

    /// Send a notification with a specific event ID.
    #[instrument(level = "trace", skip(self))]
    pub fn notify_with_id(&self, id: EventId) -> Result<()> {
        trace!(service_name = %self.service_name, event_id = ?id, "Sending notification with ID");
        self.inner.notify_with_custom_event_id(id).map_err(|e| {
            LaicError::Transport(TransportError::Send(format!(
                "Failed to notify with ID on '{}': {:?}",
                self.service_name, e
            )))
        })?;
        Ok(())
    }

    /// Get the service name.
    pub fn service_name(&self) -> &ServiceName {
        &self.service_name
    }
}

impl std::fmt::Debug for LaicNotifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaicNotifier")
            .field("service_name", &self.service_name)
            .finish()
    }
}

/// LAIC Listener - receives event notifications.
///
/// Used to wait for events from notifiers.
pub struct LaicListener {
    inner: Listener<ipc::Service>,
    service_name: ServiceName,
}

impl LaicListener {
    /// Create a new listener for the given event service.
    #[instrument(level = "debug", skip(node), fields(service_name = %service_name))]
    pub fn new(node: &LaicNode, service_name: ServiceName) -> Result<Self> {
        debug!(service_name = %service_name, "Creating listener");

        let service = node
            .inner()
            .service_builder(&service_name.inner().clone())
            .event()
            .open_or_create()
            .map_err(|e| {
                LaicError::Transport(TransportError::ServiceCreation(format!(
                    "Failed to open event service '{}': {:?}",
                    service_name, e
                )))
            })?;

        let listener = service.listener_builder().create().map_err(|e| {
            LaicError::Transport(TransportError::ServiceCreation(format!(
                "Failed to create listener for '{}': {:?}",
                service_name, e
            )))
        })?;

        debug!(service_name = %service_name, "Listener created successfully");

        Ok(Self {
            inner: listener,
            service_name,
        })
    }

    /// Try to receive an event without blocking.
    ///
    /// Returns `Ok(Some(event_id))` if an event is available,
    /// `Ok(None)` if no event is available.
    #[instrument(level = "trace", skip(self))]
    pub fn try_wait(&self) -> Result<Option<EventId>> {
        trace!(service_name = %self.service_name, "Trying to receive event");

        // Use try_wait_one to get a single event without blocking
        match self.inner.try_wait_one() {
            Ok(Some(event_id)) => Ok(Some(event_id)),
            Ok(None) => Ok(None),
            Err(e) => Err(LaicError::Transport(TransportError::Receive(format!(
                "Failed to receive event on '{}': {:?}",
                self.service_name, e
            )))),
        }
    }

    /// Wait for an event with timeout.
    ///
    /// Returns `Ok(Some(event_id))` if an event is received,
    /// `Ok(None)` if timeout expires without receiving an event.
    #[instrument(level = "debug", skip(self))]
    pub fn wait(&self, timeout: Duration) -> Result<Option<EventId>> {
        debug!(service_name = %self.service_name, timeout_ms = timeout.as_millis(), "Waiting for event");

        let poll_interval = Duration::from_micros(100);
        let start = std::time::Instant::now();

        loop {
            if let Some(event_id) = self.try_wait()? {
                return Ok(Some(event_id));
            }

            if start.elapsed() >= timeout {
                return Ok(None);
            }

            std::thread::sleep(poll_interval);
        }
    }

    /// Get the service name.
    pub fn service_name(&self) -> &ServiceName {
        &self.service_name
    }
}

impl std::fmt::Debug for LaicListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaicListener")
            .field("service_name", &self.service_name)
            .finish()
    }
}
