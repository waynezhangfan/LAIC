//! LAIC Node - Iceoryx2 node management
//!
//! Provides a wrapper around Iceoryx2 Node for LAIC applications.

use iceoryx2::prelude::*;
use laic_core::{LaicError, Result, TransportError};
use tracing::{debug, info, instrument};

/// LAIC Node - the entry point for all IPC operations.
///
/// A node represents a participant in the LAIC network. Each process
/// should typically create one node and use it to create services,
/// publishers, and subscribers.
pub struct LaicNode {
    inner: Node<ipc::Service>,
    name: String,
}

impl LaicNode {
    /// Create a new LAIC node with the given name.
    ///
    /// # Arguments
    /// * `name` - A unique name for this node
    ///
    /// # Errors
    /// Returns an error if node creation fails (e.g., RouDi not running)
    #[instrument(level = "debug", skip_all, fields(node_name = %name))]
    pub fn new(name: &str) -> Result<Self> {
        Self::builder().name(name).build()
    }

    /// Create a builder for configuring a new node.
    pub fn builder() -> LaicNodeBuilder {
        LaicNodeBuilder::default()
    }

    /// Get the node name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get a reference to the inner Iceoryx2 node.
    pub(crate) fn inner(&self) -> &Node<ipc::Service> {
        &self.inner
    }

    /// Wait for the node to be signaled to shut down.
    ///
    /// This method blocks until the node receives a shutdown signal
    /// or the specified timeout expires.
    ///
    /// # Arguments
    /// * `timeout` - Maximum time to wait
    ///
    /// # Returns
    /// * `Ok(true)` - Shutdown signal received
    /// * `Ok(false)` - Timeout expired
    #[instrument(level = "debug", skip(self))]
    pub fn wait(&self, timeout: std::time::Duration) -> Result<bool> {
        debug!(node_name = %self.name, timeout_ms = timeout.as_millis(), "Waiting for shutdown signal");

        // Use Iceoryx2's node wait mechanism
        let wait_result = self.inner.wait(timeout);

        match wait_result {
            NodeEvent::Tick => {
                debug!(node_name = %self.name, "Wait timeout expired");
                Ok(false)
            }
            NodeEvent::TerminationRequest | NodeEvent::InterruptSignal => {
                info!(node_name = %self.name, "Shutdown signal received");
                Ok(true)
            }
        }
    }

    /// List all services available on this node.
    #[instrument(level = "debug", skip(self))]
    pub fn list_services(&self) -> Result<Vec<String>> {
        debug!(node_name = %self.name, "Listing services");
        list_ipc_services()
    }
}

/// List all active iceoryx2 services without requiring a [`LaicNode`].
///
/// This is a static discovery call that scans the filesystem for active
/// service registrations. It does not require creating or owning a Node,
/// making it suitable for lightweight service registry scanning (e.g.,
/// from the Gateway's `ServiceRegistry`).
pub fn list_ipc_services() -> Result<Vec<String>> {
    let mut services = Vec::new();

    ipc::Service::list(iceoryx2::config::Config::global_config(), |service| {
        let name = service.static_details.name().as_str();
        services.push(name.to_string());
        iceoryx2::prelude::CallbackProgression::Continue
    })
    .map_err(|e| {
        LaicError::Transport(TransportError::ServiceCreation(format!(
            "Failed to list services: {:?}",
            e
        )))
    })?;

    Ok(services)
}

impl std::fmt::Debug for LaicNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaicNode")
            .field("name", &self.name)
            .finish()
    }
}

/// Builder for creating a [`LaicNode`] with custom configuration.
#[derive(Default)]
pub struct LaicNodeBuilder {
    name: Option<String>,
}

impl LaicNodeBuilder {
    /// Set the node name.
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_string());
        self
    }

    /// Build the node with the configured options.
    ///
    /// # Errors
    /// Returns an error if:
    /// - No name was provided
    /// - Node creation fails
    #[instrument(level = "debug", skip_all)]
    pub fn build(self) -> Result<LaicNode> {
        let name = self
            .name
            .ok_or_else(|| LaicError::Config("Node name is required".to_string()))?;

        debug!(node_name = %name, "Creating LAIC node");

        // Clean up any dead nodes from previous runs BEFORE creating new node
        // This helps prevent corrupted service state
        let cleanup_state =
            Node::<ipc::Service>::cleanup_dead_nodes(iceoryx2::config::Config::global_config());
        if cleanup_state.cleanups > 0 {
            info!(node_name = %name, dead_nodes = cleanup_state.cleanups, "Cleaned up dead nodes before node creation");
        }

        let node_name = NodeName::new(&name).map_err(|e| {
            LaicError::Transport(TransportError::NodeCreation(format!(
                "Invalid node name '{}': {:?}",
                name, e
            )))
        })?;

        let node = NodeBuilder::new()
            .name(&node_name)
            .create::<ipc::Service>()
            .map_err(|e| {
                LaicError::Transport(TransportError::NodeCreation(format!(
                    "Failed to create node '{}': {:?}",
                    name, e
                )))
            })?;

        info!(node_name = %name, "LAIC node created successfully");

        Ok(LaicNode { inner: node, name })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_builder_requires_name() {
        let result = LaicNodeBuilder::default().build();
        assert!(result.is_err());
    }

    #[test]
    fn test_node_builder_default() {
        let builder = LaicNodeBuilder::default();
        // Builder should have no name set by default
        assert!(builder.name.is_none());
    }

    #[test]
    fn test_node_builder_name_setter() {
        let builder = LaicNodeBuilder::default().name("test-node");
        assert_eq!(builder.name, Some("test-node".to_string()));
    }

    #[test]
    fn test_node_builder_chaining() {
        let builder = LaicNodeBuilder::default().name("first").name("second");
        assert_eq!(builder.name, Some("second".to_string()));
    }

    #[test]
    fn test_node_builder_error_message() {
        let result = LaicNodeBuilder::default().build();
        match result {
            Err(LaicError::Config(msg)) => {
                assert!(msg.contains("name"));
            }
            _ => panic!("Expected Config error"),
        }
    }
}
