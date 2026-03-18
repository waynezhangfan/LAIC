//! Broadcast bridge — forwards remote broadcast requests to local IPC topics.
//!
//! The bridge owns a dedicated worker thread (identical pattern to [`crate::bridge::BridgePool`])
//! that creates iceoryx2 publishers on demand and caches them for reuse.
//!
//! # Channel Isolation
//!
//! Normal/High priority messages go through `laic/topic/{name}` services,
//! while Emergency messages go through `laic/emergency/{name}` services.
//! These use separate iceoryx2 services and SHM buffer pools, ensuring
//! that normal traffic cannot starve emergency broadcasts.

use super::{BridgeError, BridgeResult};
use laic_core::{Metadata, Priority};
use laic_sdk::topic::TopicPublisher;
use laic_sdk::{EmergencyBroadcaster, LaicNode, DEFAULT_EMERGENCY_PAYLOAD_SIZE};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use tracing::{debug, error, info, warn};

/// Default buffer size for normal/high-priority topic publishers.
const NORMAL_PUBLISHER_BUFFER_SIZE: usize = 65536;

/// Maximum number of cached publishers per channel type.
///
/// Prevents unbounded memory growth from malicious or misconfigured remote
/// clients broadcasting to many unique topic names.  Each iceoryx2 publisher
/// holds SHM resources, so capping the cache is a defense-in-depth measure.
const MAX_CACHED_PUBLISHERS: usize = 256;

/// Command sent from async gateway tasks to the broadcast worker thread.
enum BroadcastCommand {
    /// Publish a message to a local topic or emergency channel.
    Publish {
        topic_name: String,
        payload: Vec<u8>,
        metadata: HashMap<String, String>,
        priority: Priority,
        response_tx: tokio::sync::oneshot::Sender<BridgeResult<()>>,
    },
    /// Shut down the worker thread.
    Shutdown,
}

/// Bridge for forwarding remote broadcast requests to local IPC topics.
///
/// Spawns a single worker thread that owns all iceoryx2 publishers.
/// The async gateway sends commands via `std::sync::mpsc` and receives
/// results via `tokio::sync::oneshot`.
pub struct BroadcastBridge {
    request_tx: std::sync::mpsc::Sender<BroadcastCommand>,
    _worker: Option<std::thread::JoinHandle<()>>,
}

impl BroadcastBridge {
    /// Create a new broadcast bridge, starting the worker thread.
    pub fn new() -> Self {
        let (tx, rx) = std::sync::mpsc::channel::<BroadcastCommand>();

        let worker = std::thread::Builder::new()
            .name("laic-broadcast-bridge".into())
            .spawn(move || {
                Self::worker_loop(rx);
            })
            .expect("failed to spawn broadcast bridge worker thread");

        info!("BroadcastBridge worker started");

        Self {
            request_tx: tx,
            _worker: Some(worker),
        }
    }

    /// Publish a message to a local topic.
    ///
    /// This is called from async gateway tasks.  The actual IPC publish
    /// happens on the worker thread.
    pub async fn publish(
        &self,
        topic_name: String,
        payload: Vec<u8>,
        metadata: HashMap<String, String>,
        priority: Priority,
    ) -> BridgeResult<()> {
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();

        self.request_tx
            .send(BroadcastCommand::Publish {
                topic_name,
                payload,
                metadata,
                priority,
                response_tx,
            })
            .map_err(|_| {
                BridgeError::ConnectionFailed("BroadcastBridge worker thread exited".into())
            })?;

        response_rx.await.map_err(|_| {
            BridgeError::ConnectionFailed("BroadcastBridge worker dropped response channel".into())
        })?
    }

    /// Worker loop — runs on a dedicated thread, owns all iceoryx2 publishers.
    fn worker_loop(rx: std::sync::mpsc::Receiver<BroadcastCommand>) {
        // Create a dedicated LaicNode for broadcast publishing.
        let node = match LaicNode::builder().name("laic-broadcast-bridge").build() {
            Ok(n) => n,
            Err(e) => {
                error!("BroadcastBridge: failed to create LaicNode: {}", e);
                // Drain remaining commands and report errors.
                for cmd in rx.iter() {
                    if let BroadcastCommand::Publish { response_tx, .. } = cmd {
                        let _ = response_tx.send(Err(BridgeError::ConnectionFailed(format!(
                            "LaicNode creation failed: {}",
                            e
                        ))));
                    }
                }
                return;
            }
        };

        // Publisher caches — separate maps for physical channel isolation.
        let mut normal_pubs: HashMap<String, TopicPublisher<NORMAL_PUBLISHER_BUFFER_SIZE>> =
            HashMap::new();
        let mut emergency_pubs: HashMap<
            String,
            EmergencyBroadcaster<DEFAULT_EMERGENCY_PAYLOAD_SIZE>,
        > = HashMap::new();

        info!("BroadcastBridge worker ready");

        for cmd in rx.iter() {
            match cmd {
                BroadcastCommand::Shutdown => {
                    info!("BroadcastBridge worker shutting down");
                    break;
                }
                BroadcastCommand::Publish {
                    topic_name,
                    payload,
                    metadata,
                    priority,
                    response_tx,
                } => {
                    let result = Self::handle_publish(
                        &node,
                        &mut normal_pubs,
                        &mut emergency_pubs,
                        &topic_name,
                        &payload,
                        &metadata,
                        priority,
                    );
                    let _ = response_tx.send(result);
                }
            }
        }

        debug!(
            "BroadcastBridge worker exiting (normal_pubs={}, emergency_pubs={})",
            normal_pubs.len(),
            emergency_pubs.len(),
        );
    }

    /// Handle a single publish command.
    fn handle_publish(
        node: &LaicNode,
        normal_pubs: &mut HashMap<String, TopicPublisher<NORMAL_PUBLISHER_BUFFER_SIZE>>,
        emergency_pubs: &mut HashMap<String, EmergencyBroadcaster<DEFAULT_EMERGENCY_PAYLOAD_SIZE>>,
        topic_name: &str,
        payload: &[u8],
        metadata_map: &HashMap<String, String>,
        priority: Priority,
    ) -> BridgeResult<()> {
        let metadata = Metadata::from_string_map(metadata_map);

        if priority == Priority::Emergency {
            // Emergency channel — physically isolated `laic/emergency/*` service.
            // Check cache capacity before entry() to avoid borrow conflict.
            if !emergency_pubs.contains_key(topic_name)
                && emergency_pubs.len() >= MAX_CACHED_PUBLISHERS
            {
                warn!(
                    topic = %topic_name,
                    cached = emergency_pubs.len(),
                    limit = MAX_CACHED_PUBLISHERS,
                    "Emergency publisher cache full, rejecting new topic"
                );
                return Err(BridgeError::ConnectionFailed(format!(
                    "too many distinct emergency topics (limit {})",
                    MAX_CACHED_PUBLISHERS,
                )));
            }
            let broadcaster = match emergency_pubs.entry(topic_name.to_string()) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => match EmergencyBroadcaster::new(node, topic_name) {
                    Ok(b) => {
                        debug!(topic = %topic_name, "Created emergency broadcaster");
                        e.insert(b)
                    }
                    Err(err) => {
                        warn!(topic = %topic_name, error = %err, "Failed to create emergency broadcaster");
                        return Err(BridgeError::SdkError(err));
                    }
                },
            };
            broadcaster
                .publish_with_metadata(payload, &metadata)
                .map_err(BridgeError::SdkError)
        } else {
            // Normal/High channel — standard `laic/topic/*` service.
            // Check cache capacity before entry() to avoid borrow conflict.
            if !normal_pubs.contains_key(topic_name) && normal_pubs.len() >= MAX_CACHED_PUBLISHERS {
                warn!(
                    topic = %topic_name,
                    cached = normal_pubs.len(),
                    limit = MAX_CACHED_PUBLISHERS,
                    "Normal publisher cache full, rejecting new topic"
                );
                return Err(BridgeError::ConnectionFailed(format!(
                    "too many distinct topic publishers (limit {})",
                    MAX_CACHED_PUBLISHERS,
                )));
            }
            let publisher = match normal_pubs.entry(topic_name.to_string()) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => match TopicPublisher::new(node, topic_name) {
                    Ok(p) => {
                        debug!(topic = %topic_name, "Created normal topic publisher");
                        e.insert(p)
                    }
                    Err(err) => {
                        warn!(topic = %topic_name, error = %err, "Failed to create topic publisher");
                        return Err(BridgeError::SdkError(err));
                    }
                },
            };
            publisher
                .publish_with_priority(payload, &metadata, priority)
                .map_err(BridgeError::SdkError)
        }
    }
}

impl Drop for BroadcastBridge {
    fn drop(&mut self) {
        // Best-effort: send shutdown to worker.
        let _ = self.request_tx.send(BroadcastCommand::Shutdown);
    }
}

impl Default for BroadcastBridge {
    fn default() -> Self {
        Self::new()
    }
}
