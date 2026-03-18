//! IPC bridge connection pool
//!
//! Maintains a dedicated worker thread per provider so that iceoryx2
//! resources (LaicNode, publishers, subscribers) are created once and
//! reused across requests instead of being re-created on every call.
//!
//! # Architecture
//!
//! ```text
//! Gateway async tasks              Worker threads
//! ┌────────────────┐              ┌──────────────────┐
//! │ handle_call_req │─ mpsc ──►   │ Worker "provider" │
//! │                 │◄─ oneshot ── │   owns IpcBridge  │
//! │ handle_stream  │─ mpsc ──►   │                    │
//! │                 │◄─ mpsc ──── │   (streams chunks) │
//! └────────────────┘              └──────────────────┘
//! ```
//!
//! Each provider gets one worker thread that owns an [`IpcBridge`].
//! Call requests flow through `std::sync::mpsc`; call responses return
//! via `tokio::sync::oneshot`.  Stream requests return chunks via
//! `tokio::sync::mpsc`.

use super::{
    BidiReverseMessage, BridgeCallResult, BridgeError, BridgeResult, BridgeStreamChunk, IpcBridge,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tracing::{debug, error, info, warn};

/// Request sent from the async Gateway task to a bridge worker thread.
enum BridgeRequest {
    /// Single request → single response call.
    Call {
        skill_id: String,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
        response_tx: tokio::sync::oneshot::Sender<BridgeResult<BridgeCallResult>>,
    },
    /// Streaming request → multiple chunk responses.
    StreamCall {
        skill_id: String,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
        chunk_tx: tokio::sync::mpsc::Sender<BridgeResult<BridgeStreamChunk>>,
    },
    /// Bidirectional streaming request → forward chunks + reverse data.
    BidiStreamCall {
        skill_id: String,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
        chunk_tx: tokio::sync::mpsc::Sender<BridgeResult<BridgeStreamChunk>>,
        reverse_rx: tokio::sync::mpsc::Receiver<BidiReverseMessage>,
    },
}

/// Handle to a running bridge worker thread.
struct BridgeWorker {
    request_tx: std::sync::mpsc::Sender<BridgeRequest>,
    join_handle: Option<std::thread::JoinHandle<()>>,
}

/// Connection pool that maintains one worker thread per provider.
///
/// Workers are created lazily on the first request to a given provider
/// and stay alive until [`BridgePool::shutdown`] is called or the pool
/// is dropped.
pub struct BridgePool {
    workers: Mutex<HashMap<String, BridgeWorker>>,
    worker_counter: AtomicU64,
}

impl BridgePool {
    /// Create a new, empty bridge pool.
    pub fn new() -> Self {
        Self {
            workers: Mutex::new(HashMap::new()),
            worker_counter: AtomicU64::new(0),
        }
    }

    /// Send a call request to the worker for `provider_name`.
    ///
    /// If no worker exists yet, one is spawned on the fly.  The call
    /// blocks the *worker* thread (not the async runtime) while
    /// waiting for the IPC response.
    pub async fn call(
        &self,
        provider_name: &str,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
    ) -> BridgeResult<BridgeCallResult> {
        let (response_tx, response_rx) = tokio::sync::oneshot::channel();

        let request = BridgeRequest::Call {
            skill_id: skill_id.to_string(),
            payload,
            timeout,
            metadata,
            response_tx,
        };

        self.send_to_worker(provider_name, request)?;

        // Await the response from the worker thread (async, does not
        // block the tokio runtime).
        response_rx
            .await
            .map_err(|_| BridgeError::CallFailed("Worker dropped response channel".to_string()))?
    }

    /// Send a streaming call request to the worker for `provider_name`.
    ///
    /// Returns a receiver that yields [`BridgeStreamChunk`] values as
    /// the IPC provider streams them.  The worker thread is blocked for
    /// the duration of the stream.
    pub async fn stream_call(
        &self,
        provider_name: &str,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
    ) -> BridgeResult<tokio::sync::mpsc::Receiver<BridgeResult<BridgeStreamChunk>>> {
        let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(16);

        let request = BridgeRequest::StreamCall {
            skill_id: skill_id.to_string(),
            payload,
            timeout,
            metadata,
            chunk_tx,
        };

        self.send_to_worker(provider_name, request)?;

        Ok(chunk_rx)
    }

    /// Send a bidirectional streaming call to the worker for `provider_name`.
    ///
    /// Returns a receiver for forward chunks and a sender for reverse data.
    /// The worker thread manages both directions on the IPC bridge.
    pub async fn bidi_stream_call(
        &self,
        provider_name: &str,
        skill_id: &str,
        payload: Vec<u8>,
        timeout: Duration,
        metadata: HashMap<String, String>,
    ) -> BridgeResult<(
        tokio::sync::mpsc::Receiver<BridgeResult<BridgeStreamChunk>>,
        tokio::sync::mpsc::Sender<BidiReverseMessage>,
    )> {
        let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel(16);
        let (reverse_tx, reverse_rx) = tokio::sync::mpsc::channel(16);

        let request = BridgeRequest::BidiStreamCall {
            skill_id: skill_id.to_string(),
            payload,
            timeout,
            metadata,
            chunk_tx,
            reverse_rx,
        };

        self.send_to_worker(provider_name, request)?;

        Ok((chunk_rx, reverse_tx))
    }

    /// Shut down all workers and join their threads.
    ///
    /// After this call the pool is empty; new calls will spawn fresh
    /// workers.
    pub fn shutdown(&self) {
        let mut workers = self.workers.lock().expect("BridgePool lock poisoned");
        let drained: Vec<(String, BridgeWorker)> = workers.drain().collect();
        // Release the lock before joining so workers can finish.
        drop(workers);

        for (name, mut w) in drained {
            // Drop the sender to signal the worker to exit.
            drop(w.request_tx);
            if let Some(handle) = w.join_handle.take() {
                if let Err(e) = handle.join() {
                    warn!(provider = %name, "Worker thread panicked: {:?}", e);
                }
            }
        }

        info!("BridgePool shutdown complete");
    }

    /// Get the number of active workers (for diagnostics / testing).
    pub fn active_workers(&self) -> usize {
        self.workers.lock().expect("BridgePool lock poisoned").len()
    }

    // ------------------------------------------------------------------
    // Internal helpers
    // ------------------------------------------------------------------

    /// Route a request to the worker for `provider_name`, spawning one
    /// if it does not already exist.
    fn send_to_worker(&self, provider_name: &str, request: BridgeRequest) -> BridgeResult<()> {
        let mut workers = self.workers.lock().expect("BridgePool lock poisoned");
        let worker = workers
            .entry(provider_name.to_string())
            .or_insert_with(|| self.spawn_worker(provider_name));

        worker
            .request_tx
            .send(request)
            .map_err(|_| BridgeError::CallFailed("Worker thread terminated".to_string()))
    }

    /// Spawn a dedicated worker thread for `provider_name`.
    fn spawn_worker(&self, provider_name: &str) -> BridgeWorker {
        let (tx, rx) = std::sync::mpsc::channel::<BridgeRequest>();

        let worker_id = self.worker_counter.fetch_add(1, Ordering::Relaxed);
        let bridge_name = format!("gw-pool-{}", worker_id);
        let provider = provider_name.to_string();

        // Capture the tokio runtime handle BEFORE spawning the thread.
        // std::thread::spawn() creates a plain OS thread without tokio
        // context, so Handle::try_current() would fail inside the worker.
        // By capturing the handle here (on a tokio task thread), we
        // guarantee the worker can call block_on() for async IPC methods.
        let rt_handle = tokio::runtime::Handle::try_current()
            .expect("BridgePool::spawn_worker must be called from a tokio runtime context");

        info!(
            provider = %provider_name,
            bridge_name = %bridge_name,
            "Spawning bridge worker"
        );

        let handle = std::thread::Builder::new()
            .name(format!("bridge-{}", provider))
            .spawn(move || {
                Self::worker_loop(&bridge_name, &provider, rx, rt_handle);
            })
            .expect("Failed to spawn bridge worker thread");

        BridgeWorker {
            request_tx: tx,
            join_handle: Some(handle),
        }
    }

    /// Main loop executed on the worker thread.
    ///
    /// Owns the [`IpcBridge`] for the lifetime of the thread.
    /// Reconnects automatically when connection is lost.
    fn worker_loop(
        bridge_name: &str,
        provider_name: &str,
        rx: std::sync::mpsc::Receiver<BridgeRequest>,
        rt: tokio::runtime::Handle,
    ) {
        // Create the bridge (iceoryx2 node + SkillConsumer).
        let mut bridge = match IpcBridge::new(bridge_name, provider_name) {
            Ok(b) => b,
            Err(e) => {
                error!(
                    bridge_name,
                    provider_name,
                    error = %e,
                    "Failed to create IpcBridge"
                );
                // Drain remaining requests and report the error.
                Self::drain_with_error(&rx, e);
                return;
            }
        };

        // Initial connect.
        let mut connected = match rt.block_on(bridge.connect()) {
            Ok(()) => {
                debug!(provider_name, "Bridge worker connected");
                true
            }
            Err(e) => {
                warn!(
                    provider_name,
                    error = %e,
                    "Initial connect failed, will retry on next request"
                );
                false
            }
        };

        // Main request loop.
        while let Ok(req) = rx.recv() {
            // Reconnect if needed.
            if !connected {
                match rt.block_on(bridge.connect()) {
                    Ok(()) => {
                        debug!(provider_name, "Bridge worker reconnected");
                        connected = true;
                    }
                    Err(e) => {
                        warn!(provider_name, error = %e, "Reconnect failed");
                        // Report reconnect failure to the caller.
                        match req {
                            BridgeRequest::Call { response_tx, .. } => {
                                let _ = response_tx
                                    .send(Err(BridgeError::ConnectionFailed(e.to_string())));
                            }
                            BridgeRequest::StreamCall { chunk_tx, .. } => {
                                let _ = chunk_tx.blocking_send(Err(BridgeError::ConnectionFailed(
                                    e.to_string(),
                                )));
                            }
                            BridgeRequest::BidiStreamCall { chunk_tx, .. } => {
                                let _ = chunk_tx.blocking_send(Err(BridgeError::ConnectionFailed(
                                    e.to_string(),
                                )));
                            }
                        }
                        continue;
                    }
                }
            }

            match req {
                BridgeRequest::Call {
                    skill_id,
                    payload,
                    timeout,
                    metadata,
                    response_tx,
                } => {
                    let result = rt.block_on(bridge.call(&skill_id, payload, timeout, metadata));

                    // Mark disconnected on connection-class errors so
                    // we reconnect on the next request.
                    if let Err(ref e) = result {
                        if matches!(
                            e,
                            BridgeError::NotConnected(_) | BridgeError::ConnectionFailed(_)
                        ) {
                            connected = false;
                        }
                    }

                    // Send response (ignore error — caller may have timed out).
                    let _ = response_tx.send(result);
                }

                BridgeRequest::StreamCall {
                    skill_id,
                    payload,
                    timeout,
                    metadata,
                    chunk_tx,
                } => {
                    let result = rt.block_on(
                        bridge.stream_call(&skill_id, payload, timeout, metadata, chunk_tx),
                    );

                    if let Err(ref e) = result {
                        if matches!(
                            e,
                            BridgeError::NotConnected(_) | BridgeError::ConnectionFailed(_)
                        ) {
                            connected = false;
                        }
                        // Note: bridge.stream_call() sends errors through
                        // chunk_tx for all failure paths (including early
                        // returns), so we only update connection state here.
                    }
                }

                BridgeRequest::BidiStreamCall {
                    skill_id,
                    payload,
                    timeout,
                    metadata,
                    chunk_tx,
                    reverse_rx,
                } => {
                    let result = rt.block_on(bridge.bidi_stream_call(
                        &skill_id, payload, timeout, metadata, chunk_tx, reverse_rx,
                    ));

                    if let Err(ref e) = result {
                        if matches!(
                            e,
                            BridgeError::NotConnected(_) | BridgeError::ConnectionFailed(_)
                        ) {
                            connected = false;
                        }
                        // Note: bridge.bidi_stream_call() sends errors through
                        // chunk_tx for all failure paths (including early
                        // returns), so we only update connection state here.
                    }
                }
            }
        }

        debug!(provider_name, "Bridge worker exiting (channel closed)");
    }

    /// Drain all pending requests from a channel with the same error.
    fn drain_with_error(rx: &std::sync::mpsc::Receiver<BridgeRequest>, error: BridgeError) {
        let msg = error.to_string();
        for req in rx.try_iter() {
            match req {
                BridgeRequest::Call { response_tx, .. } => {
                    let _ = response_tx.send(Err(BridgeError::CallFailed(msg.clone())));
                }
                BridgeRequest::StreamCall { chunk_tx, .. } => {
                    let _ = chunk_tx.blocking_send(Err(BridgeError::CallFailed(msg.clone())));
                }
                BridgeRequest::BidiStreamCall { chunk_tx, .. } => {
                    let _ = chunk_tx.blocking_send(Err(BridgeError::CallFailed(msg.clone())));
                }
            }
        }
    }
}

impl Default for BridgePool {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BridgePool {
    fn drop(&mut self) {
        // Best-effort cleanup: drop senders so workers exit.
        // We use get_mut to avoid poisoned-lock panics in drop.
        if let Ok(workers) = self.workers.get_mut() {
            workers.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_starts_empty() {
        let pool = BridgePool::new();
        assert_eq!(pool.active_workers(), 0);
    }

    #[test]
    fn shutdown_on_empty_pool_is_noop() {
        let pool = BridgePool::new();
        pool.shutdown();
        assert_eq!(pool.active_workers(), 0);
    }

    #[test]
    fn default_creates_empty_pool() {
        let pool = BridgePool::default();
        assert_eq!(pool.active_workers(), 0);
    }
}
