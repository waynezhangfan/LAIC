//! Gateway metrics instrumentation.
//!
//! Uses the `metrics` facade crate so that library code remains
//! recorder-agnostic.  The binary (`bin/gateway.rs`) installs the
//! concrete exporter (e.g. Prometheus) at startup.
//!
//! ## Metric naming convention
//!
//! All metrics are prefixed with `laic_gateway_`.
//!
//! | Metric | Type | Description |
//! |--------|------|-------------|
//! | `laic_gateway_connections_total` | counter | Connections accepted |
//! | `laic_gateway_active_connections` | gauge | Currently open connections |
//! | `laic_gateway_requests_total` | counter | Requests received (by type) |
//! | `laic_gateway_request_duration_seconds` | histogram | Request handling latency |
//! | `laic_gateway_auth_failures_total` | counter | Authentication failures |
//! | `laic_gateway_blob_store_bytes` | gauge | Total bytes stored in blob store |
//! | `laic_gateway_blob_operations_total` | counter | Blob operations (by action) |
//! | `laic_gateway_streams_total` | counter | Streaming sessions started |
//! | `laic_gateway_active_streams` | gauge | Currently active streams |

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};

/// Metric name constants.
pub mod names {
    pub const CONNECTIONS_TOTAL: &str = "laic_gateway_connections_total";
    pub const ACTIVE_CONNECTIONS: &str = "laic_gateway_active_connections";
    pub const REQUESTS_TOTAL: &str = "laic_gateway_requests_total";
    pub const REQUEST_DURATION: &str = "laic_gateway_request_duration_seconds";
    pub const AUTH_FAILURES_TOTAL: &str = "laic_gateway_auth_failures_total";
    pub const BLOB_STORE_BYTES: &str = "laic_gateway_blob_store_bytes";
    pub const BLOB_OPERATIONS_TOTAL: &str = "laic_gateway_blob_operations_total";
    pub const STREAMS_TOTAL: &str = "laic_gateway_streams_total";
    pub const ACTIVE_STREAMS: &str = "laic_gateway_active_streams";
}

/// Label key constants.
pub mod labels {
    pub const REQUEST_TYPE: &str = "type";
    pub const BLOB_ACTION: &str = "action";
    pub const STATUS: &str = "status";
}

/// Register all metric descriptions.
///
/// Call once at startup before any metrics are emitted.
/// This populates metric metadata (unit, description) that exporters
/// can include in their output.
pub fn describe_metrics() {
    use metrics::Unit;

    describe_counter!(
        names::CONNECTIONS_TOTAL,
        Unit::Count,
        "Total QUIC connections accepted"
    );
    describe_gauge!(
        names::ACTIVE_CONNECTIONS,
        Unit::Count,
        "Currently open QUIC connections"
    );
    describe_counter!(
        names::REQUESTS_TOTAL,
        Unit::Count,
        "Total requests received (by type)"
    );
    describe_histogram!(
        names::REQUEST_DURATION,
        Unit::Seconds,
        "Request handling latency"
    );
    describe_counter!(
        names::AUTH_FAILURES_TOTAL,
        Unit::Count,
        "Authentication failures"
    );
    describe_gauge!(
        names::BLOB_STORE_BYTES,
        Unit::Bytes,
        "Total bytes stored in blob store"
    );
    describe_counter!(
        names::BLOB_OPERATIONS_TOTAL,
        Unit::Count,
        "Blob operations (by action)"
    );
    describe_counter!(
        names::STREAMS_TOTAL,
        Unit::Count,
        "Streaming sessions started"
    );
    describe_gauge!(
        names::ACTIVE_STREAMS,
        Unit::Count,
        "Currently active streaming sessions"
    );
}

// -----------------------------------------------------------------------
// Instrumentation helpers — thin wrappers around the metrics facade.
// -----------------------------------------------------------------------

/// Record a new connection accepted.
#[inline]
pub fn connection_accepted() {
    counter!(names::CONNECTIONS_TOTAL).increment(1);
    gauge!(names::ACTIVE_CONNECTIONS).increment(1.0);
}

/// Record a connection closed.
#[inline]
pub fn connection_closed() {
    gauge!(names::ACTIVE_CONNECTIONS).decrement(1.0);
}

/// Record a request received with a given type label.
#[inline]
pub fn request_received(request_type: &'static str) {
    counter!(names::REQUESTS_TOTAL, labels::REQUEST_TYPE => request_type).increment(1);
}

/// Record request duration.
#[inline]
pub fn request_duration(request_type: &'static str, duration: std::time::Duration) {
    histogram!(names::REQUEST_DURATION, labels::REQUEST_TYPE => request_type).record(duration);
}

/// Record an authentication failure.
#[inline]
pub fn auth_failure() {
    counter!(names::AUTH_FAILURES_TOTAL).increment(1);
}

/// Record a blob operation.
#[inline]
pub fn blob_operation(action: &'static str) {
    counter!(names::BLOB_OPERATIONS_TOTAL, labels::BLOB_ACTION => action).increment(1);
}

/// Update the blob store total size gauge.
#[inline]
pub fn blob_store_size(bytes: u64) {
    gauge!(names::BLOB_STORE_BYTES).set(bytes as f64);
}

/// Record a streaming session started.
#[inline]
pub fn stream_started() {
    counter!(names::STREAMS_TOTAL).increment(1);
    gauge!(names::ACTIVE_STREAMS).increment(1.0);
}

/// Record a streaming session ended.
#[inline]
pub fn stream_ended() {
    gauge!(names::ACTIVE_STREAMS).decrement(1.0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_metrics_does_not_panic() {
        // describe_metrics() only registers descriptions; it should not
        // panic even without a recorder installed.
        describe_metrics();
    }

    #[test]
    fn metric_names_are_prefixed() {
        assert!(names::CONNECTIONS_TOTAL.starts_with("laic_gateway_"));
        assert!(names::ACTIVE_CONNECTIONS.starts_with("laic_gateway_"));
        assert!(names::REQUESTS_TOTAL.starts_with("laic_gateway_"));
        assert!(names::REQUEST_DURATION.starts_with("laic_gateway_"));
    }

    #[test]
    fn helper_functions_do_not_panic_without_recorder() {
        // All helper functions should be no-ops when no recorder is installed.
        connection_accepted();
        connection_closed();
        request_received("call");
        request_duration("call", std::time::Duration::from_millis(100));
        auth_failure();
        blob_operation("upload");
        blob_store_size(1024);
        stream_started();
        stream_ended();
    }
}
