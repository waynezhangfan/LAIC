//! LAIC Logging Infrastructure
//!
//! Provides structured logging and tracing for LAIC components.

use tracing::Level;
use tracing_subscriber::EnvFilter;

/// Initialize LAIC logging with the specified level
///
/// # Arguments
/// * `level` - The minimum log level to display
///
/// # Example
/// ```ignore
/// use laic_core::logging::init_logging;
/// use tracing::Level;
///
/// init_logging(Level::DEBUG);
/// ```
pub fn init_logging(level: Level) {
    let filter = EnvFilter::from_default_env()
        .add_directive(format!("laic_core={}", level).parse().unwrap())
        .add_directive(format!("laic_transport={}", level).parse().unwrap())
        .add_directive(format!("laic_sdk={}", level).parse().unwrap());

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(true)
        .with_file(true)
        .with_line_number(true)
        .init();
}

/// Initialize LAIC logging with default settings (INFO level)
pub fn init_logging_default() {
    init_logging(Level::INFO);
}

/// Create a span for skill operations
///
/// # Example
/// ```ignore
/// use laic_core::skill_span;
///
/// let _guard = skill_span!("echo", request_id = 123);
/// // ... skill operation ...
/// ```
#[macro_export]
macro_rules! skill_span {
    ($skill_id:expr) => {
        tracing::info_span!("skill", skill_id = $skill_id)
    };
    ($skill_id:expr, $($field:tt)*) => {
        tracing::info_span!("skill", skill_id = $skill_id, $($field)*)
    };
}

/// Create a span for request operations
#[macro_export]
macro_rules! request_span {
    ($request_id:expr) => {
        tracing::info_span!("request", request_id = $request_id)
    };
    ($request_id:expr, $($field:tt)*) => {
        tracing::info_span!("request", request_id = $request_id, $($field)*)
    };
}

/// Create a span for transport operations
#[macro_export]
macro_rules! transport_span {
    ($op:expr) => {
        tracing::debug_span!("transport", op = $op)
    };
    ($op:expr, $($field:tt)*) => {
        tracing::debug_span!("transport", op = $op, $($field)*)
    };
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_skill_span_macro() {
        // Just verify macro compiles
        let _span = skill_span!("test-skill");
        let _span2 = skill_span!("test-skill", request_id = 123);
    }

    #[test]
    fn test_request_span_macro() {
        let _span = request_span!(456);
        let _span2 = request_span!(789, skill_id = "echo");
    }

    #[test]
    fn test_transport_span_macro() {
        let _span = transport_span!("send");
        let _span2 = transport_span!("receive", size = 1024);
    }
}
