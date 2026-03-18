//! LAIC Error Type Definitions

use std::time::Duration;
use thiserror::Error;

/// LAIC unified error type
#[derive(Error, Debug)]
pub enum LaicError {
    /// Transport layer error
    #[error("Transport error: {0}")]
    Transport(#[from] TransportError),

    /// Serialization error
    #[error("Serialization error: {0}")]
    Serialization(#[from] SerializationError),

    /// Contract error
    #[error("Contract error: {0}")]
    Contract(#[from] ContractError),

    /// Operation timeout
    #[error("Operation timed out after {0:?}")]
    Timeout(Duration),

    /// Resource exhausted
    #[error("Resource exhausted: {0}")]
    ResourceExhausted(String),

    /// Configuration error
    #[error("Configuration error: {0}")]
    Config(String),

    /// Platform error
    #[error("Platform error: {0}")]
    Platform(String),
}

/// Transport layer error
#[derive(Error, Debug)]
pub enum TransportError {
    /// Node creation failed
    #[error("Failed to create node: {0}")]
    NodeCreation(String),

    /// Service creation failed
    #[error("Failed to create service: {0}")]
    ServiceCreation(String),

    /// Publisher creation failed
    #[error("Failed to create publisher: {0}")]
    PublisherCreation(String),

    /// Subscriber creation failed
    #[error("Failed to create subscriber: {0}")]
    SubscriberCreation(String),

    /// Send failed
    #[error("Failed to send message: {0}")]
    Send(String),

    /// Receive failed
    #[error("Failed to receive message: {0}")]
    Receive(String),

    /// Loan failed (no available slots)
    #[error("Loan failed: no available slots")]
    LoanFailed,

    /// RouDi not running
    #[error("RouDi not running")]
    RouDiNotRunning,

    /// Shared memory error
    #[error("Shared memory error: {0}")]
    SharedMemory(String),
}

/// Serialization error
#[derive(Error, Debug)]
pub enum SerializationError {
    /// Cap'n Proto error
    #[error("Cap'n Proto error: {0}")]
    CapnProto(#[from] capnp::Error),

    /// Arrow error
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    /// Invalid message format
    #[error("Invalid message format: {0}")]
    InvalidFormat(String),

    /// Schema mismatch
    #[error("Schema mismatch: expected {expected}, got {actual}")]
    SchemaMismatch { expected: String, actual: String },

    /// Tensor-specific error (shape mismatch, dtype error, etc.)
    #[error("Tensor error: {0}")]
    Tensor(String),
}

/// Contract error
#[derive(Error, Debug)]
pub enum ContractError {
    /// Skill not found
    #[error("Skill not found: {0}")]
    SkillNotFound(String),

    /// Skill already registered
    #[error("Skill already registered: {0}")]
    SkillAlreadyRegistered(String),

    /// Invalid skill descriptor
    #[error("Invalid skill descriptor: {0}")]
    InvalidDescriptor(String),

    /// Input validation failed
    #[error("Input validation failed: {0}")]
    InputValidation(String),

    /// Output validation failed
    #[error("Output validation failed: {0}")]
    OutputValidation(String),
}

/// LAIC Result type alias
pub type Result<T> = std::result::Result<T, LaicError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_laic_error_display() {
        let err = LaicError::Timeout(Duration::from_secs(5));
        assert!(err.to_string().contains("5s"));

        let err = LaicError::ResourceExhausted("memory".to_string());
        assert!(err.to_string().contains("memory"));

        let err = LaicError::Config("invalid".to_string());
        assert!(err.to_string().contains("invalid"));

        let err = LaicError::Platform("windows".to_string());
        assert!(err.to_string().contains("windows"));
    }

    #[test]
    fn test_transport_error_display() {
        let err = TransportError::NodeCreation("failed".to_string());
        assert!(err.to_string().contains("node"));

        let err = TransportError::ServiceCreation("failed".to_string());
        assert!(err.to_string().contains("service"));

        let err = TransportError::PublisherCreation("failed".to_string());
        assert!(err.to_string().contains("publisher"));

        let err = TransportError::SubscriberCreation("failed".to_string());
        assert!(err.to_string().contains("subscriber"));

        let err = TransportError::Send("failed".to_string());
        assert!(err.to_string().contains("send"));

        let err = TransportError::Receive("failed".to_string());
        assert!(err.to_string().contains("receive"));

        let err = TransportError::LoanFailed;
        assert!(err.to_string().contains("Loan"));

        let err = TransportError::RouDiNotRunning;
        assert!(err.to_string().contains("RouDi"));

        let err = TransportError::SharedMemory("failed".to_string());
        assert!(err.to_string().contains("memory"));
    }

    #[test]
    fn test_serialization_error_display() {
        let err = SerializationError::InvalidFormat("bad".to_string());
        assert!(err.to_string().contains("Invalid"));

        let err = SerializationError::SchemaMismatch {
            expected: "A".to_string(),
            actual: "B".to_string(),
        };
        let msg = err.to_string();
        assert!(msg.contains("A"));
        assert!(msg.contains("B"));
    }

    #[test]
    fn test_contract_error_display() {
        let err = ContractError::SkillNotFound("echo".to_string());
        assert!(err.to_string().contains("echo"));

        let err = ContractError::SkillAlreadyRegistered("echo".to_string());
        assert!(err.to_string().contains("already"));

        let err = ContractError::InvalidDescriptor("bad".to_string());
        assert!(err.to_string().contains("Invalid"));

        let err = ContractError::InputValidation("failed".to_string());
        assert!(err.to_string().contains("Input"));

        let err = ContractError::OutputValidation("failed".to_string());
        assert!(err.to_string().contains("Output"));
    }

    #[test]
    fn test_error_from_transport() {
        let transport_err = TransportError::LoanFailed;
        let laic_err: LaicError = transport_err.into();
        assert!(matches!(laic_err, LaicError::Transport(_)));
    }

    #[test]
    fn test_error_from_serialization() {
        let ser_err = SerializationError::InvalidFormat("test".to_string());
        let laic_err: LaicError = ser_err.into();
        assert!(matches!(laic_err, LaicError::Serialization(_)));
    }

    #[test]
    fn test_error_from_contract() {
        let contract_err = ContractError::SkillNotFound("test".to_string());
        let laic_err: LaicError = contract_err.into();
        assert!(matches!(laic_err, LaicError::Contract(_)));
    }

    #[test]
    fn test_error_debug() {
        let err = LaicError::Timeout(Duration::from_millis(100));
        let debug_str = format!("{:?}", err);
        assert!(debug_str.contains("Timeout"));
    }
}
