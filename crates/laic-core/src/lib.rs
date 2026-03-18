//! LAIC Core - Core Types and Contract Definitions
//!
//! This crate contains the core type definitions for the LAIC protocol:
//! - Error types (`error`)
//! - Shared memory compatible types (`shm_types`)
//! - Skill contracts (`contract`)
//! - Platform utilities (`platform`)
//! - Generated Cap'n Proto schemas

#![allow(dead_code)]

pub mod contract;
pub mod error;
pub mod logging;
pub mod metadata;
pub mod platform;
pub mod service;
pub mod shm_types;

// Include generated Cap'n Proto schema files at crate root level
// (capnpc generates code that uses crate:: paths)
pub mod skill_contract_capnp {
    include!(concat!(env!("OUT_DIR"), "/skill_contract_capnp.rs"));
}

pub mod message_capnp {
    include!(concat!(env!("OUT_DIR"), "/message_capnp.rs"));
}

pub mod error_capnp {
    include!(concat!(env!("OUT_DIR"), "/error_capnp.rs"));
}

// Re-exports
pub use contract::{
    read_ipc, write_ipc, ArrowSerializable, RawBytes, SkillContract, SkillDescriptor, TensorDType,
    TensorPayload,
};
pub use error::{ContractError, LaicError, Result, SerializationError, TransportError};
pub use metadata::Metadata;
pub use service::{ServiceDiscovery, ServiceId};
pub use shm_types::{
    blob_flags, capability_flags, payload_flags, priority_flags, BlobRef, BlobState, Capabilities,
    ChecksumAlgo, FixedPayload, LargePayload, MediumPayload, MessageHeader, MessageType, Priority,
    SizeClass, SmallPayload, LAIC_MAGIC, PROTOCOL_VERSION,
};

/// Prelude module for convenient imports of common types
pub mod prelude {
    pub use crate::contract::{
        ArrowSerializable, RawBytes, SkillContract, SkillDescriptor, TensorDType, TensorPayload,
    };
    pub use crate::error::{LaicError, Result};
    pub use crate::metadata::Metadata;
    pub use crate::service::{ServiceDiscovery, ServiceId};
    pub use crate::shm_types::{MessageHeader, MessageType};
}
