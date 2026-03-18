//! Protocol layer - message definitions and codecs

pub mod messages {
    include!(concat!(env!("OUT_DIR"), "/laic.protocol.v1.rs"));
}

pub mod codec;
pub mod converter;
pub mod handshake;

pub use codec::{LengthDelimitedCodec, MAX_MESSAGE_SIZE};
pub use handshake::{
    default_capabilities, process_handshake, HandshakeContext, HandshakeError, PROTOCOL_VERSION,
};
