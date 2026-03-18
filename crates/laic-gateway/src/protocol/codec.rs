//! Protocol codec for length-prefixed protobuf messages
//!
//! Provides both sync and async (tokio) codec implementations.

use bytes::{Buf, BufMut, BytesMut};
use prost::Message;
use std::io;
use tokio_util::codec::{Decoder, Encoder};

use super::messages::{Request, Response};

/// Maximum message size (16 MB)
pub const MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

/// Length-prefixed codec for protobuf messages
#[derive(Debug, Clone, Default)]
pub struct LengthDelimitedCodec {
    max_size: usize,
}

impl LengthDelimitedCodec {
    /// Create a new codec with default max size
    pub fn new() -> Self {
        Self {
            max_size: MAX_MESSAGE_SIZE,
        }
    }

    /// Create a codec with custom max size
    pub fn with_max_size(max_size: usize) -> Self {
        Self { max_size }
    }
}

/// Decoder for Request messages
impl Decoder for LengthDelimitedCodec {
    type Item = Request;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 4 {
            return Ok(None);
        }

        let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;

        if len > self.max_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Message too large: {} > {}", len, self.max_size),
            ));
        }

        if src.len() < 4 + len {
            src.reserve(4 + len - src.len());
            return Ok(None);
        }

        src.advance(4);
        let msg = Request::decode(&src.split_to(len)[..])
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        Ok(Some(msg))
    }
}

/// Encoder for Response messages
impl Encoder<Response> for LengthDelimitedCodec {
    type Error = io::Error;

    fn encode(&mut self, msg: Response, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let len = msg.encoded_len();

        if len > self.max_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Message too large: {} > {}", len, self.max_size),
            ));
        }

        dst.reserve(4 + len);
        dst.put_u32(len as u32);
        msg.encode(dst)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}
