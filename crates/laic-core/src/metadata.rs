//! Transport-level metadata for LAIC messages.
//!
//! Metadata is a collection of key-value pairs carried alongside message payloads.
//! It is stored as a prefix in the shared memory payload buffer using a compact
//! binary format that is zero-copy readable.
//!
//! # Binary Format
//!
//! ```text
//! entry_count: u16 (LE)
//! Entry[] {
//!     key_len: u8
//!     key: [u8; key_len]       // UTF-8
//!     value_len: u16 (LE)
//!     value: [u8; value_len]
//! }
//! ```

use crate::error::{LaicError, Result};
use std::collections::HashMap;

/// Maximum key length (u8 range)
const MAX_KEY_LEN: usize = 255;

/// Maximum value length (u16 range)
const MAX_VALUE_LEN: usize = 65535;

/// Transport-level metadata for LAIC messages.
///
/// A collection of key-value pairs where keys are UTF-8 strings and values
/// are arbitrary byte slices. Designed for zero-copy serialization into
/// shared memory buffers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    entries: Vec<(String, Vec<u8>)>,
}

impl Metadata {
    /// Create empty metadata.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Returns true if there are no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Insert a key-value pair.
    ///
    /// Keys must be valid UTF-8 and at most 255 bytes. Values must be at most
    /// 65535 bytes. If the key already exists, its value is replaced.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<Vec<u8>>) -> Result<()> {
        let key = key.into();
        let value = value.into();

        if key.len() > MAX_KEY_LEN {
            return Err(LaicError::Config(format!(
                "metadata key exceeds {} bytes: {}",
                MAX_KEY_LEN,
                key.len()
            )));
        }
        if value.len() > MAX_VALUE_LEN {
            return Err(LaicError::Config(format!(
                "metadata value exceeds {} bytes: {}",
                MAX_VALUE_LEN,
                value.len()
            )));
        }

        // Replace if key exists
        for entry in &mut self.entries {
            if entry.0 == key {
                entry.1 = value;
                return Ok(());
            }
        }

        self.entries.push((key, value));
        Ok(())
    }

    /// Get the value for a key.
    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_slice())
    }

    /// Get the value for a key as a UTF-8 string.
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.get(key).and_then(|v| std::str::from_utf8(v).ok())
    }

    /// Iterate over all entries.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.entries.iter().map(|(k, v)| (k.as_str(), v.as_slice()))
    }

    /// Compute the serialized byte size.
    ///
    /// Returns 0 when empty (no overhead for metadata-free messages).
    pub fn serialized_size(&self) -> usize {
        if self.entries.is_empty() {
            return 0;
        }
        // entry_count (2) + sum of entries
        2 + self
            .entries
            .iter()
            .map(|(k, v)| 1 + k.len() + 2 + v.len()) // key_len(1) + key + value_len(2) + value
            .sum::<usize>()
    }

    /// Serialize into a byte buffer (for shared memory payload prefix).
    ///
    /// Returns the number of bytes written. The buffer must be at least
    /// `serialized_size()` bytes.
    pub fn write_to(&self, buf: &mut [u8]) -> Result<usize> {
        let size = self.serialized_size();
        if size == 0 {
            return Ok(0);
        }
        if buf.len() < size {
            return Err(LaicError::Config(format!(
                "metadata buffer too small: need {} bytes, got {}",
                size,
                buf.len()
            )));
        }

        let count = self.entries.len() as u16;
        buf[0..2].copy_from_slice(&count.to_le_bytes());

        let mut offset = 2;
        for (key, value) in &self.entries {
            // key_len
            buf[offset] = key.len() as u8;
            offset += 1;

            // key
            buf[offset..offset + key.len()].copy_from_slice(key.as_bytes());
            offset += key.len();

            // value_len
            let vlen = value.len() as u16;
            buf[offset..offset + 2].copy_from_slice(&vlen.to_le_bytes());
            offset += 2;

            // value
            buf[offset..offset + value.len()].copy_from_slice(value);
            offset += value.len();
        }

        debug_assert_eq!(offset, size);
        Ok(size)
    }

    /// Deserialize from a byte buffer.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 2 {
            return Err(LaicError::Config(
                "metadata buffer too short for entry count".to_string(),
            ));
        }

        let count = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
        let mut entries = Vec::with_capacity(count);
        let mut offset = 2;

        for _ in 0..count {
            // key_len
            if offset >= bytes.len() {
                return Err(LaicError::Config(
                    "metadata truncated at key_len".to_string(),
                ));
            }
            let key_len = bytes[offset] as usize;
            offset += 1;

            // key
            if offset + key_len > bytes.len() {
                return Err(LaicError::Config("metadata truncated at key".to_string()));
            }
            let key = std::str::from_utf8(&bytes[offset..offset + key_len])
                .map_err(|e| LaicError::Config(format!("metadata key is not UTF-8: {}", e)))?
                .to_string();
            offset += key_len;

            // value_len
            if offset + 2 > bytes.len() {
                return Err(LaicError::Config(
                    "metadata truncated at value_len".to_string(),
                ));
            }
            let value_len = u16::from_le_bytes([bytes[offset], bytes[offset + 1]]) as usize;
            offset += 2;

            // value
            if offset + value_len > bytes.len() {
                return Err(LaicError::Config("metadata truncated at value".to_string()));
            }
            let value = bytes[offset..offset + value_len].to_vec();
            offset += value_len;

            entries.push((key, value));
        }

        Ok(Self { entries })
    }

    /// Create from a string-to-string map (gateway bridge: protobuf → internal).
    ///
    /// Entries are sorted by key to ensure deterministic serialization order
    /// regardless of HashMap iteration order. Entries that exceed size limits
    /// (key > 255 bytes, value > 65535 bytes) are skipped with a warning.
    pub fn from_string_map(map: &HashMap<String, String>) -> Self {
        let mut meta = Self::new();
        // Sort keys for deterministic serialization order.
        let mut keys: Vec<&String> = map.keys().collect();
        keys.sort();
        for k in keys {
            let v = &map[k];
            if let Err(e) = meta.insert(k.clone(), v.as_bytes().to_vec()) {
                tracing::warn!(
                    key = %k,
                    key_len = k.len(),
                    value_len = v.len(),
                    error = %e,
                    "Dropping metadata entry that exceeds size limits"
                );
            }
        }
        meta
    }

    /// Convert to a string-to-string map (gateway bridge: internal → protobuf).
    ///
    /// Non-UTF-8 values are lossy-converted.
    pub fn to_string_map(&self) -> HashMap<String, String> {
        self.entries
            .iter()
            .map(|(k, v)| (k.clone(), String::from_utf8_lossy(v).into_owned()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_metadata() {
        let meta = Metadata::new();
        assert!(meta.is_empty());
        assert_eq!(meta.len(), 0);
        assert_eq!(meta.serialized_size(), 0);
    }

    #[test]
    fn test_insert_and_get() {
        let mut meta = Metadata::new();
        meta.insert("key1", b"value1".to_vec()).unwrap();
        meta.insert("key2", b"value2".to_vec()).unwrap();

        assert_eq!(meta.len(), 2);
        assert!(!meta.is_empty());
        assert_eq!(meta.get("key1"), Some(b"value1".as_slice()));
        assert_eq!(meta.get("key2"), Some(b"value2".as_slice()));
        assert_eq!(meta.get("missing"), None);
    }

    #[test]
    fn test_get_str() {
        let mut meta = Metadata::new();
        meta.insert("content_type", b"application/json".to_vec())
            .unwrap();

        assert_eq!(meta.get_str("content_type"), Some("application/json"));
        assert_eq!(meta.get_str("missing"), None);

        // Non-UTF-8 value returns None for get_str
        meta.insert("binary", vec![0xFF, 0xFE]).unwrap();
        assert_eq!(meta.get_str("binary"), None);
        assert_eq!(meta.get("binary"), Some([0xFF, 0xFE].as_slice()));
    }

    #[test]
    fn test_insert_replaces_existing() {
        let mut meta = Metadata::new();
        meta.insert("key", b"old".to_vec()).unwrap();
        meta.insert("key", b"new".to_vec()).unwrap();

        assert_eq!(meta.len(), 1);
        assert_eq!(meta.get("key"), Some(b"new".as_slice()));
    }

    #[test]
    fn test_key_too_long() {
        let mut meta = Metadata::new();
        let long_key = "k".repeat(256);
        assert!(meta.insert(long_key, b"v".to_vec()).is_err());
    }

    #[test]
    fn test_value_too_long() {
        let mut meta = Metadata::new();
        let long_value = vec![0u8; 65536];
        assert!(meta.insert("k", long_value).is_err());
    }

    #[test]
    fn test_max_key_len() {
        let mut meta = Metadata::new();
        let max_key = "k".repeat(255);
        meta.insert(max_key.clone(), b"v".to_vec()).unwrap();
        assert_eq!(meta.get(&max_key), Some(b"v".as_slice()));
    }

    #[test]
    fn test_max_value_len() {
        let mut meta = Metadata::new();
        let max_value = vec![42u8; 65535];
        meta.insert("k", max_value.clone()).unwrap();
        assert_eq!(meta.get("k"), Some(max_value.as_slice()));
    }

    #[test]
    fn test_serialized_size() {
        let mut meta = Metadata::new();
        // entry_count(2) + key_len(1) + "k1"(2) + value_len(2) + "v1"(2) = 9
        meta.insert("k1", b"v1".to_vec()).unwrap();
        assert_eq!(meta.serialized_size(), 9);

        // + key_len(1) + "k2"(2) + value_len(2) + "v2"(2) = 9 + 7 = 16
        meta.insert("k2", b"v2".to_vec()).unwrap();
        assert_eq!(meta.serialized_size(), 16);
    }

    #[test]
    fn test_roundtrip() {
        let mut meta = Metadata::new();
        meta.insert("session_id", b"abc-123".to_vec()).unwrap();
        meta.insert("trace_id", b"xyz-789".to_vec()).unwrap();
        meta.insert("content_type", b"application/json".to_vec())
            .unwrap();

        let size = meta.serialized_size();
        let mut buf = vec![0u8; size];
        let written = meta.write_to(&mut buf).unwrap();
        assert_eq!(written, size);

        let restored = Metadata::from_bytes(&buf).unwrap();
        assert_eq!(meta, restored);
    }

    #[test]
    fn test_roundtrip_empty_value() {
        let mut meta = Metadata::new();
        meta.insert("flag", Vec::new()).unwrap();

        let size = meta.serialized_size();
        let mut buf = vec![0u8; size];
        meta.write_to(&mut buf).unwrap();

        let restored = Metadata::from_bytes(&buf).unwrap();
        assert_eq!(restored.get("flag"), Some([].as_slice()));
    }

    #[test]
    fn test_write_to_buffer_too_small() {
        let mut meta = Metadata::new();
        meta.insert("k", b"v".to_vec()).unwrap();

        let mut buf = [0u8; 1]; // too small
        assert!(meta.write_to(&mut buf).is_err());
    }

    #[test]
    fn test_from_bytes_truncated() {
        assert!(Metadata::from_bytes(&[]).is_err());
        assert!(Metadata::from_bytes(&[0]).is_err());

        // entry_count=1 but no entry data
        assert!(Metadata::from_bytes(&[1, 0]).is_err());
    }

    #[test]
    fn test_from_string_map() {
        let mut map = HashMap::new();
        map.insert("k1".to_string(), "v1".to_string());
        map.insert("k2".to_string(), "v2".to_string());

        let meta = Metadata::from_string_map(&map);
        assert_eq!(meta.len(), 2);
        assert_eq!(meta.get_str("k1"), Some("v1"));
        assert_eq!(meta.get_str("k2"), Some("v2"));

        // Entries should be sorted by key
        let keys: Vec<&str> = meta.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["k1", "k2"]);
    }

    #[test]
    fn test_from_string_map_deterministic_serialization() {
        let mut map = HashMap::new();
        map.insert("zebra".to_string(), "z".to_string());
        map.insert("alpha".to_string(), "a".to_string());
        map.insert("middle".to_string(), "m".to_string());

        // Serialize multiple times — must produce identical bytes.
        let meta1 = Metadata::from_string_map(&map);
        let meta2 = Metadata::from_string_map(&map);

        let mut buf1 = vec![0u8; meta1.serialized_size()];
        let mut buf2 = vec![0u8; meta2.serialized_size()];
        meta1.write_to(&mut buf1).unwrap();
        meta2.write_to(&mut buf2).unwrap();

        assert_eq!(buf1, buf2, "Serialized bytes must be deterministic");

        // Verify sort order
        let keys: Vec<&str> = meta1.iter().map(|(k, _)| k).collect();
        assert_eq!(keys, vec!["alpha", "middle", "zebra"]);
    }

    #[test]
    fn test_to_string_map() {
        let mut meta = Metadata::new();
        meta.insert("k1", b"v1".to_vec()).unwrap();
        meta.insert("k2", b"v2".to_vec()).unwrap();

        let map = meta.to_string_map();
        assert_eq!(map.get("k1"), Some(&"v1".to_string()));
        assert_eq!(map.get("k2"), Some(&"v2".to_string()));
    }

    #[test]
    fn test_string_map_roundtrip() {
        let mut original = HashMap::new();
        original.insert("session_id".to_string(), "abc-123".to_string());
        original.insert("priority".to_string(), "high".to_string());

        let meta = Metadata::from_string_map(&original);
        let restored = meta.to_string_map();

        assert_eq!(original, restored);
    }

    #[test]
    fn test_iter() {
        let mut meta = Metadata::new();
        meta.insert("a", b"1".to_vec()).unwrap();
        meta.insert("b", b"2".to_vec()).unwrap();

        let entries: Vec<_> = meta.iter().collect();
        assert_eq!(entries.len(), 2);
        assert!(entries.contains(&("a", b"1".as_slice())));
        assert!(entries.contains(&("b", b"2".as_slice())));
    }

    #[test]
    fn test_empty_write_returns_zero() {
        let meta = Metadata::new();
        let mut buf = [0u8; 64];
        let written = meta.write_to(&mut buf).unwrap();
        assert_eq!(written, 0);
    }
}
