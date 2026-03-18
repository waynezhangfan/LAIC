//! Skill Contract Definitions
//!
//! Defines the core traits and types for skill contracts.

use crate::error::{Result, SerializationError};
use arrow::array::{
    Array, BinaryArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

/// Skill descriptor
#[derive(Debug, Clone)]
pub struct SkillDescriptor {
    /// Unique skill identifier
    pub id: String,
    /// Skill name
    pub name: String,
    /// Version
    pub version: String,
}

impl SkillDescriptor {
    /// Create a new skill descriptor
    pub fn new(id: impl Into<String>, name: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            version: version.into(),
        }
    }
}

/// Skill contract trait
pub trait SkillContract: Send + Sync {
    /// Input type
    type Input: ArrowSerializable;
    /// Output type
    type Output: ArrowSerializable;

    /// Get skill ID
    fn skill_id(&self) -> &str;
    /// Get skill name
    fn name(&self) -> &str;
    /// Get version
    fn version(&self) -> &str;

    /// Get skill descriptor
    fn descriptor(&self) -> SkillDescriptor {
        SkillDescriptor::new(self.skill_id(), self.name(), self.version())
    }
}

/// Arrow serialization trait
pub trait ArrowSerializable: Sized + Send {
    /// Serialize to Arrow IPC bytes
    fn to_arrow_ipc(&self) -> Result<Vec<u8>>;
    /// Deserialize from Arrow IPC bytes
    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self>;
}

/// Write a RecordBatch to Arrow IPC bytes.
pub fn write_ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buffer, &batch.schema())
            .map_err(SerializationError::from)?;
        writer.write(batch).map_err(SerializationError::from)?;
        writer.finish().map_err(SerializationError::from)?;
    }
    Ok(buffer)
}

/// Read a RecordBatch from Arrow IPC bytes.
pub fn read_ipc(bytes: &[u8]) -> Result<RecordBatch> {
    let cursor = Cursor::new(bytes);
    let mut reader = StreamReader::try_new(cursor, None).map_err(SerializationError::from)?;
    Ok(reader
        .next()
        .ok_or_else(|| {
            SerializationError::InvalidFormat("No record batch in IPC data".to_string())
        })?
        .map_err(SerializationError::from)?)
}

impl ArrowSerializable for String {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = StringArray::from(vec![self.as_str()]);
        let schema = Schema::new(vec![Field::new("value", DataType::Utf8, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| SerializationError::InvalidFormat("Expected StringArray".to_string()))?;
        Ok(array.value(0).to_string())
    }
}

impl ArrowSerializable for Vec<u8> {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = BinaryArray::from(vec![self.as_slice()]);
        let schema = Schema::new(vec![Field::new("value", DataType::Binary, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| SerializationError::InvalidFormat("Expected BinaryArray".to_string()))?;
        Ok(array.value(0).to_vec())
    }
}

impl ArrowSerializable for i32 {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Int32Array::from(vec![*self]);
        let schema = Schema::new(vec![Field::new("value", DataType::Int32, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| SerializationError::InvalidFormat("Expected Int32Array".to_string()))?;
        Ok(array.value(0))
    }
}

impl ArrowSerializable for i64 {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Int64Array::from(vec![*self]);
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| SerializationError::InvalidFormat("Expected Int64Array".to_string()))?;
        Ok(array.value(0))
    }
}

impl ArrowSerializable for f32 {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Float32Array::from(vec![*self]);
        let schema = Schema::new(vec![Field::new("value", DataType::Float32, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat("Expected Float32Array".to_string())
            })?;
        Ok(array.value(0))
    }
}

impl ArrowSerializable for f64 {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Float64Array::from(vec![*self]);
        let schema = Schema::new(vec![Field::new("value", DataType::Float64, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat("Expected Float64Array".to_string())
            })?;
        Ok(array.value(0))
    }
}

// ============================================================================
// Additional ArrowSerializable impls (Phase 13.1)
// ============================================================================

impl ArrowSerializable for Vec<f32> {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Float32Array::from(self.clone());
        let schema = Schema::new(vec![Field::new("values", DataType::Float32, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat("Expected Float32Array".to_string())
            })?;
        Ok(array.values().to_vec())
    }
}

impl ArrowSerializable for Vec<f64> {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = Float64Array::from(self.clone());
        let schema = Schema::new(vec![Field::new("values", DataType::Float64, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat("Expected Float64Array".to_string())
            })?;
        Ok(array.values().to_vec())
    }
}

impl ArrowSerializable for Vec<String> {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let refs: Vec<&str> = self.iter().map(|s| s.as_str()).collect();
        let array = StringArray::from(refs);
        let schema = Schema::new(vec![Field::new("values", DataType::Utf8, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| SerializationError::InvalidFormat("Expected StringArray".to_string()))?;
        Ok((0..array.len())
            .map(|i| array.value(i).to_string())
            .collect())
    }
}

impl ArrowSerializable for bool {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = BooleanArray::from(vec![*self]);
        let schema = Schema::new(vec![Field::new("value", DataType::Boolean, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat("Expected BooleanArray".to_string())
            })?;
        Ok(array.value(0))
    }
}

impl ArrowSerializable for RecordBatch {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        write_ipc(self)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        read_ipc(bytes)
    }
}

/// Tensor element data type.
///
/// Covers the most common numeric types used in AI workloads.
/// The `as_str()` / `from_str()` representations are used in Arrow schema
/// metadata (`laic.tensor.dtype`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TensorDType {
    Float32,
    Float64,
    Int32,
    Int64,
    Int16,
    Int8,
    UInt8,
    Bool,
}

impl TensorDType {
    /// Number of bytes per element.
    pub fn byte_size(&self) -> usize {
        match self {
            TensorDType::Float32 => 4,
            TensorDType::Float64 => 8,
            TensorDType::Int32 => 4,
            TensorDType::Int64 => 8,
            TensorDType::Int16 => 2,
            TensorDType::Int8 => 1,
            TensorDType::UInt8 => 1,
            TensorDType::Bool => 1,
        }
    }

    /// Convert to corresponding Arrow `DataType`.
    pub fn to_arrow_type(&self) -> DataType {
        match self {
            TensorDType::Float32 => DataType::Float32,
            TensorDType::Float64 => DataType::Float64,
            TensorDType::Int32 => DataType::Int32,
            TensorDType::Int64 => DataType::Int64,
            TensorDType::Int16 => DataType::Int16,
            TensorDType::Int8 => DataType::Int8,
            TensorDType::UInt8 => DataType::UInt8,
            TensorDType::Bool => DataType::Boolean,
        }
    }

    /// Short string identifier for Arrow schema metadata.
    pub fn as_str(&self) -> &'static str {
        match self {
            TensorDType::Float32 => "f32",
            TensorDType::Float64 => "f64",
            TensorDType::Int32 => "i32",
            TensorDType::Int64 => "i64",
            TensorDType::Int16 => "i16",
            TensorDType::Int8 => "i8",
            TensorDType::UInt8 => "u8",
            TensorDType::Bool => "bool",
        }
    }
}

impl std::str::FromStr for TensorDType {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "f32" => Ok(TensorDType::Float32),
            "f64" => Ok(TensorDType::Float64),
            "i32" => Ok(TensorDType::Int32),
            "i64" => Ok(TensorDType::Int64),
            "i16" => Ok(TensorDType::Int16),
            "i8" => Ok(TensorDType::Int8),
            "u8" => Ok(TensorDType::UInt8),
            "bool" => Ok(TensorDType::Bool),
            _ => Err(format!("Unknown tensor dtype: {}", s)),
        }
    }
}

/// A tensor payload for transmitting multi-dimensional numeric data over LAIC.
///
/// `TensorPayload` is a **transport format**, not a computation library.
/// Data is stored as raw bytes in row-major (C-contiguous), little-endian order,
/// matching the Arrow IPC byte-order convention.
///
/// # Arrow IPC Schema Convention
///
/// ```text
/// Schema {
///   fields: [Field("data", Binary, nullable=false)],
///   metadata: {
///     "laic.tensor.dtype":   "f32",       // TensorDType::as_str()
///     "laic.tensor.shape":   "[768]",     // JSON array
///     "laic.tensor.version": "1",
///   }
/// }
/// ```
///
/// # Examples
///
/// ```
/// use laic_core::contract::TensorPayload;
///
/// let embedding = vec![0.1f32, 0.2, 0.3];
/// let tensor = TensorPayload::from_f32(&[3], &embedding);
/// assert_eq!(tensor.shape(), &[3]);
/// assert_eq!(tensor.num_elements(), 3);
///
/// let recovered = tensor.to_f32_vec().unwrap();
/// assert_eq!(recovered, embedding);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct TensorPayload {
    dtype: TensorDType,
    shape: Vec<usize>,
    data: Vec<u8>, // row-major, little-endian
}

impl TensorPayload {
    /// Create a new tensor payload with validation.
    ///
    /// Returns an error if `data.len()` does not match
    /// `shape.iter().product() * dtype.byte_size()`.
    pub fn new(dtype: TensorDType, shape: Vec<usize>, data: Vec<u8>) -> Result<Self> {
        let expected = Self::compute_byte_size(&shape, dtype);
        if data.len() != expected {
            return Err(SerializationError::Tensor(format!(
                "Data size mismatch: expected {} bytes for shape {:?} with dtype {}, got {}",
                expected,
                shape,
                dtype.as_str(),
                data.len()
            ))
            .into());
        }
        Ok(Self { dtype, shape, data })
    }

    /// Convenience constructor from an f32 slice.
    ///
    /// # Panics (debug builds)
    ///
    /// Panics if the number of elements implied by `shape` does not match
    /// `values.len()`.
    pub fn from_f32(shape: &[usize], values: &[f32]) -> Self {
        let expected: usize = shape.iter().product();
        debug_assert_eq!(
            expected,
            values.len(),
            "TensorPayload::from_f32: shape {:?} implies {} elements, but got {}",
            shape,
            expected,
            values.len()
        );
        let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        Self {
            dtype: TensorDType::Float32,
            shape: shape.to_vec(),
            data,
        }
    }

    /// Convenience constructor from an f64 slice.
    ///
    /// # Panics (debug builds)
    ///
    /// Panics if the number of elements implied by `shape` does not match
    /// `values.len()`.
    pub fn from_f64(shape: &[usize], values: &[f64]) -> Self {
        let expected: usize = shape.iter().product();
        debug_assert_eq!(
            expected,
            values.len(),
            "TensorPayload::from_f64: shape {:?} implies {} elements, but got {}",
            shape,
            expected,
            values.len()
        );
        let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        Self {
            dtype: TensorDType::Float64,
            shape: shape.to_vec(),
            data,
        }
    }

    /// Convert the raw bytes back to `Vec<f32>`.
    /// Returns `None` if dtype is not Float32.
    pub fn to_f32_vec(&self) -> Option<Vec<f32>> {
        if self.dtype != TensorDType::Float32 {
            return None;
        }
        Some(
            self.data
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect(),
        )
    }

    /// Convert the raw bytes back to `Vec<f64>`.
    /// Returns `None` if dtype is not Float64.
    pub fn to_f64_vec(&self) -> Option<Vec<f64>> {
        if self.dtype != TensorDType::Float64 {
            return None;
        }
        Some(
            self.data
                .chunks_exact(8)
                .map(|c| f64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]))
                .collect(),
        )
    }

    /// Tensor shape.
    pub fn shape(&self) -> &[usize] {
        &self.shape
    }

    /// Element data type.
    pub fn dtype(&self) -> TensorDType {
        self.dtype
    }

    /// Total number of elements (product of shape dimensions).
    /// For an empty shape (scalar), returns 1.
    pub fn num_elements(&self) -> usize {
        self.shape.iter().product::<usize>()
    }

    /// Total byte size of the raw data buffer.
    pub fn byte_size(&self) -> usize {
        self.data.len()
    }

    /// Raw data bytes (row-major, little-endian).
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    fn compute_byte_size(shape: &[usize], dtype: TensorDType) -> usize {
        let num_elements: usize = shape.iter().product();
        num_elements * dtype.byte_size()
    }

    /// Metadata key for dtype in Arrow schema.
    const META_DTYPE: &'static str = "laic.tensor.dtype";
    /// Metadata key for shape in Arrow schema.
    const META_SHAPE: &'static str = "laic.tensor.shape";
    /// Metadata key for format version in Arrow schema.
    const META_VERSION: &'static str = "laic.tensor.version";
    /// Current metadata version.
    const VERSION: &'static str = "1";
}

impl ArrowSerializable for TensorPayload {
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        let array = BinaryArray::from(vec![self.data.as_slice()]);

        let shape_json = format!(
            "[{}]",
            self.shape
                .iter()
                .map(|d| d.to_string())
                .collect::<Vec<_>>()
                .join(",")
        );

        let mut metadata = HashMap::new();
        metadata.insert(
            Self::META_DTYPE.to_string(),
            self.dtype.as_str().to_string(),
        );
        metadata.insert(Self::META_SHAPE.to_string(), shape_json);
        metadata.insert(Self::META_VERSION.to_string(), Self::VERSION.to_string());

        let schema =
            Schema::new_with_metadata(vec![Field::new("data", DataType::Binary, false)], metadata);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)])
            .map_err(SerializationError::from)?;
        write_ipc(&batch)
    }

    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        let batch = read_ipc(bytes)?;
        let schema = batch.schema();
        let metadata = schema.metadata();

        // Parse dtype
        let dtype_str = metadata.get(Self::META_DTYPE).ok_or_else(|| {
            SerializationError::InvalidFormat("Missing laic.tensor.dtype metadata".to_string())
        })?;
        let dtype = dtype_str
            .parse::<TensorDType>()
            .map_err(SerializationError::Tensor)?;

        // Parse shape from JSON array
        let shape_str = metadata.get(Self::META_SHAPE).ok_or_else(|| {
            SerializationError::InvalidFormat("Missing laic.tensor.shape metadata".to_string())
        })?;
        let shape = Self::parse_shape_json(shape_str)?;

        // Extract binary data
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                SerializationError::InvalidFormat(
                    "Expected BinaryArray for tensor data".to_string(),
                )
            })?;
        let data = array.value(0).to_vec();

        TensorPayload::new(dtype, shape, data)
    }
}

impl TensorPayload {
    /// Parse a JSON array string like "[768]" or "[3,224,224]" into Vec<usize>.
    fn parse_shape_json(s: &str) -> Result<Vec<usize>> {
        let trimmed = s.trim();
        if !trimmed.starts_with('[') || !trimmed.ends_with(']') {
            return Err(
                SerializationError::InvalidFormat(format!("Invalid shape format: {}", s)).into(),
            );
        }
        let inner = &trimmed[1..trimmed.len() - 1];
        if inner.trim().is_empty() {
            return Ok(vec![]);
        }
        inner
            .split(',')
            .map(|part| {
                part.trim().parse::<usize>().map_err(|_| {
                    SerializationError::InvalidFormat(format!(
                        "Invalid dimension in shape: {}",
                        part.trim()
                    ))
                    .into()
                })
            })
            .collect()
    }
}

/// Raw bytes newtype for passing opaque payloads through LAIC without
/// Arrow serialization overhead.
///
/// When upper-layer protocols (MCP, A2A, custom JSON-RPC) run on top of LAIC,
/// they already have their own serialization. Wrapping their bytes in Arrow
/// is pure waste. `RawBytes` implements `ArrowSerializable` as an identity
/// passthrough — `to_arrow_ipc` returns the inner bytes directly, and
/// `from_arrow_ipc` wraps them back without any transformation.
///
/// # Examples
///
/// ```
/// use laic_core::contract::{ArrowSerializable, RawBytes};
///
/// let original = RawBytes::from(vec![1, 2, 3]);
/// let wire = original.to_arrow_ipc().unwrap();
/// let restored = RawBytes::from_arrow_ipc(&wire).unwrap();
/// assert_eq!(original, restored);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawBytes(pub Vec<u8>);

impl RawBytes {
    /// Create empty raw bytes.
    pub fn new() -> Self {
        Self(Vec::new())
    }

    /// Return inner bytes as a slice.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume and return the inner `Vec<u8>`.
    pub fn into_inner(self) -> Vec<u8> {
        self.0
    }
}

impl Default for RawBytes {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Vec<u8>> for RawBytes {
    fn from(v: Vec<u8>) -> Self {
        Self(v)
    }
}

impl From<RawBytes> for Vec<u8> {
    fn from(r: RawBytes) -> Self {
        r.0
    }
}

impl ArrowSerializable for RawBytes {
    /// Identity passthrough — returns the inner bytes without Arrow wrapping.
    fn to_arrow_ipc(&self) -> Result<Vec<u8>> {
        Ok(self.0.clone())
    }

    /// Identity passthrough — wraps the bytes without Arrow parsing.
    fn from_arrow_ipc(bytes: &[u8]) -> Result<Self> {
        Ok(Self(bytes.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_descriptor_new() {
        let desc = SkillDescriptor::new("test-id", "Test Skill", "1.0.0");
        assert_eq!(desc.id, "test-id");
        assert_eq!(desc.name, "Test Skill");
        assert_eq!(desc.version, "1.0.0");
    }

    #[test]
    fn test_skill_descriptor_with_string() {
        let desc = SkillDescriptor::new(
            String::from("id"),
            String::from("name"),
            String::from("1.0"),
        );
        assert_eq!(desc.id, "id");
        assert_eq!(desc.name, "name");
        assert_eq!(desc.version, "1.0");
    }

    #[test]
    fn test_skill_descriptor_clone() {
        let desc1 = SkillDescriptor::new("id", "name", "1.0");
        let desc2 = desc1.clone();
        assert_eq!(desc1.id, desc2.id);
        assert_eq!(desc1.name, desc2.name);
        assert_eq!(desc1.version, desc2.version);
    }

    #[test]
    fn test_skill_descriptor_debug() {
        let desc = SkillDescriptor::new("id", "name", "1.0");
        let debug_str = format!("{:?}", desc);
        assert!(debug_str.contains("id"));
        assert!(debug_str.contains("name"));
        assert!(debug_str.contains("1.0"));
    }

    #[test]
    fn test_arrow_string_roundtrip() {
        let original = "Hello, LAIC!".to_string();
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = String::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_string_empty() {
        let original = String::new();
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = String::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_string_unicode() {
        let original = "你好，世界！🚀".to_string();
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = String::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_bytes_roundtrip() {
        let original = vec![0u8, 1, 2, 3, 255, 128];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<u8>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_bytes_empty() {
        let original: Vec<u8> = vec![];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<u8>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_i32_roundtrip() {
        let original: i32 = 42;
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = i32::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_i32_negative() {
        let original: i32 = -12345;
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = i32::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_i64_roundtrip() {
        let original: i64 = 9_223_372_036_854_775_807;
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = i64::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_f32_roundtrip() {
        let original: f32 = std::f32::consts::PI;
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = f32::from_arrow_ipc(&bytes).unwrap();
        assert!((original - recovered).abs() < f32::EPSILON);
    }

    #[test]
    fn test_arrow_f64_roundtrip() {
        let original: f64 = std::f64::consts::PI;
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = f64::from_arrow_ipc(&bytes).unwrap();
        assert!((original - recovered).abs() < f64::EPSILON);
    }

    // ========================================================================
    // RawBytes (P9.1) Tests
    // ========================================================================

    #[test]
    fn test_raw_bytes_roundtrip() {
        let original = RawBytes::from(vec![1, 2, 3, 4, 5]);
        let wire = original.to_arrow_ipc().unwrap();
        let restored = RawBytes::from_arrow_ipc(&wire).unwrap();
        assert_eq!(original, restored);
    }

    #[test]
    fn test_raw_bytes_empty() {
        let original = RawBytes::new();
        let wire = original.to_arrow_ipc().unwrap();
        let restored = RawBytes::from_arrow_ipc(&wire).unwrap();
        assert_eq!(original, restored);
        assert!(wire.is_empty());
    }

    #[test]
    fn test_raw_bytes_large_payload() {
        let data = vec![42u8; 100_000];
        let original = RawBytes::from(data.clone());
        let wire = original.to_arrow_ipc().unwrap();
        let restored = RawBytes::from_arrow_ipc(&wire).unwrap();
        assert_eq!(restored.0.len(), 100_000);
        assert_eq!(restored.0, data);
    }

    #[test]
    fn test_raw_bytes_identity_passthrough() {
        // Verify that to_arrow_ipc returns exact bytes (no Arrow wrapping)
        let data = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let raw = RawBytes::from(data.clone());
        let wire = raw.to_arrow_ipc().unwrap();
        assert_eq!(
            wire, data,
            "RawBytes should pass through without Arrow overhead"
        );
    }

    #[test]
    fn test_raw_bytes_from_into_vec() {
        let v = vec![1, 2, 3];
        let raw = RawBytes::from(v.clone());
        assert_eq!(raw.as_bytes(), &[1, 2, 3]);
        let back: Vec<u8> = raw.into();
        assert_eq!(back, v);
    }

    #[test]
    fn test_raw_bytes_default() {
        let raw = RawBytes::default();
        assert!(raw.0.is_empty());
    }

    #[test]
    fn test_raw_bytes_into_inner() {
        let raw = RawBytes::from(vec![10, 20, 30]);
        let inner = raw.into_inner();
        assert_eq!(inner, vec![10, 20, 30]);
    }

    // ========================================================================
    // TensorDType Tests (Phase 13.1)
    // ========================================================================

    #[test]
    fn test_tensor_dtype_byte_size() {
        assert_eq!(TensorDType::Float32.byte_size(), 4);
        assert_eq!(TensorDType::Float64.byte_size(), 8);
        assert_eq!(TensorDType::Int32.byte_size(), 4);
        assert_eq!(TensorDType::Int64.byte_size(), 8);
        assert_eq!(TensorDType::Int16.byte_size(), 2);
        assert_eq!(TensorDType::Int8.byte_size(), 1);
        assert_eq!(TensorDType::UInt8.byte_size(), 1);
        assert_eq!(TensorDType::Bool.byte_size(), 1);
    }

    #[test]
    fn test_tensor_dtype_str_roundtrip() {
        let dtypes = [
            TensorDType::Float32,
            TensorDType::Float64,
            TensorDType::Int32,
            TensorDType::Int64,
            TensorDType::Int16,
            TensorDType::Int8,
            TensorDType::UInt8,
            TensorDType::Bool,
        ];
        for dt in &dtypes {
            let s = dt.as_str();
            let recovered: TensorDType = s.parse().unwrap();
            assert_eq!(*dt, recovered);
        }
    }

    #[test]
    fn test_tensor_dtype_from_str_invalid() {
        assert!("float32".parse::<TensorDType>().is_err());
        assert!("".parse::<TensorDType>().is_err());
        assert!("f16".parse::<TensorDType>().is_err());
    }

    #[test]
    fn test_tensor_dtype_to_arrow_type() {
        assert_eq!(TensorDType::Float32.to_arrow_type(), DataType::Float32);
        assert_eq!(TensorDType::Float64.to_arrow_type(), DataType::Float64);
        assert_eq!(TensorDType::Int32.to_arrow_type(), DataType::Int32);
        assert_eq!(TensorDType::Bool.to_arrow_type(), DataType::Boolean);
    }

    // ========================================================================
    // TensorPayload Tests (Phase 13.1)
    // ========================================================================

    #[test]
    fn test_tensor_f32_roundtrip() {
        let values: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
        let tensor = TensorPayload::from_f32(&[768], &values);
        assert_eq!(tensor.shape(), &[768]);
        assert_eq!(tensor.dtype(), TensorDType::Float32);
        assert_eq!(tensor.num_elements(), 768);
        assert_eq!(tensor.byte_size(), 768 * 4);

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.shape(), &[768]);
        assert_eq!(recovered.dtype(), TensorDType::Float32);
        assert_eq!(recovered.to_f32_vec().unwrap(), values);
    }

    #[test]
    fn test_tensor_f64_roundtrip() {
        let values = vec![1.0f64, 2.0, 3.0, 4.0];
        let tensor = TensorPayload::from_f64(&[2, 2], &values);
        assert_eq!(tensor.shape(), &[2, 2]);
        assert_eq!(tensor.num_elements(), 4);

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.to_f64_vec().unwrap(), values);
    }

    #[test]
    fn test_tensor_multidimensional() {
        // 3x224x224 shape (image-like), but with tiny data for test speed
        let shape = vec![3, 4, 4];
        let values: Vec<f32> = (0..48).map(|i| i as f32).collect();
        let tensor = TensorPayload::from_f32(&shape, &values);
        assert_eq!(tensor.num_elements(), 48);
        assert_eq!(tensor.byte_size(), 48 * 4);

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.shape(), &[3, 4, 4]);
        assert_eq!(recovered.to_f32_vec().unwrap(), values);
    }

    #[test]
    fn test_tensor_scalar() {
        // Empty shape = scalar, product is 1 by mathematical convention
        let tensor = TensorPayload::from_f32(&[], &[42.0]);
        assert_eq!(tensor.num_elements(), 1);
        assert_eq!(tensor.byte_size(), 4);

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.shape(), &[] as &[usize]);
        assert_eq!(recovered.to_f32_vec().unwrap(), vec![42.0]);
    }

    #[test]
    fn test_tensor_zero_elements() {
        // Shape with a zero dimension = zero elements
        let tensor = TensorPayload::from_f32(&[0], &[]);
        assert_eq!(tensor.num_elements(), 0);
        assert_eq!(tensor.byte_size(), 0);

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.shape(), &[0]);
        assert!(recovered.to_f32_vec().unwrap().is_empty());
    }

    #[test]
    fn test_tensor_new_size_mismatch() {
        let result = TensorPayload::new(TensorDType::Float32, vec![4], vec![0; 8]);
        assert!(result.is_err(), "4 f32 elements need 16 bytes, not 8");
    }

    #[test]
    fn test_tensor_new_valid() {
        let data = vec![0u8; 12]; // 3 x i32
        let tensor = TensorPayload::new(TensorDType::Int32, vec![3], data).unwrap();
        assert_eq!(tensor.num_elements(), 3);
    }

    #[test]
    fn test_tensor_to_f32_wrong_dtype() {
        let tensor = TensorPayload::from_f64(&[2], &[1.0, 2.0]);
        assert!(tensor.to_f32_vec().is_none());
    }

    #[test]
    fn test_tensor_to_f64_wrong_dtype() {
        let tensor = TensorPayload::from_f32(&[2], &[1.0, 2.0]);
        assert!(tensor.to_f64_vec().is_none());
    }

    #[test]
    fn test_tensor_i32_via_new() {
        let values: Vec<i32> = vec![10, 20, 30];
        let data: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        let tensor = TensorPayload::new(TensorDType::Int32, vec![3], data).unwrap();

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.dtype(), TensorDType::Int32);
        assert_eq!(recovered.shape(), &[3]);
        // Verify raw data matches
        let recovered_values: Vec<i32> = recovered
            .data()
            .chunks_exact(4)
            .map(|c| i32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect();
        assert_eq!(recovered_values, values);
    }

    #[test]
    fn test_tensor_bool_via_new() {
        let data = vec![1u8, 0, 1]; // true, false, true
        let tensor = TensorPayload::new(TensorDType::Bool, vec![3], data.clone()).unwrap();

        let ipc = tensor.to_arrow_ipc().unwrap();
        let recovered = TensorPayload::from_arrow_ipc(&ipc).unwrap();
        assert_eq!(recovered.dtype(), TensorDType::Bool);
        assert_eq!(recovered.data(), &data);
    }

    #[test]
    fn test_tensor_equality() {
        let a = TensorPayload::from_f32(&[3], &[1.0, 2.0, 3.0]);
        let b = TensorPayload::from_f32(&[3], &[1.0, 2.0, 3.0]);
        assert_eq!(a, b);

        let c = TensorPayload::from_f32(&[3], &[1.0, 2.0, 4.0]);
        assert_ne!(a, c);
    }

    #[test]
    fn test_tensor_clone() {
        let original = TensorPayload::from_f32(&[2], &[1.0, 2.0]);
        let cloned = original.clone();
        assert_eq!(original, cloned);
    }

    // ========================================================================
    // Vec<f32>, Vec<f64>, Vec<String>, bool, RecordBatch Tests (Phase 13.1)
    // ========================================================================

    #[test]
    fn test_arrow_vec_f32_roundtrip() {
        let original: Vec<f32> = vec![1.0, 2.5, -3.7, 0.0, f32::MAX];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<f32>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_f32_empty() {
        let original: Vec<f32> = vec![];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<f32>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_f32_embedding() {
        // 768-dim embedding, typical for BERT/sentence-transformers
        let original: Vec<f32> = (0..768).map(|i| i as f32 * 0.001).collect();
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<f32>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original.len(), recovered.len());
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_f64_roundtrip() {
        let original: Vec<f64> = vec![1.0, 2.5, -3.7, std::f64::consts::PI];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<f64>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_f64_empty() {
        let original: Vec<f64> = vec![];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<f64>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_string_roundtrip() {
        let original: Vec<String> =
            vec!["hello".to_string(), "world".to_string(), "LAIC".to_string()];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<String>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_string_empty() {
        let original: Vec<String> = vec![];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<String>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_vec_string_unicode() {
        let original = vec!["你好".to_string(), "🚀".to_string(), "".to_string()];
        let bytes = original.to_arrow_ipc().unwrap();
        let recovered = Vec::<String>::from_arrow_ipc(&bytes).unwrap();
        assert_eq!(original, recovered);
    }

    #[test]
    fn test_arrow_bool_true() {
        let bytes = true.to_arrow_ipc().unwrap();
        let recovered = bool::from_arrow_ipc(&bytes).unwrap();
        assert!(recovered);
    }

    #[test]
    fn test_arrow_bool_false() {
        let bytes = false.to_arrow_ipc().unwrap();
        let recovered = bool::from_arrow_ipc(&bytes).unwrap();
        assert!(!recovered);
    }

    #[test]
    fn test_arrow_record_batch_roundtrip() {
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("score", DataType::Float32, false),
        ]);
        let names = StringArray::from(vec!["alice", "bob"]);
        let scores = Float32Array::from(vec![95.5, 87.3]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(names), Arc::new(scores)])
            .unwrap();

        let bytes = batch.to_arrow_ipc().unwrap();
        let recovered = RecordBatch::from_arrow_ipc(&bytes).unwrap();

        assert_eq!(recovered.num_rows(), 2);
        assert_eq!(recovered.num_columns(), 2);

        let recovered_names = recovered
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(recovered_names.value(0), "alice");
        assert_eq!(recovered_names.value(1), "bob");

        let recovered_scores = recovered
            .column(1)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!((recovered_scores.value(0) - 95.5).abs() < f32::EPSILON);
        assert!((recovered_scores.value(1) - 87.3).abs() < f32::EPSILON);
    }
}
