//! AST types for the LAIC IDL.

/// A complete `.laic` file.
#[derive(Debug, Clone)]
pub struct LaicFile {
    /// File-level version declaration (e.g., "1.0.0").
    pub version: String,
    /// Skill definitions in declaration order.
    pub skills: Vec<SkillDef>,
}

/// A single `skill { ... }` block.
#[derive(Debug, Clone)]
pub struct SkillDef {
    /// Skill name (identifier used in code generation).
    pub name: String,
    /// Wire protocol skill ID (the `id = "..."` value).
    pub id: String,
    /// Input struct definition.
    pub input: StructDef,
    /// Output struct definition.
    pub output: StructDef,
    /// Optional error variants.
    pub errors: Vec<ErrorVariant>,
}

/// A struct definition (used for input and output).
#[derive(Debug, Clone)]
pub struct StructDef {
    /// Struct name (e.g., "EmbeddingInput").
    pub name: String,
    /// Fields in declaration order.
    pub fields: Vec<FieldDef>,
}

/// A single field in a struct.
#[derive(Debug, Clone)]
pub struct FieldDef {
    /// Field name.
    pub name: String,
    /// Field type.
    pub ty: LaicType,
    /// Optional default value.
    pub default: Option<Literal>,
}

/// Types supported by the LAIC IDL.
#[derive(Debug, Clone, PartialEq)]
pub enum LaicType {
    String,
    Bytes,
    Bool,
    I8,
    I16,
    I32,
    I64,
    U8,
    F32,
    F64,
    /// Tensor with element dtype and shape dimensions.
    Tensor {
        dtype: TensorElementType,
        dims: Vec<Dimension>,
    },
    /// List of elements: `list<T>`.
    List(Box<LaicType>),
    /// Optional value: `optional<T>`.
    Optional(Box<LaicType>),
    /// Map from key to value: `map<K, V>`.
    Map(Box<LaicType>, Box<LaicType>),
}

/// Tensor element types (subset of LaicType scalars).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TensorElementType {
    F32,
    F64,
    I8,
    I16,
    I32,
    I64,
    U8,
    Bool,
}

impl TensorElementType {
    /// Return the IDL source representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            TensorElementType::F32 => "f32",
            TensorElementType::F64 => "f64",
            TensorElementType::I8 => "i8",
            TensorElementType::I16 => "i16",
            TensorElementType::I32 => "i32",
            TensorElementType::I64 => "i64",
            TensorElementType::U8 => "u8",
            TensorElementType::Bool => "bool",
        }
    }
}

/// A single dimension in a tensor shape.
#[derive(Debug, Clone, PartialEq)]
pub enum Dimension {
    /// Fixed size (e.g., `768`).
    Fixed(usize),
    /// Dynamic/wildcard (e.g., `_` or a named dim like `batch`).
    Dynamic(Option<String>),
}

/// A named error variant in an `error { ... }` block.
#[derive(Debug, Clone)]
pub struct ErrorVariant {
    /// Variant name (e.g., "INPUT_TOO_LONG").
    pub name: String,
    /// Numeric error code (positive integer).
    pub code: u16,
}

/// Literal values for field defaults.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    String(String),
    Integer(i64),
    Float(f64),
    Bool(bool),
}
