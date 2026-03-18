//! Codegen integration tests — verify generated code structure.

use tempfile::TempDir;

#[test]
fn test_compile_builder_rust() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/echo.laic"])
        .out_dir(out_dir)
        .rust()
        .run()
        .unwrap();

    let output_path = tmp.path().join("echo_laic.rs");
    assert!(output_path.exists(), "Generated file should exist");

    let code = std::fs::read_to_string(&output_path).unwrap();
    assert!(code.contains("pub struct EchoInput"));
    assert!(code.contains("pub struct EchoOutput"));
    assert!(code.contains("pub struct EchoContract;"));
    assert!(code.contains("impl ArrowSerializable for EchoInput"));
    assert!(code.contains("impl SkillContract for EchoContract"));
}

#[test]
fn test_compile_builder_python() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/echo.laic"])
        .out_dir(out_dir)
        .python()
        .run()
        .unwrap();

    let output_path = tmp.path().join("echo_laic.py");
    assert!(output_path.exists(), "Generated Python file should exist");

    let code = std::fs::read_to_string(&output_path).unwrap();
    assert!(code.contains("class EchoInput:"));
    assert!(code.contains("class EchoOutput:"));
    assert!(code.contains("def to_ipc(self)"));
    assert!(code.contains("def from_ipc(cls"));
}

#[test]
fn test_compile_builder_both_targets() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/embedding.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .run()
        .unwrap();

    assert!(tmp.path().join("embedding_laic.rs").exists());
    assert!(tmp.path().join("embedding_laic.py").exists());
}

#[test]
fn test_compile_builder_no_target_fails() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    let result = laicc::compile(&["tests/fixtures/echo.laic"])
        .out_dir(out_dir)
        .run();

    assert!(result.is_err());
}

#[test]
fn test_compile_builder_missing_file() {
    let tmp = TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    let result = laicc::compile(&["nonexistent.laic"])
        .out_dir(out_dir)
        .rust()
        .run();

    assert!(result.is_err());
}

#[test]
fn test_compile_to_rust_convenience() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;

    let code = laicc::compile_to_rust(src).unwrap();
    assert!(code.contains("pub struct EchoInput"));
    assert!(code.contains("impl ArrowSerializable for EchoInput"));
}

#[test]
fn test_compile_to_python_convenience() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;

    let code = laicc::compile_to_python(src).unwrap();
    assert!(code.contains("class EchoInput:"));
    assert!(code.contains("@dataclasses.dataclass"));
}

#[test]
fn test_rust_codegen_embedding_full() {
    let src = std::fs::read_to_string("tests/fixtures/embedding.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    // Struct fields
    assert!(code.contains("pub text: String"));
    assert!(code.contains("pub model: String"));
    assert!(code.contains("pub max_tokens: i32"));
    assert!(code.contains("pub embedding: TensorPayload"));
    assert!(code.contains("pub token_count: i32"));

    // Contract
    assert!(code.contains("pub struct EmbeddingContract;"));
    assert!(code.contains("type Input = EmbeddingInput"));
    assert!(code.contains("type Output = EmbeddingOutput"));
    assert!(code.contains("fn skill_id(&self) -> &str { \"text-embedding\" }"));

    // Error enum
    assert!(code.contains("pub enum EmbeddingError"));
    assert!(code.contains("InputTooLong = 1"));
    assert!(code.contains("ModelNotFound = 2"));
    assert!(code.contains("InferenceFailed = 3"));

    // Metadata
    assert!(code.contains("\"laic.skill_id\""));
    assert!(code.contains("\"text-embedding\""));

    // Default values in from_arrow_ipc
    assert!(code.contains("unwrap_or_else(|| \"default\".to_string())"));
    assert!(code.contains("unwrap_or_else(|| 512)"));

    // Shape validation for tensor
    assert!(code.contains("shape.len() != 1"));
    assert!(code.contains("shape[0] != 768"));

    // Shape parser helper
    assert!(code.contains("fn parse_shape_json"));
}

#[test]
fn test_python_codegen_embedding_full() {
    let src = std::fs::read_to_string("tests/fixtures/embedding.laic").unwrap();
    let code = laicc::compile_to_python(&src).unwrap();

    // Dataclass
    assert!(code.contains("@dataclasses.dataclass"));
    assert!(code.contains("class EmbeddingInput:"));
    assert!(code.contains("text: str"));
    assert!(code.contains("model: str = \"default\""));
    assert!(code.contains("max_tokens: int = 512"));

    // Class vars
    assert!(code.contains("SKILL_ID: ClassVar[str] = \"text-embedding\""));

    // Error enum
    assert!(code.contains("class EmbeddingError(enum.IntEnum):"));
    assert!(code.contains("INPUT_TOO_LONG = 1"));
    assert!(code.contains("MODEL_NOT_FOUND = 2"));
}

#[test]
fn test_multi_skill_codegen() {
    let src = std::fs::read_to_string("tests/fixtures/multi_skill.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    // Both skills should be generated
    assert!(code.contains("pub struct TokenizeInput"));
    assert!(code.contains("pub struct DetokenizeInput"));
    assert!(code.contains("pub struct TokenizeContract;"));
    assert!(code.contains("pub struct DetokenizeContract;"));
    assert!(code.contains("fn skill_id(&self) -> &str { \"tokenize\" }"));
    assert!(code.contains("fn skill_id(&self) -> &str { \"detokenize\" }"));
    assert!(code.contains("fn version(&self) -> &str { \"2.0.0\" }"));
}

#[test]
fn test_rust_codegen_list_types() {
    let src = std::fs::read_to_string("tests/fixtures/list_types.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    // Struct fields
    assert!(code.contains("pub texts: Vec<String>"));
    assert!(code.contains("pub weights: Vec<f32>"));
    assert!(code.contains("pub token_counts: Vec<i32>"));

    // List serialization (ListBuilder)
    assert!(code.contains("ListBuilder::new(StringBuilder::new())"));
    assert!(code.contains("ListBuilder::new(Float32Builder::new())"));
    assert!(code.contains("ListBuilder::new(Int32Builder::new())"));

    // List deserialization (ListArray)
    assert!(code.contains("downcast_ref::<ListArray>()"));
}

#[test]
fn test_python_codegen_list_types() {
    let src = std::fs::read_to_string("tests/fixtures/list_types.laic").unwrap();
    let code = laicc::compile_to_python(&src).unwrap();

    assert!(code.contains("texts: list[str]"));
    assert!(code.contains("weights: list[float]"));
    assert!(code.contains("token_counts: list[int]"));
    assert!(code.contains("pa.list_"));
}

#[test]
fn test_rust_codegen_optional_types() {
    let src = std::fs::read_to_string("tests/fixtures/optional_types.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    // Struct fields
    assert!(code.contains("pub max_results: Option<i32>"));
    assert!(code.contains("pub filter_tag: Option<String>"));
    assert!(code.contains("pub threshold: Option<f64>"));
    assert!(code.contains("pub next_cursor: Option<String>"));

    // Mixed with non-optional
    assert!(code.contains("pub query: String"));
    assert!(code.contains("pub results: Vec<String>"));
    assert!(code.contains("pub total_count: i32"));

    // Nullable in schema
    assert!(code.contains("true)"));
    // Non-nullable for required
    assert!(code.contains("false)"));
}

#[test]
fn test_python_codegen_optional_types() {
    let src = std::fs::read_to_string("tests/fixtures/optional_types.laic").unwrap();
    let code = laicc::compile_to_python(&src).unwrap();

    assert!(code.contains("max_results: Optional[int]"));
    assert!(code.contains("filter_tag: Optional[str]"));
    assert!(code.contains("threshold: Optional[float]"));
    assert!(code.contains("next_cursor: Optional[str]"));
    assert!(code.contains("from typing import ClassVar, Optional"));
    assert!(code.contains("nullable=True"));
}

#[test]
fn test_compile_builder_list_types() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/list_types.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .run()
        .unwrap();

    assert!(tmp.path().join("list_types_laic.rs").exists());
    assert!(tmp.path().join("list_types_laic.py").exists());
}

#[test]
fn test_compile_builder_optional_types() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/optional_types.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .run()
        .unwrap();

    assert!(tmp.path().join("optional_types_laic.rs").exists());
    assert!(tmp.path().join("optional_types_laic.py").exists());
}

// ============================================================================
// TypeScript codegen integration tests
// ============================================================================

#[test]
fn test_compile_to_typescript_convenience() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;

    let code = laicc::compile_to_typescript(src).unwrap();
    assert!(code.contains("export class EchoInput"));
    assert!(code.contains("export class EchoOutput"));
    assert!(code.contains("toIpc(): Uint8Array"));
    assert!(code.contains("static fromIpc(bytes: Uint8Array)"));
}

#[test]
fn test_compile_builder_typescript() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/echo.laic"])
        .out_dir(out_dir)
        .typescript()
        .run()
        .unwrap();

    let output_path = tmp.path().join("echo_laic.ts");
    assert!(
        output_path.exists(),
        "Generated TypeScript file should exist"
    );

    let code = std::fs::read_to_string(&output_path).unwrap();
    assert!(code.contains("export class EchoInput"));
    assert!(code.contains("export class EchoOutput"));
    assert!(code.contains("export interface EchoContract"));
}

#[test]
fn test_compile_builder_all_three_targets() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/embedding.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .typescript()
        .run()
        .unwrap();

    assert!(tmp.path().join("embedding_laic.rs").exists());
    assert!(tmp.path().join("embedding_laic.py").exists());
    assert!(tmp.path().join("embedding_laic.ts").exists());
}

#[test]
fn test_typescript_codegen_embedding_full() {
    let src = std::fs::read_to_string("tests/fixtures/embedding.laic").unwrap();
    let code = laicc::compile_to_typescript(&src).unwrap();

    // Class fields
    assert!(code.contains("public readonly text: string"));
    assert!(code.contains("public readonly model: string"));
    assert!(code.contains("public readonly max_tokens: number"));
    assert!(code.contains("public readonly embedding: TensorPayload"));
    assert!(code.contains("public readonly token_count: number"));

    // Contract interface
    assert!(code.contains("export interface EmbeddingContract"));
    assert!(code.contains("readonly skillId: 'text-embedding'"));

    // Error enum
    assert!(code.contains("export enum EmbeddingError"));
    assert!(code.contains("INPUT_TOO_LONG = 1"));
    assert!(code.contains("MODEL_NOT_FOUND = 2"));
    assert!(code.contains("INFERENCE_FAILED = 3"));

    // TensorPayload interface
    assert!(code.contains("export interface TensorPayload"));

    // Metadata
    assert!(code.contains("laic.skill_id"));
    assert!(code.contains("text-embedding"));

    // Arrow imports
    assert!(code.contains("apache-arrow"));
}

#[test]
fn test_typescript_codegen_list_types() {
    let src = std::fs::read_to_string("tests/fixtures/list_types.laic").unwrap();
    let code = laicc::compile_to_typescript(&src).unwrap();

    assert!(code.contains("public readonly texts: string[]"));
    assert!(code.contains("public readonly weights: number[]"));
    assert!(code.contains("public readonly token_counts: number[]"));
    assert!(code.contains("List"));
}

#[test]
fn test_typescript_codegen_optional_types() {
    let src = std::fs::read_to_string("tests/fixtures/optional_types.laic").unwrap();
    let code = laicc::compile_to_typescript(&src).unwrap();

    assert!(code.contains("public readonly max_results: number | null"));
    assert!(code.contains("public readonly filter_tag: string | null"));
    assert!(code.contains("public readonly threshold: number | null"));
    assert!(code.contains("public readonly next_cursor: string | null"));
    assert!(code.contains("isValid(0)"));
}

// ============================================================================
// Empty batch guard tests
// ============================================================================

#[test]
fn test_rust_codegen_empty_batch_guard() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;
    let code = laicc::compile_to_rust(src).unwrap();
    assert!(
        code.contains("batch.num_rows() == 0"),
        "Rust from_arrow_ipc should guard against empty RecordBatch"
    );
}

#[test]
fn test_python_codegen_empty_batch_guard() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;
    let code = laicc::compile_to_python(src).unwrap();
    assert!(
        code.contains("batch.num_rows == 0"),
        "Python from_ipc should guard against empty RecordBatch"
    );
}

#[test]
fn test_typescript_codegen_empty_batch_guard() {
    let src = r#"
        version "1.0.0";
        skill echo {
            id = "echo";
            input EchoInput { text: string; }
            output EchoOutput { text: string; }
        }
    "#;
    let code = laicc::compile_to_typescript(src).unwrap();
    assert!(
        code.contains("table.numRows === 0"),
        "TypeScript fromIpc should guard against empty table"
    );
}

// ============================================================================
// Map type codegen tests
// ============================================================================

#[test]
fn test_rust_codegen_map_types() {
    let src = std::fs::read_to_string("tests/fixtures/map_types.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    assert!(code.contains("pub metadata: HashMap<String, String>"));
    assert!(code.contains("pub scores: HashMap<String, f64>"));
    assert!(code.contains("pub flags: HashMap<i32, bool>"));
    assert!(code.contains("pub results: HashMap<String, i32>"));

    // Serialization
    assert!(code.contains("MapBuilder::new"));
    assert!(code.contains("builder.keys()"));
    assert!(code.contains("builder.values()"));

    // Deserialization
    assert!(code.contains("MapArray"));
    assert!(code.contains("StructArray"));
}

#[test]
fn test_python_codegen_map_types() {
    let src = std::fs::read_to_string("tests/fixtures/map_types.laic").unwrap();
    let code = laicc::compile_to_python(&src).unwrap();

    assert!(code.contains("metadata: dict[str, str]"));
    assert!(code.contains("scores: dict[str, float]"));
    assert!(code.contains("flags: dict[int, bool]"));
    assert!(code.contains("pa.map_"));
    assert!(code.contains("dict(batch.column"));
}

#[test]
fn test_typescript_codegen_map_types() {
    let src = std::fs::read_to_string("tests/fixtures/map_types.laic").unwrap();
    let code = laicc::compile_to_typescript(&src).unwrap();

    assert!(code.contains("public readonly metadata: Map<string, string>"));
    assert!(code.contains("public readonly scores: Map<string, number>"));
    assert!(code.contains("public readonly flags: Map<number, boolean>"));
    assert!(code.contains("Map_"));
}

#[test]
fn test_compile_builder_map_types() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/map_types.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .typescript()
        .run()
        .unwrap();

    assert!(tmp.path().join("map_types_laic.rs").exists());
    assert!(tmp.path().join("map_types_laic.py").exists());
    assert!(tmp.path().join("map_types_laic.ts").exists());
}

// ============================================================================
// Tensor container (list<tensor>/optional<tensor>) codegen tests
// ============================================================================

#[test]
fn test_rust_codegen_tensor_container() {
    let src = std::fs::read_to_string("tests/fixtures/tensor_container.laic").unwrap();
    let code = laicc::compile_to_rust(&src).unwrap();

    // list<tensor<f32>[768]> → Vec<TensorPayload>
    assert!(code.contains("pub embeddings: Vec<TensorPayload>"));
    // optional<tensor<f64>[512]> → Option<TensorPayload>
    assert!(code.contains("pub features: Option<TensorPayload>"));
    // list<tensor<f32>[10]> → Vec<TensorPayload>
    assert!(code.contains("pub scores: Vec<TensorPayload>"));

    // Serialization: ListBuilder<BinaryBuilder> for list<tensor>
    assert!(code.contains("ListBuilder::new(BinaryBuilder::new())"));
    assert!(code.contains("values.append_value(item.data())"));

    // Deserialization: tensor metadata reading from field
    assert!(code.contains("laic.tensor.dtype"));
    assert!(code.contains("laic.tensor.shape"));

    // Schema: tensor metadata on list field
    assert!(code.contains("\"f32\""));
    assert!(code.contains("[768]"));
    assert!(code.contains("[10]"));
    // Schema: tensor metadata on optional field
    assert!(code.contains("\"f64\""));
    assert!(code.contains("[512]"));

    // Shape parser needed
    assert!(code.contains("fn parse_shape_json"));
}

#[test]
fn test_python_codegen_tensor_container() {
    let src = std::fs::read_to_string("tests/fixtures/tensor_container.laic").unwrap();
    let code = laicc::compile_to_python(&src).unwrap();

    // list<tensor> type annotation
    assert!(code.contains("list[\"np.ndarray\"]"));
    // optional<tensor> type annotation
    assert!(code.contains("Optional[\"np.ndarray\"]"));

    // Serialization: list<tensor> → list comprehension tobytes
    assert!(code.contains("[t.tobytes() for t in self.embeddings]"));
    // Serialization: optional<tensor> → conditional tobytes
    assert!(code.contains("self.features.tobytes() if self.features is not None else None"));

    // Deserialization: tensor metadata reading for list<tensor>
    assert!(code.contains("laic.tensor.dtype"));
    assert!(code.contains("np.frombuffer"));

    // Schema: tensor metadata on list/optional fields
    assert!(code.contains("pa.list_(pa.binary())"));
}

#[test]
fn test_typescript_codegen_tensor_container() {
    let src = std::fs::read_to_string("tests/fixtures/tensor_container.laic").unwrap();
    let code = laicc::compile_to_typescript(&src).unwrap();

    // list<tensor> → TensorPayload[]
    assert!(code.contains("public readonly embeddings: TensorPayload[]"));
    // optional<tensor> → TensorPayload | null
    assert!(code.contains("public readonly features: TensorPayload | null"));
    // list<tensor> → TensorPayload[]
    assert!(code.contains("public readonly scores: TensorPayload[]"));

    // Serialization: list<tensor> → map to data
    assert!(code.contains(".map(t => t.data)"));
    // Serialization: optional<tensor> → conditional data
    assert!(code.contains("this.features ? this.features.data : null"));

    // Deserialization: tensor metadata
    assert!(code.contains("laic.tensor.dtype"));
    assert!(code.contains("laic.tensor.shape"));

    // TensorPayload interface should be present
    assert!(code.contains("export interface TensorPayload"));
}

#[test]
fn test_compile_builder_tensor_container() {
    let tmp = tempfile::TempDir::new().unwrap();
    let out_dir = tmp.path().to_str().unwrap();

    laicc::compile(&["tests/fixtures/tensor_container.laic"])
        .out_dir(out_dir)
        .rust()
        .python()
        .typescript()
        .run()
        .unwrap();

    assert!(tmp.path().join("tensor_container_laic.rs").exists());
    assert!(tmp.path().join("tensor_container_laic.py").exists());
    assert!(tmp.path().join("tensor_container_laic.ts").exists());
}
