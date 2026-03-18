//! Cross-language Arrow IPC roundtrip integration tests.
//!
//! These tests generate Python code from `.laic` fixtures using the laicc
//! compiler, then execute a Python test script that verifies Arrow IPC
//! serialization roundtrip for every supported type.
//!
//! Requirements: Python 3.10+, pyarrow, numpy (tests are skipped if unavailable).

use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Locate the project root (workspace root containing `sdk/`).
fn project_root() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // crates/laicc -> project root
    manifest.parent().unwrap().parent().unwrap().to_path_buf()
}

/// Check if Python 3 with pyarrow and numpy is available.
fn python_available() -> Option<String> {
    // Try python3 first, then python (Windows)
    for cmd in &["python3", "python"] {
        let result = Command::new(cmd)
            .args(["-c", "import pyarrow, numpy; print('ok')"])
            .output();
        if let Ok(output) = result {
            if output.status.success() {
                return Some(cmd.to_string());
            }
        }
    }
    None
}

/// Fixture name → .laic file path (relative to crate root).
const FIXTURES: &[(&str, &str)] = &[
    ("echo", "tests/fixtures/echo.laic"),
    ("embedding", "tests/fixtures/embedding.laic"),
    ("list_types", "tests/fixtures/list_types.laic"),
    ("optional_types", "tests/fixtures/optional_types.laic"),
    ("map_types", "tests/fixtures/map_types.laic"),
    ("tensor_container", "tests/fixtures/tensor_container.laic"),
];

#[test]
fn test_python_arrow_roundtrip() {
    // Skip if Python environment is not available
    let python = match python_available() {
        Some(p) => p,
        None => {
            eprintln!("SKIP: Python 3 with pyarrow/numpy not found");
            return;
        }
    };

    // Skip if laic_arrow native extension is not built (sdk/python-ipc is deferred)
    let root = project_root();
    let laic_arrow_dir = root.join("sdk").join("python-ipc");
    let has_laic_arrow = Command::new(&python)
        .args(["-c", "import laic_arrow"])
        .env(
            "PYTHONPATH",
            laic_arrow_dir.to_string_lossy().as_ref(),
        )
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !has_laic_arrow {
        eprintln!("SKIP: laic_arrow native extension not built (sdk/python-ipc deferred)");
        return;
    }

    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

    // Create temp directory for generated modules
    let tmp_dir = std::env::temp_dir().join("laicc_cross_lang_test");
    if tmp_dir.exists() {
        fs::remove_dir_all(&tmp_dir).expect("Failed to clean temp dir");
    }
    fs::create_dir_all(&tmp_dir).expect("Failed to create temp dir");

    // Generate Python code for each fixture
    for (name, fixture_path) in FIXTURES {
        let src = fs::read_to_string(crate_dir.join(fixture_path))
            .unwrap_or_else(|e| panic!("Failed to read {}: {}", fixture_path, e));

        let py_code = laicc::compile_to_python(&src)
            .unwrap_or_else(|e| panic!("Failed to compile {}: {}", fixture_path, e));

        let out_path = tmp_dir.join(format!("gen_{}.py", name));
        fs::write(&out_path, &py_code)
            .unwrap_or_else(|e| panic!("Failed to write {}: {}", out_path.display(), e));
    }

    // Copy the test script to temp dir
    let test_script_src = crate_dir.join("tests/cross_lang/test_roundtrip.py");
    let test_script_dst = tmp_dir.join("test_roundtrip.py");
    fs::copy(&test_script_src, &test_script_dst)
        .unwrap_or_else(|e| panic!("Failed to copy test script: {}", e));

    // Build PYTHONPATH: include sdk/python-ipc/ for laic_arrow module
    let existing_pythonpath = std::env::var("PYTHONPATH").unwrap_or_default();
    let sep = if cfg!(windows) { ";" } else { ":" };
    let pythonpath = if existing_pythonpath.is_empty() {
        laic_arrow_dir.to_string_lossy().to_string()
    } else {
        format!(
            "{}{}{}",
            laic_arrow_dir.to_string_lossy(),
            sep,
            existing_pythonpath
        )
    };

    // Run the Python test script
    let output = Command::new(&python)
        .arg(&test_script_dst)
        .env("PYTHONPATH", &pythonpath)
        .current_dir(&tmp_dir)
        .output()
        .expect("Failed to execute Python test script");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Print output for debugging
    if !stdout.is_empty() {
        eprintln!("--- Python stdout ---\n{}", stdout);
    }
    if !stderr.is_empty() {
        eprintln!("--- Python stderr ---\n{}", stderr);
    }

    assert!(
        output.status.success(),
        "Python roundtrip tests failed (exit code {:?}).\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        stdout,
        stderr,
    );

    // Verify the test actually ran (check for results line)
    assert!(
        stdout.contains("passed") && stdout.contains("0 failed"),
        "Python test output does not indicate all tests passed:\n{}",
        stdout,
    );

    // Clean up
    let _ = fs::remove_dir_all(&tmp_dir);
}

#[test]
fn test_generated_python_code_structure() {
    // Verify generated Python code has expected structure for all fixtures
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

    for (name, fixture_path) in FIXTURES {
        let src = fs::read_to_string(crate_dir.join(fixture_path))
            .unwrap_or_else(|e| panic!("Failed to read {}: {}", fixture_path, e));

        let py_code = laicc::compile_to_python(&src)
            .unwrap_or_else(|e| panic!("Failed to compile {}: {}", fixture_path, e));

        // Every generated module must have these
        assert!(
            py_code.contains("Generated by laicc"),
            "{}: missing header",
            name
        );
        assert!(
            py_code.contains("@dataclasses.dataclass"),
            "{}: missing dataclass decorator",
            name
        );
        assert!(
            py_code.contains("def to_ipc(self) -> bytes:"),
            "{}: missing to_ipc method",
            name
        );
        assert!(
            py_code.contains("def from_ipc(cls, data: bytes)"),
            "{}: missing from_ipc method",
            name
        );
        assert!(
            py_code.contains("SKILL_ID"),
            "{}: missing SKILL_ID constant",
            name
        );
        assert!(
            py_code.contains("from laic_arrow import"),
            "{}: missing laic_arrow import",
            name
        );
    }
}

#[test]
fn test_rust_python_schema_compatibility() {
    // Verify that Rust and Python codegen produce compatible Arrow schemas
    // by checking that both reference the same field names and types.
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

    for (_name, fixture_path) in FIXTURES {
        let src = fs::read_to_string(crate_dir.join(fixture_path)).unwrap();
        let file = laicc::parse(&src).unwrap();

        let rust_code = laicc::generate_rust_full(&file);
        let py_code = laicc::generate_python(&file);

        // Both should reference the same field names in their schemas
        for skill in &file.skills {
            for field in skill.input.fields.iter().chain(skill.output.fields.iter()) {
                assert!(
                    rust_code.contains(&format!("\"{}\"", field.name)),
                    "Rust code missing field '{}' for {}",
                    field.name,
                    fixture_path
                );
                assert!(
                    py_code.contains(&format!("\"{}\"", field.name)),
                    "Python code missing field '{}' for {}",
                    field.name,
                    fixture_path
                );
            }

            // Both should reference the same skill ID
            assert!(
                rust_code.contains(&format!("\"{}\"", skill.id)),
                "Rust code missing skill_id '{}' for {}",
                skill.id,
                fixture_path
            );
            assert!(
                py_code.contains(&format!("\"{}\"", skill.id)),
                "Python code missing skill_id '{}' for {}",
                skill.id,
                fixture_path
            );
        }
    }
}
