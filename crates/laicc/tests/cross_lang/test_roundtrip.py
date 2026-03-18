"""Cross-language Arrow IPC roundtrip tests for laicc-generated Python code.

This script is executed by the Rust integration test (cross_lang_test.rs).
It imports laicc-generated Python modules and verifies that:
  1. Data can be serialized to Arrow IPC via to_ipc()
  2. Data can be deserialized back via from_ipc()
  3. Roundtrip preserves all field values exactly

Generated modules are expected in the same directory as this script.
The laic_arrow module must be on PYTHONPATH (set by the Rust test).

Exit code 0 = all tests passed, non-zero = failure.
"""

from __future__ import annotations

import sys
import os
import traceback

# Ensure generated modules directory is on path
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPT_DIR)

passed = 0
failed = 0
errors: list[str] = []


def run_test(name: str, fn):
    """Run a single test function, tracking pass/fail."""
    global passed, failed
    try:
        fn()
        passed += 1
        print(f"  PASS: {name}")
    except Exception as e:
        failed += 1
        msg = f"  FAIL: {name}: {e}"
        errors.append(msg)
        print(msg)
        traceback.print_exc()


# ---------------------------------------------------------------------------
# Test: echo.laic — simple string roundtrip
# ---------------------------------------------------------------------------
def test_echo():
    from gen_echo import EchoInput, EchoOutput

    inp = EchoInput(text="hello world")
    ipc = inp.to_ipc()
    assert isinstance(ipc, bytes) and len(ipc) > 0, "to_ipc returned empty"

    restored = EchoInput.from_ipc(ipc)
    assert restored.text == inp.text, f"text mismatch: {restored.text!r} != {inp.text!r}"

    out = EchoOutput(text="echo back")
    ipc2 = out.to_ipc()
    restored2 = EchoOutput.from_ipc(ipc2)
    assert restored2.text == out.text


# ---------------------------------------------------------------------------
# Test: embedding.laic — tensor + defaults + errors
# ---------------------------------------------------------------------------
def test_embedding():
    import numpy as np
    from gen_embedding import EmbeddingInput, EmbeddingOutput

    inp = EmbeddingInput(text="test sentence", model="default", max_tokens=512)
    ipc = inp.to_ipc()
    restored = EmbeddingInput.from_ipc(ipc)
    assert restored.text == inp.text
    assert restored.model == inp.model
    assert restored.max_tokens == inp.max_tokens

    embedding_vec = np.random.randn(768).astype(np.float32)
    out = EmbeddingOutput(embedding=embedding_vec, token_count=42)
    ipc2 = out.to_ipc()
    restored2 = EmbeddingOutput.from_ipc(ipc2)
    assert np.array_equal(restored2.embedding, embedding_vec), "embedding tensor mismatch"
    assert restored2.token_count == 42


# ---------------------------------------------------------------------------
# Test: list_types.laic — list<string>, list<f32>, list<i32>
# ---------------------------------------------------------------------------
def test_list_types():
    from gen_list_types import BatchEmbedInput, BatchEmbedOutput

    inp = BatchEmbedInput(
        texts=["hello", "world", "test"],
        weights=[1.0, 2.5, 3.7],
    )
    ipc = inp.to_ipc()
    restored = BatchEmbedInput.from_ipc(ipc)
    assert restored.texts == inp.texts, f"texts: {restored.texts} != {inp.texts}"
    # Float comparison with tolerance
    for a, b in zip(restored.weights, inp.weights):
        assert abs(a - b) < 1e-5, f"weights mismatch: {a} != {b}"
    # model has default value "default"
    assert restored.model == "default"

    out = BatchEmbedOutput(token_counts=[1, 2, 3, 42], success=True)
    ipc2 = out.to_ipc()
    restored2 = BatchEmbedOutput.from_ipc(ipc2)
    assert restored2.token_counts == out.token_counts
    assert restored2.success is True


# ---------------------------------------------------------------------------
# Test: optional_types.laic — optional<i32>, optional<string>
# ---------------------------------------------------------------------------
def test_optional_types_with_values():
    from gen_optional_types import SearchInput, SearchOutput

    inp = SearchInput(query="test query", max_results=10, filter_tag="science", threshold=0.85)
    ipc = inp.to_ipc()
    restored = SearchInput.from_ipc(ipc)
    assert restored.query == inp.query
    assert restored.max_results == inp.max_results
    assert restored.filter_tag == inp.filter_tag
    assert abs(restored.threshold - 0.85) < 1e-10

    out = SearchOutput(results=["a", "b"], total_count=100, next_cursor="abc123")
    ipc2 = out.to_ipc()
    restored2 = SearchOutput.from_ipc(ipc2)
    assert restored2.results == out.results
    assert restored2.total_count == out.total_count
    assert restored2.next_cursor == out.next_cursor


def test_optional_types_with_none():
    from gen_optional_types import SearchInput, SearchOutput

    inp = SearchInput(query="test", max_results=None, filter_tag=None, threshold=None)
    ipc = inp.to_ipc()
    restored = SearchInput.from_ipc(ipc)
    assert restored.query == "test"
    assert restored.max_results is None
    assert restored.filter_tag is None
    assert restored.threshold is None

    out = SearchOutput(results=["x"], total_count=1, next_cursor=None)
    ipc2 = out.to_ipc()
    restored2 = SearchOutput.from_ipc(ipc2)
    assert restored2.results == ["x"]
    assert restored2.next_cursor is None


# ---------------------------------------------------------------------------
# Test: map_types.laic — map<string,string>, map<string,f64>, map<i32,bool>
# ---------------------------------------------------------------------------
def test_map_types():
    from gen_map_types import MapDemoInput, MapDemoOutput

    inp = MapDemoInput(
        metadata={"key1": "val1", "key2": "val2"},
        scores={"a": 1.5, "b": 2.7},
        flags={1: True, 2: False, 3: True},
    )
    ipc = inp.to_ipc()
    restored = MapDemoInput.from_ipc(ipc)
    assert restored.metadata == inp.metadata
    for k in inp.scores:
        assert abs(restored.scores[k] - inp.scores[k]) < 1e-10
    assert restored.flags == inp.flags

    out = MapDemoOutput(results={"x": 10, "y": 20}, labels={"a": "alpha", "b": "beta"})
    ipc2 = out.to_ipc()
    restored2 = MapDemoOutput.from_ipc(ipc2)
    assert restored2.results == out.results
    assert restored2.labels == out.labels


# ---------------------------------------------------------------------------
# Test: tensor_container.laic — list<tensor>, optional<tensor>
# ---------------------------------------------------------------------------
def test_tensor_container():
    import numpy as np
    from gen_tensor_container import TensorContainerInput, TensorContainerOutput

    emb1 = np.random.randn(768).astype(np.float32)
    emb2 = np.random.randn(768).astype(np.float32)
    primary = np.random.randn(3, 224, 224).astype(np.float32)

    inp = TensorContainerInput(
        embeddings=[emb1, emb2],
        primary=primary,
    )
    ipc = inp.to_ipc()
    restored = TensorContainerInput.from_ipc(ipc)
    assert len(restored.embeddings) == 2
    assert np.array_equal(restored.embeddings[0], emb1)
    assert np.array_equal(restored.embeddings[1], emb2)
    assert np.array_equal(restored.primary, primary)

    features = np.random.randn(512).astype(np.float64)
    scores1 = np.random.randn(10).astype(np.float32)
    scores2 = np.random.randn(10).astype(np.float32)

    out = TensorContainerOutput(
        features=features,
        scores=[scores1, scores2],
    )
    ipc2 = out.to_ipc()
    restored2 = TensorContainerOutput.from_ipc(ipc2)
    assert np.array_equal(restored2.features, features)
    assert len(restored2.scores) == 2
    assert np.array_equal(restored2.scores[0], scores1)
    assert np.array_equal(restored2.scores[1], scores2)


def test_tensor_container_optional_none():
    import numpy as np
    from gen_tensor_container import TensorContainerOutput

    scores = [np.ones(10, dtype=np.float32)]
    out = TensorContainerOutput(features=None, scores=scores)
    ipc = out.to_ipc()
    restored = TensorContainerOutput.from_ipc(ipc)
    assert restored.features is None
    assert len(restored.scores) == 1
    assert np.array_equal(restored.scores[0], scores[0])


# ---------------------------------------------------------------------------
# Test: schema metadata verification
# ---------------------------------------------------------------------------
def test_schema_metadata():
    """Verify Arrow IPC schema contains LAIC metadata for cross-language compat."""
    import pyarrow as pa
    from gen_echo import EchoInput

    inp = EchoInput(text="meta test")
    ipc = inp.to_ipc()

    reader = pa.ipc.open_stream(ipc)
    batch = reader.read_next_batch()
    meta = batch.schema.metadata

    assert meta is not None, "Schema metadata is missing"
    assert meta[b"laic.skill_id"] == b"echo", f"skill_id: {meta.get(b'laic.skill_id')}"
    assert meta[b"laic.version"] == b"1.0.0", f"version: {meta.get(b'laic.version')}"
    assert meta[b"laic.direction"] == b"input", f"direction: {meta.get(b'laic.direction')}"


def test_tensor_schema_metadata():
    """Verify tensor field metadata in Arrow schema."""
    import pyarrow as pa
    from gen_tensor_container import TensorContainerInput
    import numpy as np

    inp = TensorContainerInput(
        embeddings=[np.zeros(768, dtype=np.float32)],
        primary=np.zeros((3, 224, 224), dtype=np.float32),
    )
    ipc = inp.to_ipc()

    reader = pa.ipc.open_stream(ipc)
    batch = reader.read_next_batch()

    # Check embeddings field metadata (list<tensor<f32>[768]>)
    emb_field = batch.schema.field("embeddings")
    emb_meta = emb_field.metadata
    assert emb_meta is not None, "embeddings field metadata missing"
    assert emb_meta[b"laic.tensor.dtype"] == b"f32"
    assert b"768" in emb_meta[b"laic.tensor.shape"]

    # Check primary field metadata (tensor<f32>[3,224,224])
    pri_field = batch.schema.field("primary")
    pri_meta = pri_field.metadata
    assert pri_meta is not None, "primary field metadata missing"
    assert pri_meta[b"laic.tensor.dtype"] == b"f32"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    print("=" * 60)
    print("LAIC Cross-Language Arrow IPC Roundtrip Tests")
    print("=" * 60)

    tests = [
        ("echo_roundtrip", test_echo),
        ("embedding_roundtrip", test_embedding),
        ("list_types_roundtrip", test_list_types),
        ("optional_with_values", test_optional_types_with_values),
        ("optional_with_none", test_optional_types_with_none),
        ("map_types_roundtrip", test_map_types),
        ("tensor_container_roundtrip", test_tensor_container),
        ("tensor_container_optional_none", test_tensor_container_optional_none),
        ("schema_metadata", test_schema_metadata),
        ("tensor_schema_metadata", test_tensor_schema_metadata),
    ]

    for name, fn in tests:
        run_test(name, fn)

    print("-" * 60)
    print(f"Results: {passed} passed, {failed} failed, {passed + failed} total")

    if errors:
        print("\nFailures:")
        for e in errors:
            print(e)

    sys.exit(0 if failed == 0 else 1)
