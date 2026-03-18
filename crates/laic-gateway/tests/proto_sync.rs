//! Ensure the remote protocol `.proto` sources stay in sync across SDKs.

use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    // crates/laic-gateway -> crates -> <workspace-root>
    manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("Failed to locate workspace root")
        .to_path_buf()
}

fn read_proto_normalized(path: &Path) -> String {
    let bytes = std::fs::read(path).expect("Failed to read proto file");
    String::from_utf8_lossy(&bytes).replace("\r\n", "\n")
}

#[test]
fn test_remote_proto_sources_in_sync() {
    let root = workspace_root();

    let gateway_proto = root.join("crates/laic-gateway/proto/laic_protocol.proto");
    let python_proto = root.join("sdk/python/proto/laic_protocol.proto");
    let ts_proto = root.join("sdk/typescript/proto/laic_protocol.proto");

    let gateway = read_proto_normalized(&gateway_proto);
    let python = read_proto_normalized(&python_proto);
    let ts = read_proto_normalized(&ts_proto);

    assert_eq!(
        gateway,
        python,
        "Proto mismatch: {} vs {}",
        gateway_proto.display(),
        python_proto.display()
    );
    assert_eq!(
        gateway,
        ts,
        "Proto mismatch: {} vs {}",
        gateway_proto.display(),
        ts_proto.display()
    );
}
