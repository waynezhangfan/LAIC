use std::io::Result;

fn main() -> Result<()> {
    prost_build::compile_protos(&["proto/laic_protocol.proto"], &["proto/"])?;
    Ok(())
}
