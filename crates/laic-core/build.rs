fn main() {
    // Compile Cap'n Proto schema files
    let schema_dir = "schema";

    // Check if schema directory exists
    if std::path::Path::new(schema_dir).exists() {
        capnpc::CompilerCommand::new()
            .src_prefix(schema_dir)
            .file(format!("{}/skill_contract.capnp", schema_dir))
            .file(format!("{}/message.capnp", schema_dir))
            .file(format!("{}/error.capnp", schema_dir))
            .run()
            .expect("Failed to compile Cap'n Proto schemas");
    }

    // Rerun if schema files change
    println!("cargo:rerun-if-changed={}", schema_dir);
}
