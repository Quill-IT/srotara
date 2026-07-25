use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("../../proto");
    let proto = proto_root.join("srotara/v1/srotara.proto");
    let descriptor = PathBuf::from(std::env::var("OUT_DIR")?).join("srotara_descriptor.bin");

    let mut prost = tonic_prost_build::Config::new();
    prost.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(&descriptor)
        .compile_with_config(prost, &[proto], &[proto_root])?;

    println!("cargo:rerun-if-changed=../../proto/srotara/v1/srotara.proto");
    Ok(())
}
