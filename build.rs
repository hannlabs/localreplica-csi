fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/csi.proto");
    tonic_build::configure().compile_protos(&["proto/csi.proto"], &["proto"])?;
    Ok(())
}
