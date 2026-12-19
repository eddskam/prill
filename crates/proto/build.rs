//! Compiles the .proto contracts with `protox` (pure Rust), so building the
//! workspace needs no system `protoc` on macOS, Windows or CI.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/prill/catalog/v1/catalog.proto",
        "proto/prill/events/v1/events.proto",
        "proto/prill/orchestrator/v1/orchestrator.proto",
        "proto/prill/results/v1/results.proto",
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={p}");
    }
    let fds = protox::compile(protos, ["proto"])?;
    tonic_prost_build::configure().build_server(true).build_client(true).compile_fds(fds)?;
    Ok(())
}
