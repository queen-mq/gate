//! The binary. Everything it does lives in the library next to it — see
//! `lib.rs` — so a test can boot the same server in-process.

#[tokio::main]
async fn main() {
    if let Err(error) = gate_server::run().await {
        eprintln!("Error: {error:?}");
        // Not a return: that would first wait for every DNS lookup still
        // running, and one can be stuck for as long as DNS is.
        std::process::exit(1);
    }
}
