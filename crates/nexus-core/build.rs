//! Build script for `nexus-core` ensuring `embedded-ui` tracks `web/dist` rebuilds and gives
//! an actionable build diagnostic if `web/dist/index.html` is ever removed (`REQ-030 R1`, `T2`).

use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-env-changed=CARGO_FEATURE_EMBEDDED_UI");
    if std::env::var_os("CARGO_FEATURE_EMBEDDED_UI").is_none() {
        return;
    }

    let manifest_dir = match std::env::var("CARGO_MANIFEST_DIR") {
        Ok(dir) => PathBuf::from(dir),
        Err(err) => panic!("CARGO_MANIFEST_DIR must be set by Cargo: {err}"),
    };
    let dist_dir = manifest_dir.join("../../web/dist");
    let assets_dir = dist_dir.join("assets");
    let index_html = dist_dir.join("index.html");

    println!("cargo:rerun-if-changed={}", dist_dir.display());
    println!("cargo:rerun-if-changed={}", index_html.display());
    if assets_dir.is_dir() {
        println!("cargo:rerun-if-changed={}", assets_dir.display());
    }

    if !index_html.is_file() {
        panic!(
            "Missing embedded Web UI build output at '{}'. \
             Run `cd web && npm ci && npm run build` before building with default `embedded-ui` feature, \
             or build pure API mode with `--no-default-features`.",
            index_html.display()
        );
    }
}
