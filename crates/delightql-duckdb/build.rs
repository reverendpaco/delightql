// SPDX-License-Identifier: Apache-2.0
// With the engine compiled in (the `bundled` feature) the adapter takes
// nothing from the machine, so no link argument may name a machine path.
// Without it the duckdb crate links libduckdb dynamically: from DUCKDB_LIB_DIR
// when set, else from the linker's default paths, where the dynamic loader
// also looks. A libduckdb outside those paths is found at run time only
// through an rpath to the directory it was linked from, so that directory is
// the one entry here. Where libduckdb lives is the environment's to say; this
// crate names no location of its own.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=DUCKDB_LIB_DIR");
    // A bundled build has no libduckdb to find: an rpath would bake a
    // developer's DUCKDB_LIB_DIR into bytes that must be the same on every
    // build machine (the CLI carries their digest).
    if std::env::var_os("CARGO_FEATURE_BUNDLED").is_some() {
        return;
    }
    // The target's OS decides whether the linker takes an rpath. A build
    // script runs on the host, so `cfg(target_os)` here would name the host.
    if !matches!(
        std::env::var("CARGO_CFG_TARGET_OS").as_deref(),
        Ok("macos" | "linux")
    ) {
        return;
    }
    if let Some(dir) = std::env::var("DUCKDB_LIB_DIR")
        .ok()
        .filter(|d| !d.is_empty())
    {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
}
