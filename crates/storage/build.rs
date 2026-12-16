//! Tells the build scripts of the crates that depend on this one which
//! [CheckpointSynchronizer] methods this version has.
//!
//! The enterprise synchronizer is built from a separate repository, and also
//! against older runtimes.  A method that it implements must exist in the
//! trait it is built against.  Cargo gives the metadata below to the build
//! script of each crate that depends on this one directly, as
//! `DEP_FELDERA_STORAGE_<KEY>` (see `links` in Cargo.toml).  Unlike a version,
//! this is correct for every commit.
//!
//! [CheckpointSynchronizer]: src/checkpoint_synchronizer.rs

fn main() {
    println!("cargo::rerun-if-changed=build.rs");

    // `CheckpointSynchronizer::pull_multihost`.
    println!("cargo::metadata=multihost_pull=1");
}
