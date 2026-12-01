# Vendored crates

## `datafusion-pruning-55.2.0`

The published crates.io package `datafusion-pruning` 55.2.0 (`.crate` SHA-256
`f11f0dbe2b5a642f6106e44de8bbd6654fa7220ca14f32313d4efd5514a86968`), with its
normalized `Cargo.toml`, `src/`, `README.md`, `LICENSE.txt` and `NOTICE.txt`.
The root `Cargo.toml`, `sql-to-dbsp-compiler/temp/Cargo.toml`, and the
workspaces that the SQL compiler and pipeline manager generate replace the
registry crate with this copy through `[patch.crates-io]`.

The only local change is in `verify_support_type_for_prune` in
`src/pruning_predicate.rs`, marked "Feldera modification". It stops the
pruner from using container statistics through a cast from a timestamp to
TIME or from a number to BOOLEAN, because those casts do not keep the order
of values, so a file, row group or page was skipped although it had matching
rows (feldera/feldera#8085). It backports apache/datafusion#26452 (released
in 56.0.0) and the numeric to BOOLEAN restriction of
apache/datafusion#26982.

Remove this directory, the `[patch.crates-io]` entries, and the exact
`datafusion-pruning` pin once a DataFusion release with both fixes is in use
and `lossy_cast_filter_test` passes without them.
