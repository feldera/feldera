//! Cargo manifests for query-specific crates, linked against the selected runtime checkout.
use std::{
    fmt::Write,
    fs,
    path::{Path, PathBuf},
};

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const RUNTIME_DEPS: &[&str] = &[
    "anyhow",
    "arcstr",
    "compare",
    "dbsp",
    "derive_more",
    "feldera-adapterlib",
    "feldera-macros",
    "feldera-sqllib",
    "feldera-types",
    "paste",
    "rkyv",
    "serde",
    "serde_json",
    "seq-macro",
    "size-of",
    "static-connectors",
];

pub(super) struct Packages<'a> {
    pub root: &'a Path,
    pub globals: String,
    pub main: String,
}

impl<'a> Packages<'a> {
    pub fn new(root: &'a Path, runtime: &Path, name: &str) -> Result<Self> {
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err("workspace name must contain only letters, digits or underscores".into());
        }
        let runtime = runtime.canonicalize()?;
        let template = runtime.join("sql-to-dbsp-compiler/temp");
        let base: toml::Table = fs::read_to_string(template.join("Cargo.toml"))?.parse()?;
        let mut deps = toml::Table::new();
        for &name in RUNTIME_DEPS {
            let mut dep = base
                .get("dependencies")
                .and_then(|d| d.get(name))
                .ok_or_else(|| format!("runtime Cargo template lacks {name}"))?
                .clone();
            if let Some(table) = dep.as_table_mut() {
                if let Some(path) = table.get("path").and_then(toml::Value::as_str) {
                    let abs = template.join(path).canonicalize()?;
                    table.insert(
                        "path".into(),
                        abs.to_str().ok_or("runtime path must be UTF-8")?.into(),
                    );
                }
                table.remove("optional");
                if name == "static-connectors" {
                    table.remove("default-features");
                }
            }
            deps.insert(name.into(), dep);
        }
        let allocator = base["target"]["cfg(not(target_env = \"msvc\"))"]["dependencies"]
            .get("tikv-jemallocator")
            .ok_or("runtime Cargo template lacks the server allocator")?;
        deps.insert("tikv-jemallocator".into(), allocator.clone());
        let header = r#"[workspace]
members = ["crates/*"]
resolver = "2"

[profile.unoptimized]
inherits = "release"
opt-level = 0
lto = "off"
codegen-units = 256

[profile.optimized]
inherits = "release"

[profile.optimized_symbols]
inherits = "release"
debug = "line-tables-only"

"#;
        let mut workspace = toml::Table::new();
        workspace.insert("dependencies".into(), toml::Value::Table(deps));
        // Serialize the dependency table with TOML's path and string escaping.
        let mut manifest: toml::Table = header.parse()?;
        manifest
            .get_mut("workspace")
            .unwrap()
            .as_table_mut()
            .unwrap()
            .extend(workspace);
        fs::write(root.join("Cargo.toml"), toml::to_string_pretty(&manifest)?)?;
        fs::copy(runtime.join("Cargo.lock"), root.join("Cargo.lock"))?;
        Ok(Self {
            root,
            globals: format!("feldera_pipe_{name}_globals"),
            main: format!("feldera_pipe_{name}_main"),
        })
    }

    pub fn write(&self, name: &str, source: &str, local: &[String]) -> Result<PathBuf> {
        let dir = self.root.join("crates").join(name);
        let src = dir.join("src");
        fs::create_dir_all(&src)?;
        let main = name == self.main;
        let mut manifest = format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\npublish = false\n\n[dependencies]\n");
        for dep in RUNTIME_DEPS {
            writeln!(manifest, "{dep} = {{ workspace = true }}")?;
        }
        for dep in local {
            writeln!(manifest, "{dep} = {{ path = \"../{dep}\" }}")?;
        }
        if main {
            manifest.push_str("\n[target.'cfg(not(target_env = \"msvc\"))'.dependencies]\ntikv-jemallocator = { workspace = true }\n");
        }
        fs::write(dir.join("Cargo.toml"), manifest)?;
        fs::write(src.join(if main { "main.rs" } else { "lib.rs" }), source)?;
        Ok(src)
    }
}
