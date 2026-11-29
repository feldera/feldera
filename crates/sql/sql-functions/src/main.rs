//! Generate the SQL function index from the compiler's documentation registry.

mod markdown;

use anyhow::{Context, Result, bail, ensure};
use markdown::Page;
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

const REGISTRY: &str = include_str!("../documentation.jsonl");
const HEADER: &str = "# Index of Functions and SQL Constructs Supported in Feldera SQL\n\n";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Function {
    name: String,
    aggregate: bool,
    docs: Vec<String>,
    tests: Vec<PathBuf>,
}

fn generate(root: &Path, registry: &str) -> Result<String> {
    let sql_docs = root.join("docs.feldera.com/docs/sql");
    let tests = root.join("python/tests");
    let mut test_sources = HashMap::new();
    let mut documented = Vec::new();
    for (i, line) in registry.lines().enumerate() {
        let function: Function = serde_json::from_str(line)
            .with_context(|| format!("invalid function registry entry on line {}", i + 1))?;
        let name = function.name.to_ascii_lowercase();
        for path in &function.tests {
            let entry = test_sources.entry(path.clone());
            let source = match entry {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => e.insert(read(&tests.join(path))?.to_ascii_lowercase()),
            };
            ensure!(
                source.contains(&name),
                "{} does not mention {}",
                path.display(),
                function.name
            );
        }
        if !function.docs.is_empty() {
            documented.push(function);
        }
    }
    ensure!(
        !documented.is_empty(),
        "function registry has no documented entries"
    );
    // A stable sort retains overload order, including scalar and aggregate
    // forms of ARRAY and MAP. Their first appearance sets the link order.
    documented.sort_by_cached_key(|f| f.name.to_ascii_lowercase());
    let mut pages = HashMap::new();
    let mut output = String::from(HEADER);
    for overloads in documented
        .chunk_by(|a, b| a.aggregate == b.aggregate && a.name.eq_ignore_ascii_case(&b.name))
    {
        let first = &overloads[0];
        let name = first.name.to_ascii_uppercase();
        let mut seen = HashSet::new();
        let mut links = Vec::new();
        for target in overloads.iter().flat_map(|f| &f.docs) {
            if !seen.insert(target) {
                continue;
            }
            let (page, anchor) = target
                .split_once('#')
                .filter(|(p, a)| !p.is_empty() && !a.is_empty())
                .with_context(|| format!("{name} needs a page and anchor in {target}"))?;
            let file = format!("{page}.md");
            let doc = match pages.entry(file.clone()) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => e.insert(Page::new(read(&sql_docs.join(&file))?)),
            };
            let first_word = name.split_once(' ').map_or(name.as_str(), |(word, _)| word);
            ensure!(
                doc.text.contains(first_word),
                "{file} does not mention {name}"
            );
            ensure!(
                doc.anchors.contains(anchor),
                "missing anchor {anchor} in {file} for {name}"
            );
            links.push(format!("[{page}]({file}#{anchor})"));
        }
        let kind = if first.aggregate { " (aggregate)" } else { "" };
        output.push_str(&format!("* `{name}`{kind}: {}\n", links.join(", ")));
    }
    Ok(output)
}

fn read(path: &Path) -> Result<String> {
    fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))
}

fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let mode = args.next().unwrap_or_else(|| "--check".into());
    let root = args
        .next()
        .map_or_else(|| PathBuf::from("."), PathBuf::from);
    ensure!(
        args.next().is_none() && (mode == "--check" || mode == "--write"),
        "usage: sql-function-index [--check|--write] [repository-root]"
    );
    let target = root.join("docs.feldera.com/docs/sql/function-index.md");
    let generated = generate(&root, REGISTRY)?;
    if mode == "--check" {
        ensure!(
            read(&target)? == generated,
            "{} is stale; regenerate it with --write",
            target.display()
        );
    } else {
        let mut file = tempfile::NamedTempFile::new_in(
            target.parent().context("missing documentation directory")?,
        )?;
        match fs::metadata(&target) {
            Ok(original) => file.as_file().set_permissions(original.permissions())?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => bail!("reading permissions of {}: {e}", target.display()),
        }
        file.write_all(generated.as_bytes())?;
        file.persist(&target)
            .with_context(|| format!("writing {}", target.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnostic_citations_resolve_in_the_documentation() -> Result<()> {
        let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs.feldera.com/docs");
        for url in include_str!("../diagnostic-links.txt").lines() {
            let target = url
                .strip_prefix("https://docs.feldera.com/")
                .context("expected a documentation URL")?;
            let (page, anchor) = target
                .split_once('#')
                .map_or((target, None), |(p, a)| (p, Some(a)));
            let mut file = docs.join(page).with_extension("md");
            if !file.is_file() {
                file.set_extension("mdx");
            }
            let text = read(&file)?;
            if let Some(anchor) = anchor {
                ensure!(
                    Page::new(text).anchors.contains(anchor),
                    "{url} does not resolve in {}",
                    file.display()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn index_matches_registry_and_linked_sources() -> Result<()> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let expected = read(&root.join("docs.feldera.com/docs/sql/function-index.md"))?;
        assert_eq!(generate(&root, REGISTRY)?, expected);
        Ok(())
    }
}
