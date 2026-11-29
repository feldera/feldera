use std::{collections::BTreeSet, fs, path::Path};

#[test]
fn documented_reserved_keywords_match_the_parser() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs.feldera.com/docs/sql/grammar.md");
    let grammar = fs::read_to_string(path).unwrap();
    let (_, section) = grammar
        .split_once("\n## Reserved keywords\n")
        .expect("reserved keywords section");
    let mut documented = BTreeSet::new();
    for line in section.lines().take_while(|line| !line.starts_with("## ")) {
        let Some((initial, words)) = line
            .strip_prefix("| ")
            .and_then(|l| l.strip_suffix(" |"))
            .and_then(|l| l.split_once(" | "))
        else {
            continue;
        };
        if initial.len() == 1 && initial.as_bytes()[0].is_ascii_uppercase() {
            for entry in words.split(',') {
                let word = entry
                    .trim()
                    .strip_prefix('`')
                    .and_then(|w| w.strip_suffix('`'))
                    .expect("quoted keyword");
                documented.insert(word);
            }
        }
    }
    let reserved: BTreeSet<_> = feldera_sql_parser::reserved_keywords()
        .iter()
        .copied()
        .collect();
    assert_eq!(documented, reserved);
}
