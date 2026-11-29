use std::collections::HashSet;

pub(super) struct Page {
    pub(super) text: String,
    pub(super) anchors: HashSet<String>,
}

impl Page {
    pub(super) fn new(text: String) -> Self {
        let mut anchors = HashSet::new();
        let mut fence = None;
        for line in text.lines() {
            let line = line.trim_start();
            if let Some(marker @ ('`' | '~')) = line.chars().next() {
                let width = line.chars().take_while(|c| *c == marker).count();
                match fence {
                    Some((opening, n))
                        if marker == opening && width >= n && line[width..].trim().is_empty() =>
                    {
                        fence = None;
                        continue;
                    }
                    None if width >= 3 => {
                        fence = Some((marker, width));
                        continue;
                    }
                    _ => {}
                }
            }
            if fence.is_some() {
                continue;
            }
            let heading = line.trim_start_matches('#');
            if (1..=6).contains(&(line.len() - heading.len())) && heading.starts_with(' ') {
                let heading = heading.trim();
                if let Some((_, id)) = heading.strip_suffix('}').and_then(|h| h.rsplit_once("{#")) {
                    anchors.insert(id.to_owned());
                } else {
                    let slug = heading
                        .to_lowercase()
                        .chars()
                        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-'))
                        .collect::<String>();
                    anchors.insert(slug.split_ascii_whitespace().collect::<Vec<_>>().join("-"));
                }
            }
            for tag in line.split("<a id=\"").skip(1) {
                if let Some((id, _)) = tag.split_once("\">") {
                    anchors.insert(id.to_owned());
                }
            }
        }
        Self { text, anchors }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifies_heading_ids_and_html_anchors_outside_code_fences() {
        let page = Page::new(
            "# Comparison Operations\nText <a id=\"eq\"></a> and <a id=\"ne\"></a>\n\
            ### Comparing `ROW` values {#row-values}\n## Date_parsing and formatting\n\
            ````sql\n# Fake heading\n```\n<a id=\"also-fake\">\n````"
                .into(),
        );
        assert_eq!(
            page.anchors,
            [
                "comparison-operations",
                "eq",
                "ne",
                "row-values",
                "date_parsing-and-formatting"
            ]
            .map(String::from)
            .into_iter()
            .collect()
        );
    }
}
