use std::borrow::Cow;

pub mod arrow_layout;
pub mod arrow_timestamps;
pub mod backoff;
pub mod cpu_pool;
pub mod datafusion;
pub mod job_queue;
pub mod long_operation;
pub mod transition_counter;

/// Truncates `s` to `len` bytes, appending `ellipse` if anything was dropped.
///
/// The cut lands on a char boundary, so the retained prefix never exceeds `len`
/// bytes.
pub fn truncate_ellipse<'a>(s: &'a str, len: usize, ellipse: &str) -> Cow<'a, str> {
    if s.len() <= len {
        return Cow::Borrowed(s);
    } else if len == 0 {
        return Cow::Borrowed("");
    }

    let mut result = String::with_capacity(len + ellipse.len());
    result.push_str(&s[..s.floor_char_boundary(len)]);
    result.push_str(ellipse);
    Cow::Owned(result)
}

/// Cut the end of a string to fit the byte budget, including the ellipsis.
pub fn truncate_with_ellipsis(s: &str, budget: usize) -> Cow<'_, str> {
    if s.len() <= budget {
        return Cow::Borrowed(s);
    }
    truncate_ellipse(s, budget.saturating_sub(3), "...")
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::truncate_ellipse;

    #[test]
    fn truncate_ellipse_leaves_short_strings_alone() {
        assert_eq!(truncate_ellipse("abc", 3, "..."), "abc");
        assert_eq!(truncate_ellipse("abc", 4, "..."), "abc");
        assert_eq!(truncate_ellipse("", 0, "..."), "");
    }

    #[test]
    fn truncate_ellipse_bounds_the_prefix_in_bytes() {
        assert_eq!(truncate_ellipse("abcdef", 3, "..."), "abc...");
        assert_eq!(truncate_ellipse("abcdef", 0, "..."), "");

        // A multi-byte string must be measured in bytes, not chars: 10 chars of
        // 3 bytes each may not be reported as fitting in a 10-byte budget.
        let s = "日".repeat(10);
        let truncated = truncate_ellipse(&s, 10, "...");
        assert_eq!(truncated, "日日日...");
        assert!(truncated.len() - "...".len() <= 10);
    }
}
