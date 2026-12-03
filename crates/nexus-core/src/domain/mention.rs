//! Pure slug validation and Markdown `@worker-id` mention parsing (`BR-006`, `ADR-006`, `TASK-007`).

use std::collections::HashSet;

use nexus_protocol::{DomainError, ErrorCode};

/// Validates that a room, worker, human, or skill slug contains only safe lowercase ASCII
/// alphanumerics, hyphens, or underscores, and blocks path traversal sequences (`NFR-005`).
pub fn validate_slug(raw: &str, field_name: &str) -> Result<(), DomainError> {
    if raw.is_empty() || raw.len() > 64 {
        return Err(DomainError::validation(format!(
            "{field_name} must be between 1 and 64 characters."
        )));
    }

    if raw.contains("..") || raw.contains('/') || raw.contains('\\') {
        return Err(DomainError::new(
            ErrorCode::ErrPathTraversal,
            format!("{field_name} contains disallowed path traversal characters."),
        ));
    }

    let valid = raw
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    let starts_alnum = raw
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());

    if !valid || !starts_alnum {
        return Err(DomainError::validation(format!(
            "{field_name} must start with a lowercase letter or digit and use only [a-z0-9-_]."
        )));
    }

    Ok(())
}

/// Extracts unique valid lowercase `@worker-id` slugs in first-appearance order from Markdown,
/// excluding fenced code blocks (`` ``` `` / `~~~`), inline code spans (`` `...` `` / `` ``...`` ``),
/// blockquotes (`>`), and email/path substrings (`BR-006`, `ADR-006` §1).
#[must_use]
pub fn parse_markdown_mentions(body_md: &str) -> Vec<String> {
    let mut mentions = Vec::new();
    let mut seen = HashSet::new();
    let mut active_fence: Option<(u8, usize)> = None;
    let mut paragraph = String::new();

    for raw_line in body_md.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);

        if let Some((fence_char, fence_len)) = active_fence {
            if is_closing_fence(line, fence_char, fence_len) {
                active_fence = None;
            }
            continue;
        }

        if let Some(opened) = parse_opening_fence(line) {
            flush_paragraph(&mut paragraph, &mut seen, &mut mentions);
            active_fence = Some(opened);
            continue;
        }

        if is_blockquote_line(line) {
            flush_paragraph(&mut paragraph, &mut seen, &mut mentions);
            continue;
        }

        if line.trim().is_empty() {
            flush_paragraph(&mut paragraph, &mut seen, &mut mentions);
            continue;
        }

        if !paragraph.is_empty() {
            paragraph.push('\n');
        }
        paragraph.push_str(line);
    }

    flush_paragraph(&mut paragraph, &mut seen, &mut mentions);
    mentions
}

/// Extracts dispatchable `@worker-id` targets from Markdown by filtering parsed mentions against
/// `registered_workers` and excluding self-mentions when `sender_worker_id` is `Some` (`BR-006`).
#[must_use]
pub fn extract_dispatchable_mentions(
    body_md: &str,
    sender_worker_id: Option<&str>,
    registered_workers: &HashSet<String>,
) -> Vec<String> {
    parse_markdown_mentions(body_md)
        .into_iter()
        .filter(|id| {
            registered_workers.contains(id) && sender_worker_id.is_none_or(|self_id| self_id != id)
        })
        .collect()
}

fn strip_up_to_three_leading_spaces(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() && i < 3 && bytes[i] == b' ' {
        i += 1;
    }
    &line[i..]
}

fn is_blockquote_line(line: &str) -> bool {
    strip_up_to_three_leading_spaces(line).starts_with('>')
}

fn parse_opening_fence(line: &str) -> Option<(u8, usize)> {
    let trimmed = strip_up_to_three_leading_spaces(line);
    let first = *trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let len = trimmed.bytes().take_while(|&b| b == first).count();
    if len < 3 {
        return None;
    }
    let info = &trimmed[len..];
    // CommonMark: backtick code fence info strings cannot contain backticks.
    if first == b'`' && info.as_bytes().contains(&b'`') {
        return None;
    }
    Some((first, len))
}

fn is_closing_fence(line: &str, fence_char: u8, min_len: usize) -> bool {
    let trimmed = strip_up_to_three_leading_spaces(line);
    let len = trimmed.bytes().take_while(|&b| b == fence_char).count();
    if len < min_len {
        return false;
    }
    trimmed[len..].bytes().all(|b| b == b' ' || b == b'\t')
}

fn flush_paragraph(paragraph: &mut String, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    if paragraph.is_empty() {
        return;
    }
    scan_paragraph_mentions(paragraph, seen, out);
    paragraph.clear();
}

fn scan_paragraph_mentions(text: &str, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    let bytes = text.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'`' {
            let run_start = i;
            while i < bytes.len() && bytes[i] == b'`' {
                i += 1;
            }
            let tick_len = i - run_start;
            if let Some(close_end) = find_matching_backtick_run(bytes, i, tick_len) {
                i = close_end;
            }
            continue;
        }

        if bytes[i] == b'@' {
            let preceded_by_disallowed = i > 0 && is_disallowed_mention_prefix(bytes[i - 1]);
            let start = i + 1;
            let mut end = start;
            while end < bytes.len() && is_mention_token_byte(bytes[end]) {
                end += 1;
            }
            if !preceded_by_disallowed && end > start {
                let candidate = &text[start..end];
                if validate_slug(candidate, "worker_id").is_ok()
                    && seen.insert(candidate.to_owned())
                {
                    out.push(candidate.to_owned());
                }
            }
            i = end.max(i + 1);
            continue;
        }

        i += 1;
    }
}

fn find_matching_backtick_run(bytes: &[u8], mut pos: usize, target_len: usize) -> Option<usize> {
    while pos < bytes.len() {
        if bytes[pos] == b'`' {
            let run_start = pos;
            while pos < bytes.len() && bytes[pos] == b'`' {
                pos += 1;
            }
            if pos - run_start == target_len {
                return Some(pos);
            }
        } else {
            pos += 1;
        }
    }
    None
}

const fn is_disallowed_mention_prefix(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b'\\' | b'@')
}

const fn is_mention_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'-' || b == b'_'
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use nexus_protocol::ErrorCode;

    use super::{extract_dispatchable_mentions, parse_markdown_mentions, validate_slug};

    #[test]
    fn slug_validation_accepts_valid_and_blocks_traversal() {
        assert!(validate_slug("general", "room").is_ok());
        assert!(validate_slug("claude-desk_01", "worker_id").is_ok());

        let err = validate_slug("../etc/passwd", "skill").expect_err("traversal must fail");
        assert_eq!(err.code, ErrorCode::ErrPathTraversal);

        let err_upper = validate_slug("UpperCase", "room").expect_err("uppercase must fail");
        assert_eq!(err_upper.code, ErrorCode::ErrValidation);
    }

    #[test]
    fn markdown_mention_parser_excludes_codeblocks_inline_code_blockquotes_and_emails() {
        let md = "\
Hello @claude-desk, please coordinate with @codex-1 and @claude-desk again.
Inline code `@gemini-cli` and double ``use `@ignored-2` here`` must be skipped.
> Quoted @quoted-worker should not trigger.
>> Nested quote @nested-quoted also ignored.
```rust
// fenced backtick block
let s = \"@fenced-backtick\";
```
~~~bash
echo @fenced-tilde
~~~
Emails dev@claude-desk.io, foo_@bar-1, path/@hidden-1, and @@double-at are not mentions.
Punctuation (@gemini-cli), [@local_qwen]: @codex-1님 and unmatched ` @after-unclosed-tick work!
";

        let parsed = parse_markdown_mentions(md);
        assert_eq!(
            parsed,
            vec![
                "claude-desk",
                "codex-1",
                "gemini-cli",
                "local_qwen",
                "after-unclosed-tick",
            ]
        );
    }

    #[test]
    fn markdown_mention_parser_handles_multiline_inline_code_and_crlf() {
        let md = "Start `code span\r\nwith @inside-span`\r\noutside @worker-a\r\n```\r\n@inside-fence\r\n```\r\nend @worker-b";
        let parsed = parse_markdown_mentions(md);
        assert_eq!(parsed, vec!["worker-a", "worker-b"]);
    }

    #[test]
    fn extract_dispatchable_mentions_filters_self_and_unregistered_workers() {
        let registered: HashSet<String> = ["claude-desk", "codex-1", "gemini-cli"]
            .into_iter()
            .map(str::to_owned)
            .collect();

        let body = "@claude-desk check with @codex-1, @unknown-bot, and @gemini-cli.";
        assert_eq!(
            extract_dispatchable_mentions(body, Some("claude-desk"), &registered),
            vec!["codex-1", "gemini-cli"]
        );
        assert_eq!(
            extract_dispatchable_mentions(body, None, &registered),
            vec!["claude-desk", "codex-1", "gemini-cli"]
        );
    }
}
