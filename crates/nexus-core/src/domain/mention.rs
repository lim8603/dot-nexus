//! Pure slug validation and CommonMark-aware Markdown `@worker-id` mention parsing
//! (`BR-006`, `ADR-006`, `TASK-007`, `REQ-038 R3`).

use std::collections::HashSet;

use nexus_protocol::{DomainError, ErrorCode};

/// Validates that a room, worker, human, lock resource, or skill slug contains only safe
/// lowercase ASCII alphanumerics, hyphens, or underscores, and blocks path traversal sequences
/// (`NFR-005`).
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
/// excluding CommonMark blockquotes (including lazy continuation lines), fenced code blocks
/// (`` ``` `` / `~~~`, including nested inside lists/blockquotes), indented code blocks (4+
/// columns or leading tab stops), inline code spans (`` `...` `` / `` ``...`` ``), and
/// email/path substrings (`BR-006`, `ADR-006` §1, `REQ-038 R3`).
#[must_use]
pub fn parse_markdown_mentions(body_md: &str) -> Vec<String> {
    let mut mentions = Vec::new();
    let mut seen = HashSet::new();
    let mut containers: Vec<Container> = Vec::new();
    let mut leaf = LeafBlock::None;

    for line in commonmark_lines(body_md) {
        let mut cursor = LineCursor::new(line);

        // Phase 1: match already-open container blocks from outermost to innermost.
        let mut matched = 0usize;
        for container in &containers {
            match *container {
                Container::BlockQuote => {
                    if cursor.consume_blockquote_marker() {
                        matched += 1;
                    } else {
                        break;
                    }
                }
                Container::ListItem { content_indent } => {
                    if cursor.is_blank() {
                        matched += 1;
                    } else if cursor.peek_indent() >= content_indent {
                        cursor.advance_columns(content_indent);
                        matched += 1;
                    } else {
                        break;
                    }
                }
            }
        }

        // Phase 2: CommonMark lazy continuation lines (e.g. `> quote\n@target`) stay inside the
        // open paragraph's container stack unless this line interrupts the paragraph.
        if matched < containers.len() {
            let is_lazy_continuation = matches!(leaf, LeafBlock::Paragraph { .. })
                && !cursor.is_blank()
                && !starts_paragraph_interrupting_block(&cursor);
            if is_lazy_continuation {
                if let LeafBlock::Paragraph {
                    text,
                    in_blockquote: false,
                } = &mut leaf
                {
                    let rest = cursor.rest_after_indent();
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(rest);
                }
                continue;
            }

            close_leaf(&mut leaf, &mut seen, &mut mentions);
            containers.truncate(matched);
        } else {
            // Phase 3: all existing containers matched; check active leaf block continuation.
            match &mut leaf {
                LeafBlock::FencedCode {
                    fence_char,
                    fence_len,
                } => {
                    if cursor.peek_indent() < 4
                        && is_closing_fence(cursor.rest_after_indent(), *fence_char, *fence_len)
                    {
                        leaf = LeafBlock::None;
                    }
                    continue;
                }
                LeafBlock::IndentedCode => {
                    if cursor.is_blank() || cursor.peek_indent() >= 4 {
                        continue;
                    }
                    leaf = LeafBlock::None;
                }
                LeafBlock::Paragraph { .. } => {
                    if cursor.is_blank() {
                        close_leaf(&mut leaf, &mut seen, &mut mentions);
                        continue;
                    }
                    if cursor.peek_indent() < 4 && is_setext_underline(cursor.rest_after_indent()) {
                        close_leaf(&mut leaf, &mut seen, &mut mentions);
                        continue;
                    }
                }
                LeafBlock::None => {
                    if cursor.is_blank() {
                        continue;
                    }
                }
            }
        }

        // Phase 4: open new nested containers or leaf blocks on the remaining slice.
        loop {
            if cursor.is_blank() {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                break;
            }

            let indent = cursor.peek_indent();
            if indent >= 4 {
                if let LeafBlock::Paragraph {
                    text,
                    in_blockquote,
                } = &mut leaf
                {
                    // CommonMark §4.4: an indented code block cannot interrupt a paragraph.
                    if !*in_blockquote {
                        let rest = cursor.rest_after_indent();
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(rest);
                    }
                } else {
                    leaf = LeafBlock::IndentedCode;
                }
                break;
            }

            let rest = cursor.rest_after_indent();
            if rest.starts_with('>') {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                let _ = cursor.consume_blockquote_marker();
                containers.push(Container::BlockQuote);
                continue;
            }

            if let Some((fence_char, fence_len)) = parse_opening_fence(rest) {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                leaf = LeafBlock::FencedCode {
                    fence_char,
                    fence_len,
                };
                break;
            }

            if let Some(heading_text) = parse_atx_heading(rest) {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                if !has_blockquote(&containers) {
                    scan_inline_mentions(heading_text, &mut seen, &mut mentions);
                }
                break;
            }

            if is_thematic_break(rest) {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                break;
            }

            let in_paragraph = matches!(leaf, LeafBlock::Paragraph { .. });
            if let Some(content_indent) = cursor.consume_list_marker(in_paragraph) {
                close_leaf(&mut leaf, &mut seen, &mut mentions);
                containers.push(Container::ListItem { content_indent });
                continue;
            }

            // Plain paragraph text (either continuing an open paragraph or starting a new one).
            let rest = cursor.rest_after_indent();
            match &mut leaf {
                LeafBlock::Paragraph {
                    text,
                    in_blockquote,
                } => {
                    if !*in_blockquote {
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(rest);
                    }
                }
                _ => {
                    let quoted = has_blockquote(&containers);
                    leaf = LeafBlock::Paragraph {
                        text: if quoted {
                            String::new()
                        } else {
                            rest.to_owned()
                        },
                        in_blockquote: quoted,
                    };
                }
            }
            break;
        }
    }

    close_leaf(&mut leaf, &mut seen, &mut mentions);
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

/// Splits Markdown input into lines according to CommonMark 0.31.2 §2.1, treating LF (`\n`),
/// CRLF (`\r\n`), and standalone CR (`\r`) equivalently as line endings (`REQ-039 R2`).
fn commonmark_lines(input: &str) -> CommonMarkLines<'_> {
    CommonMarkLines {
        rest: input,
        finished: input.is_empty(),
    }
}

struct CommonMarkLines<'a> {
    rest: &'a str,
    finished: bool,
}

impl<'a> Iterator for CommonMarkLines<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let bytes = self.rest.as_bytes();
        for (idx, &b) in bytes.iter().enumerate() {
            if b == b'\n' {
                let line = &self.rest[..idx];
                self.rest = &self.rest[idx + 1..];
                if self.rest.is_empty() {
                    self.finished = true;
                }
                return Some(line);
            }
            if b == b'\r' {
                let line = &self.rest[..idx];
                let advance = if bytes.get(idx + 1) == Some(&b'\n') {
                    2
                } else {
                    1
                };
                self.rest = &self.rest[idx + advance..];
                if self.rest.is_empty() {
                    self.finished = true;
                }
                return Some(line);
            }
        }
        let line = self.rest;
        self.rest = "";
        self.finished = true;
        Some(line)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Container {
    BlockQuote,
    ListItem { content_indent: usize },
}

#[derive(Debug, PartialEq, Eq)]
enum LeafBlock {
    None,
    Paragraph { text: String, in_blockquote: bool },
    IndentedCode,
    FencedCode { fence_char: u8, fence_len: usize },
}

fn has_blockquote(containers: &[Container]) -> bool {
    containers
        .iter()
        .any(|c| matches!(c, Container::BlockQuote))
}

fn close_leaf(leaf: &mut LeafBlock, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    if let LeafBlock::Paragraph {
        text,
        in_blockquote: false,
    } = leaf
    {
        if !text.is_empty() {
            scan_inline_mentions(text, seen, out);
        }
    }
    *leaf = LeafBlock::None;
}

/// Column-aware CommonMark line cursor supporting 4-column tab stops and partial-tab consumption.
#[derive(Debug, Clone)]
struct LineCursor<'a> {
    line: &'a str,
    byte_pos: usize,
    col: usize,
    partial_tab_spaces: usize,
}

impl<'a> LineCursor<'a> {
    fn new(line: &'a str) -> Self {
        Self {
            line,
            byte_pos: 0,
            col: 0,
            partial_tab_spaces: 0,
        }
    }

    fn peek_indent(&self) -> usize {
        let mut cols = self.partial_tab_spaces;
        let mut virtual_col = self.col + cols;
        let bytes = self.line.as_bytes();
        let mut pos = self.byte_pos;
        while pos < bytes.len() {
            match bytes[pos] {
                b' ' => {
                    cols += 1;
                    virtual_col += 1;
                    pos += 1;
                }
                b'\t' => {
                    let advance = 4 - (virtual_col % 4);
                    cols += advance;
                    virtual_col += advance;
                    pos += 1;
                }
                _ => break,
            }
        }
        cols
    }

    fn rest_after_indent(&self) -> &'a str {
        let bytes = self.line.as_bytes();
        let mut pos = self.byte_pos;
        while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t') {
            pos += 1;
        }
        &self.line[pos..]
    }

    fn is_blank(&self) -> bool {
        self.rest_after_indent().is_empty()
    }

    fn advance_columns(&mut self, max_cols: usize) -> usize {
        let mut consumed = 0usize;
        while consumed < max_cols {
            if self.partial_tab_spaces > 0 {
                let take = self.partial_tab_spaces.min(max_cols - consumed);
                self.partial_tab_spaces -= take;
                self.col += take;
                consumed += take;
                continue;
            }
            let bytes = self.line.as_bytes();
            if self.byte_pos >= bytes.len() {
                break;
            }
            match bytes[self.byte_pos] {
                b' ' => {
                    self.byte_pos += 1;
                    self.col += 1;
                    consumed += 1;
                }
                b'\t' => {
                    let tab_width = 4 - (self.col % 4);
                    self.byte_pos += 1;
                    let remaining_budget = max_cols - consumed;
                    if tab_width <= remaining_budget {
                        self.col += tab_width;
                        consumed += tab_width;
                    } else {
                        self.col += remaining_budget;
                        self.partial_tab_spaces = tab_width - remaining_budget;
                        consumed += remaining_budget;
                    }
                }
                _ => break,
            }
        }
        consumed
    }

    fn consume_blockquote_marker(&mut self) -> bool {
        let indent = self.peek_indent();
        if indent >= 4 || !self.rest_after_indent().starts_with('>') {
            return false;
        }
        self.advance_columns(indent);
        debug_assert!(self.line.as_bytes().get(self.byte_pos) == Some(&b'>'));
        self.byte_pos += 1;
        self.col += 1;
        // CommonMark §5.1: optional single space (or first column of a tab) following `>`.
        let _ = self.advance_columns(1);
        true
    }

    fn consume_list_marker(&mut self, in_paragraph: bool) -> Option<usize> {
        let indent = self.peek_indent();
        if indent >= 4 {
            return None;
        }
        let rest = self.rest_after_indent();
        let bytes = rest.as_bytes();
        let first = *bytes.first()?;

        let (marker_width, is_ordered_one) = if matches!(first, b'-' | b'*' | b'+') {
            if bytes.len() > 1 && !matches!(bytes[1], b' ' | b'\t') {
                return None;
            }
            (1usize, false)
        } else if first.is_ascii_digit() {
            let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
            if digits == 0 || digits > 9 || digits >= bytes.len() {
                return None;
            }
            if !matches!(bytes[digits], b'.' | b')') {
                return None;
            }
            if bytes.len() > digits + 1 && !matches!(bytes[digits + 1], b' ' | b'\t') {
                return None;
            }
            let num_str = &rest[..digits];
            (digits + 1, num_str == "1")
        } else {
            return None;
        };

        // CommonMark §5.2: ordered lists interrupting a paragraph must start with `1`, and empty
        // list items cannot interrupt a paragraph.
        let mut probe = self.clone();
        probe.advance_columns(indent);
        probe.byte_pos += marker_width;
        probe.col += marker_width;
        if in_paragraph {
            if first.is_ascii_digit() && !is_ordered_one {
                return None;
            }
            if probe.is_blank() {
                return None;
            }
        }

        let spaces_after = probe.peek_indent();
        let padding = if probe.is_blank() || spaces_after >= 5 {
            if spaces_after > 0 {
                probe.advance_columns(1);
            }
            1
        } else {
            probe.advance_columns(spaces_after);
            spaces_after.max(1)
        };

        *self = probe;
        Some(indent + marker_width + padding)
    }
}

fn starts_paragraph_interrupting_block(cursor: &LineCursor<'_>) -> bool {
    if cursor.peek_indent() >= 4 {
        return false;
    }
    let rest = cursor.rest_after_indent();
    if rest.starts_with('>')
        || parse_opening_fence(rest).is_some()
        || parse_atx_heading(rest).is_some()
        || is_thematic_break(rest)
    {
        return true;
    }
    let mut probe = cursor.clone();
    probe.consume_list_marker(true).is_some()
}

fn parse_opening_fence(rest: &str) -> Option<(u8, usize)> {
    let first = *rest.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let len = rest.bytes().take_while(|&b| b == first).count();
    if len < 3 {
        return None;
    }
    let info = &rest[len..];
    // CommonMark §4.5: backtick code fence info strings cannot contain backticks.
    if first == b'`' && info.as_bytes().contains(&b'`') {
        return None;
    }
    Some((first, len))
}

fn is_closing_fence(rest: &str, fence_char: u8, min_len: usize) -> bool {
    let len = rest.bytes().take_while(|&b| b == fence_char).count();
    if len < min_len {
        return false;
    }
    rest[len..].bytes().all(|b| b == b' ' || b == b'\t')
}

fn is_thematic_break(rest: &str) -> bool {
    let Some(&marker) = rest.as_bytes().first() else {
        return false;
    };
    if !matches!(marker, b'-' | b'*' | b'_') {
        return false;
    }
    let mut count = 0usize;
    for b in rest.bytes() {
        if b == marker {
            count += 1;
        } else if b != b' ' && b != b'\t' {
            return false;
        }
    }
    count >= 3
}

fn is_setext_underline(rest: &str) -> bool {
    let Some(&marker) = rest.as_bytes().first() else {
        return false;
    };
    if !matches!(marker, b'=' | b'-') {
        return false;
    }
    let run = rest.bytes().take_while(|&b| b == marker).count();
    run >= 1 && rest[run..].bytes().all(|b| b == b' ' || b == b'\t')
}

fn parse_atx_heading(rest: &str) -> Option<&str> {
    let hashes = rest.bytes().take_while(|&b| b == b'#').count();
    if !(1..=6).contains(&hashes) {
        return None;
    }
    let after = &rest[hashes..];
    if !after.is_empty() && !matches!(after.as_bytes()[0], b' ' | b'\t') {
        return None;
    }
    let trimmed = after.trim_matches([' ', '\t']);
    // Strip optional CommonMark closing `#` sequence preceded by space/tab.
    let without_trailing_hashes = trimmed.trim_end_matches('#');
    if without_trailing_hashes.len() < trimmed.len()
        && (without_trailing_hashes.is_empty() || without_trailing_hashes.ends_with([' ', '\t']))
    {
        Some(without_trailing_hashes.trim_end_matches([' ', '\t']))
    } else {
        Some(trimmed)
    }
}

fn scan_inline_mentions(text: &str, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    let bytes = text.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        // CommonMark §2.4: backslash before ASCII punctuation escapes it outside code spans
        // (e.g. `\`@w1` does not open a code span; `\@w1` is a literal escaped `@`).
        if bytes[i] == b'\\' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_punctuation() {
            i += 2;
            continue;
        }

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
    fn markdown_mention_parser_excludes_lazy_blockquote_continuations_and_indented_code_blocks() {
        // CommonMark §5.1 lazy blockquote continuation lines without `>` stay inside the quote.
        let lazy_quote =
            "> Quoted start\n@lazy-quoted\nstill quoted @lazy-two\n\n@outside-after-blank";
        assert_eq!(
            parse_markdown_mentions(lazy_quote),
            vec!["outside-after-blank"]
        );

        // Document-leading 4-space and tab indented code blocks must not trigger mentions.
        assert!(parse_markdown_mentions("    @indented-start").is_empty());
        assert!(parse_markdown_mentions("\t@tab-indented-start").is_empty());

        // Indented code block after a blank line, followed by normal paragraph text.
        let indented_then_normal =
            "Intro paragraph\n\n    @indented-1\n\n    @indented-2\n@real-after-code";
        assert_eq!(
            parse_markdown_mentions(indented_then_normal),
            vec!["real-after-code"]
        );

        // CommonMark §4.4: indented line immediately after a paragraph line continues the paragraph.
        let paragraph_continuation = "Normal line\n    @still-paragraph";
        assert_eq!(
            parse_markdown_mentions(paragraph_continuation),
            vec!["still-paragraph"]
        );

        // Nested list + fenced code + indented code + blockquote inside list.
        let nested = "\
- item with @list-real
  ```
  @list-fenced
  ```

      @list-indented-code

  > quote in list
  @list-lazy-quote

- next item @list-next
";
        assert_eq!(
            parse_markdown_mentions(nested),
            vec!["list-real", "list-next"]
        );

        // Unclosed fenced code inside a blockquote terminates when blockquote ends (no lazy fence).
        let quote_fence = "> ```\n> @inside-quoted-fence\n@outside-after-quoted-fence";
        assert_eq!(
            parse_markdown_mentions(quote_fence),
            vec!["outside-after-quoted-fence"]
        );

        // ATX heading ends blockquote lazy continuation and still filters inline code spans.
        let heading_mix = "> # Quoted heading @quoted-h\n# Real heading `@code-h` @real-h";
        assert_eq!(parse_markdown_mentions(heading_mix), vec!["real-h"]);
    }

    #[test]
    fn markdown_mention_parser_handles_multiline_inline_code_crlf_and_standalone_cr() {
        let md = "Start `code span\r\nwith @inside-span`\r\noutside @worker-a\r\n```\r\n@inside-fence\r\n```\r\nend @worker-b";
        let parsed = parse_markdown_mentions(md);
        assert_eq!(parsed, vec!["worker-a", "worker-b"]);

        // CommonMark §2.1: standalone CR (`\r`) is a full line ending (`REQ-039 R2`).
        assert!(parse_markdown_mentions("설명\r> @w-target").is_empty());
        assert!(parse_markdown_mentions("설명\r\r    @w-target").is_empty());
        assert!(parse_markdown_mentions("설명\r```\r@w-target\r```").is_empty());
        assert_eq!(
            parse_markdown_mentions(
                "설명\r> @quoted-cr\r\r@normal-after-cr\r\n    @indented-mixed"
            ),
            vec!["normal-after-cr", "indented-mixed"]
        );
        assert_eq!(
            parse_markdown_mentions("설명\r> @quoted-cr\r\r    @indented-cr\r\n@after-cr-code"),
            vec!["after-cr-code"]
        );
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
