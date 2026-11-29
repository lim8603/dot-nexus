//! Pure domain helpers for media MIME/XSS classification, filename sanitization,
//! `Content-Disposition` encoding, and RFC 9110 HTTP `Range` parsing (`FR-003`, `NFR-005`).
//!
//! Zero filesystem or network I/O — purely deterministic and unit-tested.

/// Default maximum single attachment upload size (`2 GiB`, `interface_contract.md` §7).
pub const DEFAULT_MAX_UPLOAD_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Maximum sanitized filename byte length persisted in `attachments.original_filename`.
pub const MAX_FILENAME_BYTES: usize = 255;

/// Result of parsing an HTTP `Range` header against a known `total_size` (RFC 9110 §14.1.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeParseResult {
    /// Serve the entire entity (`200 OK`, e.g., unsupported multi-range or non-`bytes=` unit).
    Full,
    /// Serve an inclusive byte range `[start, end]` (`206 Partial Content`).
    Partial {
        /// Inclusive zero-based start byte offset.
        start: u64,
        /// Inclusive zero-based end byte offset (`start <= end < total_size`).
        end: u64,
    },
    /// Byte range cannot be satisfied (`416 Range Not Satisfiable`).
    Unsatisfiable,
}

/// Parses a single RFC 9110 `bytes=...` HTTP `Range` header value against `total_size`.
#[must_use]
pub fn parse_http_range_header(raw: &str, total_size: u64) -> RangeParseResult {
    let trimmed = raw.trim();
    let Some(spec_list) = trimmed
        .strip_prefix("bytes=")
        .or_else(|| trimmed.strip_prefix("BYTES="))
    else {
        return RangeParseResult::Full;
    };

    let spec = spec_list.trim();
    if spec.is_empty() {
        return RangeParseResult::Unsatisfiable;
    }
    // Multi-range requests fall back to full `200 OK` per RFC 9110 §14.2.
    if spec.contains(',') {
        return RangeParseResult::Full;
    }

    if total_size == 0 {
        return RangeParseResult::Unsatisfiable;
    }

    let Some((start_str, end_str)) = spec.split_once('-') else {
        return RangeParseResult::Unsatisfiable;
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();

    if start_str.is_empty() {
        // Suffix range: `bytes=-N` (last N bytes).
        let Ok(suffix) = end_str.parse::<u64>() else {
            return RangeParseResult::Unsatisfiable;
        };
        if suffix == 0 {
            return RangeParseResult::Unsatisfiable;
        }
        let start = total_size.saturating_sub(suffix);
        return RangeParseResult::Partial {
            start,
            end: total_size - 1,
        };
    }

    let Ok(start) = start_str.parse::<u64>() else {
        return RangeParseResult::Unsatisfiable;
    };
    if start >= total_size {
        return RangeParseResult::Unsatisfiable;
    }

    if end_str.is_empty() {
        // Open-ended range: `bytes=N-`.
        return RangeParseResult::Partial {
            start,
            end: total_size - 1,
        };
    }

    let Ok(raw_end) = end_str.parse::<u64>() else {
        return RangeParseResult::Unsatisfiable;
    };
    if raw_end < start {
        return RangeParseResult::Unsatisfiable;
    }

    let end = raw_end.min(total_size - 1);
    RangeParseResult::Partial { start, end }
}

/// Sanitizes an untrusted client-provided display filename (`attachments.original_filename`).
///
/// The result is NEVER used as a filesystem path; disk storage always uses `<room_id>/<attachment_id>`.
#[must_use]
pub fn sanitize_original_filename(raw: &str) -> String {
    // Take only the last path segment across both POSIX and Windows separators.
    let tail = raw.rsplit(['/', '\\']).next().unwrap_or(raw);

    let mut cleaned = String::with_capacity(tail.len().min(MAX_FILENAME_BYTES));
    for ch in tail.chars() {
        if ch.is_control() || matches!(ch, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') {
            continue;
        }
        if cleaned.len() + ch.len_utf8() > MAX_FILENAME_BYTES {
            break;
        }
        cleaned.push(ch);
    }

    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." || trimmed.contains("..") {
        let collapsed = trimmed.replace("..", "_");
        let final_name = collapsed.trim().trim_matches('.');
        if final_name.is_empty() {
            return "unnamed".to_owned();
        }
        return final_name.to_owned();
    }

    trimmed.to_owned()
}

/// Formats a safe HTTP `Content-Disposition` header (`inline` or `attachment`) with both an
/// ASCII fallback `filename="..."` and RFC 5987 `filename*=UTF-8''...` encoding.
#[must_use]
pub fn format_content_disposition(inline: bool, sanitized_filename: &str) -> String {
    let disposition = if inline { "inline" } else { "attachment" };
    let safe = sanitize_original_filename(sanitized_filename);

    let ascii_fallback: String = safe
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ' ') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let ascii_fallback = ascii_fallback.trim().trim_matches('.');
    let ascii_fallback = if ascii_fallback.is_empty() {
        "file"
    } else {
        ascii_fallback
    };

    let mut pct_encoded = String::with_capacity(safe.len() * 2);
    for byte in safe.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b'~') {
            pct_encoded.push(*byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(pct_encoded, "%{byte:02X}");
        }
    }

    format!("{disposition}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{pct_encoded}")
}

/// Classifies an attachment's canonical MIME type and `is_inline_safe` flag from magic bytes,
/// sanitized filename extension, and optional client-declared `Content-Type` (`data_model.md` §1.8, `NFR-005`).
///
/// Security invariants:
/// - Any HTML, SVG, XML, JavaScript, or active script signature in content OR extension ALWAYS
///   yields `is_inline_safe = false`, regardless of declared MIME type.
/// - Only verified `image/*` (excluding SVG), `video/*`, `audio/*`, and non-markup UTF-8
///   `text/plain` are marked `is_inline_safe = true`.
#[must_use]
pub fn classify_media_mime_and_inline_safety(
    sniff_prefix: &[u8],
    sanitized_filename: &str,
    declared_content_type: Option<&str>,
) -> (String, bool) {
    let ext = sanitized_filename
        .rsplit_once('.')
        .map(|(_, ext)| ext.to_ascii_lowercase())
        .unwrap_or_default();

    let ext_is_dangerous = matches!(
        ext.as_str(),
        "html"
            | "htm"
            | "xhtml"
            | "svg"
            | "svgz"
            | "xml"
            | "xsl"
            | "xslt"
            | "js"
            | "mjs"
            | "cjs"
            | "mhtml"
            | "mht"
            | "swf"
            | "hta"
            | "shtml"
    );

    let prefix_looks_like_active_markup = looks_like_html_svg_or_xml(sniff_prefix);
    if prefix_looks_like_active_markup {
        let lower_prefix = lowercase_ascii_prefix(sniff_prefix);
        let mime = if lower_prefix.contains("<svg") || ext == "svg" || ext == "svgz" {
            "image/svg+xml"
        } else if lower_prefix.contains("<!doctype html")
            || lower_prefix.contains("<html")
            || lower_prefix.contains("<script")
            || matches!(ext.as_str(), "html" | "htm" | "xhtml" | "shtml")
        {
            "text/html"
        } else {
            "application/xml"
        };
        return (mime.to_owned(), false);
    }

    if ext_is_dangerous {
        let mime = match ext.as_str() {
            "svg" | "svgz" => "image/svg+xml",
            "html" | "htm" | "shtml" => "text/html",
            "xhtml" => "application/xhtml+xml",
            "js" | "mjs" | "cjs" => "text/javascript",
            "xml" | "xsl" | "xslt" => "application/xml",
            _ => "application/octet-stream",
        };
        return (mime.to_owned(), false);
    }

    // 1. Magic-byte detection for safe binary media formats.
    if let Some((mime, inline_safe)) = sniff_magic_mime(sniff_prefix) {
        return (mime.to_owned(), inline_safe);
    }

    // 2. Clean UTF-8 plain text (no NUL bytes, no HTML/SVG/XML markup).
    let declared_base = declared_content_type
        .map(|ct| {
            ct.split(';')
                .next()
                .unwrap_or(ct)
                .trim()
                .to_ascii_lowercase()
        })
        .unwrap_or_default();

    let ext_is_plain_text = matches!(
        ext.as_str(),
        "txt"
            | "log"
            | "md"
            | "markdown"
            | "csv"
            | "json"
            | "toml"
            | "yaml"
            | "yml"
            | "rs"
            | "ts"
            | "py"
    );

    if (ext_is_plain_text || declared_base == "text/plain") && is_clean_utf8_text(sniff_prefix) {
        return ("text/plain".to_owned(), true);
    }

    // 3. Safe fallback by extension for media types whose containers lack a unique prefix in the
    //    first bytes, never allowing arbitrary client-declared active MIME types inline.
    match ext.as_str() {
        "mp3" => ("audio/mpeg".to_owned(), true),
        "ogg" | "oga" => ("audio/ogg".to_owned(), true),
        "ogv" => ("video/ogg".to_owned(), true),
        "pdf" => ("application/pdf".to_owned(), false),
        "zip" => ("application/zip".to_owned(), false),
        _ => ("application/octet-stream".to_owned(), false),
    }
}

fn sniff_magic_mime(prefix: &[u8]) -> Option<(&'static str, bool)> {
    if prefix.len() >= 8 && prefix[..8] == [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A] {
        return Some(("image/png", true));
    }
    if prefix.len() >= 3 && prefix[..3] == [0xFF, 0xD8, 0xFF] {
        return Some(("image/jpeg", true));
    }
    if prefix.len() >= 6 && (&prefix[..6] == b"GIF87a" || &prefix[..6] == b"GIF89a") {
        return Some(("image/gif", true));
    }
    if prefix.len() >= 12 && &prefix[..4] == b"RIFF" && &prefix[8..12] == b"WEBP" {
        return Some(("image/webp", true));
    }
    if prefix.len() >= 2 && &prefix[..2] == b"BM" {
        return Some(("image/bmp", true));
    }
    if prefix.len() >= 12 && &prefix[4..8] == b"ftyp" {
        let brand = &prefix[8..12];
        if brand == b"avif" || brand == b"avis" {
            return Some(("image/avif", true));
        }
        if brand == b"M4A " || brand == b"M4B " {
            return Some(("audio/mp4", true));
        }
        return Some(("video/mp4", true));
    }
    if prefix.len() >= 4 && prefix[..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        return Some(("video/webm", true));
    }
    if prefix.len() >= 4 && &prefix[..4] == b"OggS" {
        return Some(("audio/ogg", true));
    }
    if prefix.len() >= 12 && &prefix[..4] == b"RIFF" && &prefix[8..12] == b"WAVE" {
        return Some(("audio/wav", true));
    }
    if prefix.len() >= 4 && &prefix[..4] == b"fLaC" {
        return Some(("audio/flac", true));
    }
    if prefix.len() >= 3 && &prefix[..3] == b"ID3" {
        return Some(("audio/mpeg", true));
    }
    if prefix.len() >= 2 && prefix[0] == 0xFF && (prefix[1] & 0xE0) == 0xE0 {
        return Some(("audio/mpeg", true));
    }
    if prefix.len() >= 5 && &prefix[..5] == b"%PDF-" {
        return Some(("application/pdf", false));
    }
    if prefix.len() >= 4 && prefix[..4] == [0x50, 0x4B, 0x03, 0x04] {
        return Some(("application/zip", false));
    }
    None
}

fn lowercase_ascii_prefix(bytes: &[u8]) -> String {
    let slice = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
    let capped = &slice[..slice.len().min(1024)];
    String::from_utf8_lossy(capped).to_ascii_lowercase()
}

fn looks_like_html_svg_or_xml(prefix: &[u8]) -> bool {
    let lower = lowercase_ascii_prefix(prefix);
    let trimmed = lower.trim_start();
    if trimmed.starts_with("<!doctype html")
        || trimmed.starts_with("<html")
        || trimmed.starts_with("<svg")
        || trimmed.starts_with("<?xml")
        || trimmed.starts_with("<script")
        || trimmed.starts_with("<iframe")
        || trimmed.starts_with("<head")
        || trimmed.starts_with("<body")
    {
        return true;
    }
    // Also detect embedded SVG/HTML script tags near the start of polyglot/text files.
    trimmed.contains("<script")
        || trimmed.contains("<svg")
        || trimmed.contains("<!doctype html")
        || trimmed.contains("<html")
        || trimmed.contains("<iframe")
}

fn is_clean_utf8_text(prefix: &[u8]) -> bool {
    if prefix.contains(&0) {
        return false;
    }
    match std::str::from_utf8(prefix) {
        Ok(_) => true,
        Err(err) => {
            // Allow an incomplete trailing UTF-8 multibyte character caused by prefix truncation.
            err.error_len().is_none()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RangeParseResult, classify_media_mime_and_inline_safety, format_content_disposition,
        parse_http_range_header, sanitize_original_filename,
    };

    #[test]
    fn media_classifier_blocks_html_and_svg_xss_even_when_disguised() {
        let (mime, safe) = classify_media_mime_and_inline_safety(
            b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR",
            "screenshot.png",
            Some("image/png"),
        );
        assert_eq!(mime, "image/png");
        assert!(safe);

        // SVG disguised as .png with image/png header MUST be blocked from inline rendering.
        let (svg_mime, svg_safe) = classify_media_mime_and_inline_safety(
            b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>",
            "avatar.png",
            Some("image/png"),
        );
        assert_eq!(svg_mime, "image/svg+xml");
        assert!(!svg_safe);

        // HTML disguised as .txt MUST be blocked from inline rendering.
        let (html_mime, html_safe) = classify_media_mime_and_inline_safety(
            b"<!DOCTYPE html><html><script>alert(1)</script></html>",
            "notes.txt",
            Some("text/plain"),
        );
        assert_eq!(html_mime, "text/html");
        assert!(!html_safe);

        // Plain UTF-8 text without markup is inline-safe.
        let (txt_mime, txt_safe) = classify_media_mime_and_inline_safety(
            "Hello, dot-nexus 로그\n".as_bytes(),
            "build.log",
            Some("text/plain"),
        );
        assert_eq!(txt_mime, "text/plain");
        assert!(txt_safe);

        // .svg extension without tags is still never inline-safe.
        let (ext_svg_mime, ext_svg_safe) =
            classify_media_mime_and_inline_safety(b"plain bytes", "diagram.svg", Some("image/png"));
        assert_eq!(ext_svg_mime, "image/svg+xml");
        assert!(!ext_svg_safe);
    }

    #[test]
    fn filename_sanitization_and_content_disposition_block_traversal_and_header_injection() {
        assert_eq!(sanitize_original_filename("../../etc/passwd"), "passwd");
        assert_eq!(
            sanitize_original_filename("C:\\Users\\evil\\..\\report\r\nX-Inject: 1.html"),
            "reportX-Inject 1.html"
        );
        assert_eq!(sanitize_original_filename("..."), "unnamed");

        let cd = format_content_disposition(false, "보고서 2026.html");
        assert!(cd.starts_with("attachment; filename=\""));
        assert!(cd.contains("filename*=UTF-8''"));
        assert!(!cd.contains('\r') && !cd.contains('\n'));
    }

    #[test]
    fn http_range_parser_handles_partial_suffix_clamping_and_unsatisfiable_ranges() {
        assert_eq!(
            parse_http_range_header("bytes=0-99", 1000),
            RangeParseResult::Partial { start: 0, end: 99 }
        );
        assert_eq!(
            parse_http_range_header("bytes=900-5000", 1000),
            RangeParseResult::Partial {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            parse_http_range_header("bytes=250-", 1000),
            RangeParseResult::Partial {
                start: 250,
                end: 999
            }
        );
        assert_eq!(
            parse_http_range_header("bytes=-100", 1000),
            RangeParseResult::Partial {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            parse_http_range_header("bytes=-5000", 1000),
            RangeParseResult::Partial { start: 0, end: 999 }
        );
        assert_eq!(
            parse_http_range_header("bytes=1000-", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range_header("bytes=50-10", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range_header("bytes=-0", 1000),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range_header("bytes=0-0", 0),
            RangeParseResult::Unsatisfiable
        );
        assert_eq!(
            parse_http_range_header("bytes=0-10, 20-30", 1000),
            RangeParseResult::Full
        );
    }
}
