//! Embedded Web UI static asset server (`rust-embed`, `TASK-005`, `T2`, `ADR-001`, `ui_spec.md`).
//!
//! Gated behind the `embedded-ui` Cargo feature (`default = ["embedded-ui"]`) so `nexus-core`
//! and `nexus-cli` can also compile independently with `--no-default-features` without requiring
//! `web/dist` to exist on disk (`T2`).

use axum::http::{Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};

#[cfg(feature = "embedded-ui")]
const UI_INDEX_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' blob: data:; media-src 'self' blob:; connect-src 'self' ws: wss:; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'";

#[cfg(feature = "embedded-ui")]
#[derive(rust_embed::Embed)]
#[folder = "../../web/dist"]
struct EmbeddedUiAssets;

/// Serves embedded Web UI static assets (`/`, `/assets/*`, `/manifest.webmanifest`, `/sw.js`,
/// `/icons/*`) with strict zero-external-origin CSP and SPA fallback when `embedded-ui` is enabled,
/// or returns a clean `404` JSON envelope when compiled with `--no-default-features` (`T2`).
pub async fn serve_embedded_ui(method: Method, uri: Uri) -> Response {
    if method != Method::GET && method != Method::HEAD {
        return (
            StatusCode::METHOD_NOT_ALLOWED,
            [(header::ALLOW, "GET, HEAD")],
        )
            .into_response();
    }

    let raw_path = uri.path();
    // Defense-in-depth: never return SPA HTML for API or WebSocket namespaces.
    if raw_path == "/api"
        || raw_path.starts_with("/api/")
        || raw_path == "/ws"
        || raw_path.starts_with("/ws/")
    {
        return (
            StatusCode::NOT_FOUND,
            [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        )
            .into_response();
    }

    if raw_path.contains("..") || raw_path.contains('\\') || raw_path.contains('\0') {
        return (
            StatusCode::BAD_REQUEST,
            [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        )
            .into_response();
    }

    #[cfg(feature = "embedded-ui")]
    {
        let rel_path = raw_path.trim_start_matches('/');
        let lookup = if rel_path.is_empty() {
            "index.html"
        } else {
            rel_path
        };

        if let Some(asset) = EmbeddedUiAssets::get(lookup) {
            return build_asset_response(lookup, asset.data.as_ref(), method == Method::HEAD);
        }

        // Never fall back to `index.html` for missing static asset files (`.js`, `.css`, etc.).
        if looks_like_static_asset_path(lookup) {
            return (
                StatusCode::NOT_FOUND,
                [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
            )
                .into_response();
        }

        if let Some(index) = EmbeddedUiAssets::get("index.html") {
            return build_asset_response("index.html", index.data.as_ref(), method == Method::HEAD);
        }

        (
            StatusCode::NOT_FOUND,
            [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")],
        )
            .into_response()
    }

    #[cfg(not(feature = "embedded-ui"))]
    {
        let _ = raw_path;
        let body = if method == Method::HEAD {
            String::new()
        } else {
            r#"{"error":{"code":"ERR_NOT_FOUND","message":"Embedded Web UI is disabled in this build (compiled without the 'embedded-ui' feature)."}}"#.to_owned()
        };
        (
            StatusCode::NOT_FOUND,
            [
                (header::CONTENT_TYPE, "application/json; charset=utf-8"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            body,
        )
            .into_response()
    }
}

#[cfg(feature = "embedded-ui")]
fn build_asset_response(path: &str, bytes: &[u8], head_only: bool) -> Response {
    let content_type = content_type_for_path(path);
    let cache_control = if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    let body = if head_only {
        Vec::new()
    } else {
        bytes.to_vec()
    };

    let mut resp = (StatusCode::OK, body).into_response();
    let headers = resp.headers_mut();
    if let Ok(ct) = header::HeaderValue::from_str(content_type) {
        headers.insert(header::CONTENT_TYPE, ct);
    }
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static(cache_control),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        header::HeaderValue::from_static("no-referrer"),
    );
    if path == "index.html" {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            header::HeaderValue::from_static(UI_INDEX_CSP),
        );
    }
    resp
}

#[cfg(feature = "embedded-ui")]
fn looks_like_static_asset_path(rel_path: &str) -> bool {
    if rel_path.starts_with("assets/") || rel_path.starts_with("icons/") {
        return true;
    }
    let last_segment = rel_path.rsplit('/').next().unwrap_or(rel_path);
    last_segment.contains('.')
}

#[cfg(feature = "embedded-ui")]
fn content_type_for_path(path: &str) -> &'static str {
    let ext = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "json" => "application/json; charset=utf-8",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "woff2" => "font/woff2",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}
