import DOMPurify from "dompurify";
import { marked } from "marked";
import type { AttachmentDto } from "../types";

const ALLOWED_TAGS = [
  "a",
  "blockquote",
  "br",
  "code",
  "del",
  "em",
  "h1",
  "h2",
  "h3",
  "h4",
  "h5",
  "h6",
  "hr",
  "li",
  "ol",
  "p",
  "pre",
  "strong",
  "table",
  "tbody",
  "td",
  "th",
  "thead",
  "tr",
  "ul",
];

const ALLOWED_ATTR = ["href", "title", "target", "rel", "class"];

let hooksConfigured = false;

function ensurePurifyHooks(): void {
  if (hooksConfigured) return;
  hooksConfigured = true;
  DOMPurify.addHook("afterSanitizeAttributes", (node) => {
    if (node.tagName === "A") {
      const href = node.getAttribute("href") ?? "";
      const trimmed = href.trim();
      if (
        trimmed &&
        !/^(https?:|mailto:|\/(?!\/)|#)/i.test(trimmed)
      ) {
        node.removeAttribute("href");
      } else if (/^https?:/i.test(trimmed)) {
        node.setAttribute("target", "_blank");
        node.setAttribute("rel", "noopener noreferrer");
      }
    }
  });
}

/**
 * Renders untrusted Markdown into strictly sanitized HTML (`ui_spec.md` §1, `NFR-005`).
 * Blocks inline `<script>`, `<iframe>`, `<svg>`, `<style>`, inline event handlers, and
 * `javascript:`/`data:` URLs.
 */
export function renderSafeMarkdown(bodyMd: string): string {
  ensurePurifyHooks();
  const parsed = marked.parse(bodyMd, {
    async: false,
    gfm: true,
    breaks: true,
  });
  const rawHtml = typeof parsed === "string" ? parsed : "";
  return DOMPurify.sanitize(rawHtml, {
    ALLOWED_TAGS,
    ALLOWED_ATTR,
    ALLOW_DATA_ATTR: false,
    FORBID_TAGS: [
      "script",
      "style",
      "iframe",
      "object",
      "embed",
      "svg",
      "math",
      "form",
      "input",
      "textarea",
      "select",
      "button",
      "img",
      "video",
      "audio",
    ],
    FORBID_ATTR: ["style", "onerror", "onload", "onclick", "onmouseover"],
  });
}

/**
 * Returns `true` ONLY when an attachment is explicitly marked safe for inline rendering by the
 * hub AND has a non-SVG image or HTML5 video MIME type (`NFR-005`, `ui_spec.md` §1).
 */
export function classifyAttachmentRenderKind(
  att: AttachmentDto,
): "image" | "video" | "download" {
  if (!att.is_inline_safe) {
    return "download";
  }
  const mime = att.mime_type.toLowerCase();
  if (mime.startsWith("image/") && !mime.includes("svg")) {
    return "image";
  }
  if (mime.startsWith("video/")) {
    return "video";
  }
  return "download";
}

/** Formats byte lengths into compact human-readable strings (e.g., `104.2 MiB`). */
export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let value = bytes / 1024;
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx += 1;
  }
  return `${value.toFixed(value >= 100 ? 0 : 1)} ${units[idx]}`;
}
