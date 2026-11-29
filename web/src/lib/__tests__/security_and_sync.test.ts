// @vitest-environment jsdom
import { describe, expect, it } from "vitest";
import {
  classifyAttachmentRenderKind,
  formatBytes,
  renderSafeMarkdown,
} from "../markdown";
import { computeMaxSeq, mergeMessagesAsc } from "../../state/store";
import type { AttachmentDto, MessageDto } from "../../types";

function sampleAttachment(overrides: Partial<AttachmentDto>): AttachmentDto {
  return {
    attachment_id: "att-1",
    room_id: "general",
    filename: "file.bin",
    mime_type: "application/octet-stream",
    byte_size: 1024,
    sha256: "a".repeat(64),
    is_inline_safe: false,
    ...overrides,
  };
}

function sampleMessage(seq: number, threadId: string | null = null): MessageDto {
  return {
    message_id: `msg-${seq}`,
    room_id: "general",
    thread_id: threadId,
    seq_id: seq,
    sender_type: "human",
    sender_id: "admin",
    sender_display_name: "Admin",
    body_md: `Message ${seq}`,
    attachments: [],
    created_at: "2026-11-29T00:00:00Z",
  };
}

describe("Markdown XSS sanitization and attachment inline-safety guard (NFR-005)", () => {
  it("strips script, iframe, svg, event handlers, and javascript: links", () => {
    const dirty = [
      "# Safe Heading",
      "<script>alert('xss')</script>",
      "<img src=x onerror=alert(1)>",
      "<svg onload=alert(2)><script>alert(3)</script></svg>",
      '<a href="javascript:alert(4)">evil</a>',
      '<a href="https://example.com">ok</a>',
    ].join("\n\n");

    const clean = renderSafeMarkdown(dirty);
    expect(clean).toContain("<h1>Safe Heading</h1>");
    expect(clean).not.toContain("<script");
    expect(clean).not.toContain("onerror");
    expect(clean).not.toContain("<svg");
    expect(clean).not.toContain("javascript:");
    expect(clean).toContain('href="https://example.com"');
    expect(clean).toContain('rel="noopener noreferrer"');
  });

  it("enforces download-only rendering for unsafe or SVG attachments", () => {
    expect(
      classifyAttachmentRenderKind(
        sampleAttachment({ mime_type: "image/png", is_inline_safe: true }),
      ),
    ).toBe("image");

    expect(
      classifyAttachmentRenderKind(
        sampleAttachment({ mime_type: "video/mp4", is_inline_safe: true }),
      ),
    ).toBe("video");

    // Defense-in-depth: SVG is NEVER rendered inline even if a flag were mis-set.
    expect(
      classifyAttachmentRenderKind(
        sampleAttachment({ mime_type: "image/svg+xml", is_inline_safe: true }),
      ),
    ).toBe("download");

    expect(
      classifyAttachmentRenderKind(
        sampleAttachment({ mime_type: "text/html", is_inline_safe: false }),
      ),
    ).toBe("download");

    expect(formatBytes(104 * 1024 * 1024)).toBe("104 MiB");
  });
});

describe("Message timeline deduplication and room-wide seq cursor tracking", () => {
  it("merges overlapping pages ascending without duplicates and tracks max seq across threads", () => {
    const existing = [sampleMessage(1), sampleMessage(3)];
    const incoming = [sampleMessage(2), sampleMessage(3), sampleMessage(4)];
    const merged = mergeMessagesAsc(existing, incoming);
    expect(merged.map((m) => m.seq_id)).toEqual([1, 2, 3, 4]);

    const threadMsg = sampleMessage(9, "thread-1");
    expect(computeMaxSeq(4, [threadMsg])).toBe(9);
  });
});
