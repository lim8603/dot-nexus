// @vitest-environment jsdom
import { h, render } from "preact";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AdminUsersModal } from "../../components/AdminUsersModal";
import {
  classifyAttachmentRenderKind,
  formatBytes,
  renderSafeMarkdown,
} from "../markdown";
import { UiWsClient, type SessionProbeResult, type WsConnectionState } from "../ws";
import {
  EMPTY_COMPOSER,
  EMPTY_TIMELINE,
  addStagedAttachmentForRoom,
  adminUsersModalOpen,
  applyLiveMessageToTimeline,
  clearSentComposerStateForRoom,
  computeMaxSeq,
  markLoadedTimelinesStale,
  me,
  mergeMessagesAsc,
  replayRoomUntilCaughtUp,
  type RoomComposerState,
  type RoomTimelineState,
} from "../../state/store";
import type { AttachmentDto, MessageDto, MessageListResponse } from "../../types";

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

  it("marks all loaded rooms stale on reconnect and recovers inactive rooms upon later revisit (REQ-030 R2)", async () => {
    let store: Record<string, RoomTimelineState> = {
      "room-a": {
        ...EMPTY_TIMELINE,
        loaded: true,
        messages: [sampleMessage(10)],
        lastRoomSeq: 10,
      },
      "room-b": {
        ...EMPTY_TIMELINE,
        loaded: true,
        messages: [{ ...sampleMessage(20), room_id: "room-b" }],
        lastRoomSeq: 20,
      },
    };

    store = markLoadedTimelinesStale(store);
    expect(store["room-a"]?.stale).toBe(true);
    expect(store["room-a"]?.resyncCursor).toBe(10);
    expect(store["room-b"]?.stale).toBe(true);
    expect(store["room-b"]?.resyncCursor).toBe(20);

    const getTl = (id: string) => store[id] ?? EMPTY_TIMELINE;
    const setTl = (id: string, updater: (prev: RoomTimelineState) => RoomTimelineState) => {
      store = { ...store, [id]: updater(store[id] ?? EMPTY_TIMELINE) };
    };

    // Replay active room-a first; room-b must stay stale until revisited.
    await replayRoomUntilCaughtUp("room-a", getTl, setTl, async (_roomId, opts) => {
      expect(opts.afterSeq).toBe(10);
      expect(opts.includeThreads).toBe(true);
      return {
        messages: [sampleMessage(11)],
        has_more: false,
        next_seq: 11,
      };
    });

    expect(store["room-a"]?.stale).toBe(false);
    expect(store["room-a"]?.resyncCursor).toBeNull();
    expect(store["room-b"]?.stale).toBe(true);
    expect(store["room-b"]?.resyncCursor).toBe(20);

    // Revisiting room-b replays missed main + thread messages from frozen cursor 20.
    await replayRoomUntilCaughtUp("room-b", getTl, setTl, async (_roomId, opts) => {
      expect(opts.afterSeq).toBe(20);
      expect(opts.includeThreads).toBe(true);
      return {
        messages: [
          { ...sampleMessage(21), room_id: "room-b" },
          { ...sampleMessage(22, "thread-x"), room_id: "room-b" },
        ],
        has_more: false,
        next_seq: 22,
      };
    });

    expect(store["room-b"]?.stale).toBe(false);
    expect(store["room-b"]?.resyncCursor).toBeNull();
    expect(store["room-b"]?.messages.map((m) => m.seq_id)).toEqual([20, 21]);
    expect(store["room-b"]?.lastRoomSeq).toBe(22);
  });

  it("replays >5,000 missed messages without cap, isolates resyncCursor from live WS events, and retries after failure (REQ-030 R2)", async () => {
    const TOTAL_PAGES = 27;
    const PAGE_SIZE = 200;
    const TOTAL_REPLAYED = TOTAL_PAGES * PAGE_SIZE; // 5,400 > 5,000

    let store: Record<string, RoomTimelineState> = {
      general: {
        ...EMPTY_TIMELINE,
        loaded: true,
        stale: true,
        staleEpoch: 1,
        resyncCursor: 0,
        lastRoomSeq: 0,
      },
    };

    const getTl = (id: string) => store[id] ?? EMPTY_TIMELINE;
    const setTl = (id: string, updater: (prev: RoomTimelineState) => RoomTimelineState) => {
      store = { ...store, [id]: updater(store[id] ?? EMPTY_TIMELINE) };
    };

    let failedOnce = false;
    const fetchPage = async (
      _roomId: string,
      opts: { afterSeq?: number; includeThreads?: boolean; limit?: number },
    ): Promise<MessageListResponse> => {
      const after = opts.afterSeq ?? 0;

      // Simulate a live WS message arriving mid-replay AND a transient page-3 network error.
      if (after === 400 && !failedOnce) {
        failedOnce = true;
        setTl("general", (prev) => applyLiveMessageToTimeline(prev, sampleMessage(9999)));
        throw new Error("Simulated transient network error on page 3");
      }

      if (after >= TOTAL_REPLAYED) {
        return { messages: [], has_more: false, next_seq: after };
      }

      const start = after + 1;
      const end = Math.min(after + PAGE_SIZE, TOTAL_REPLAYED);
      const msgs: MessageDto[] = [];
      for (let seq = start; seq <= end; seq += 1) {
        msgs.push(sampleMessage(seq));
      }

      return {
        messages: msgs,
        has_more: end < TOTAL_REPLAYED,
        next_seq: end,
      };
    };

    await expect(
      replayRoomUntilCaughtUp("general", getTl, setTl, fetchPage),
    ).rejects.toThrow("Simulated transient network error on page 3");

    // Live message seq 9999 updated lastRoomSeq, but resyncCursor MUST stay frozen at 400!
    expect(store.general?.stale).toBe(true);
    expect(store.general?.resyncCursor).toBe(400);
    expect(store.general?.lastRoomSeq).toBe(9999);
    expect(store.general?.resyncError).toContain("transient network error");

    // Retry resumes from cursor 400 and replays all remaining pages up to 5,400.
    await replayRoomUntilCaughtUp("general", getTl, setTl, fetchPage);

    const tl = store.general!;
    expect(tl.stale).toBe(false);
    expect(tl.resyncCursor).toBeNull();
    expect(tl.resyncError).toBeNull();
    expect(tl.messages.length).toBe(TOTAL_REPLAYED + 1);
    expect(tl.messages[0]?.seq_id).toBe(1);
    expect(tl.messages[TOTAL_REPLAYED - 1]?.seq_id).toBe(TOTAL_REPLAYED);
    expect(tl.messages[TOTAL_REPLAYED]?.seq_id).toBe(9999);
  });
});

describe("Per-room composer isolation (REQ-030 R3)", () => {
  it("keeps uploaded attachments and drafts isolated per room even when switching rooms", () => {
    let map: Record<string, RoomComposerState> = {
      "room-a": { ...EMPTY_COMPOSER, draft: "Draft A" },
      "room-b": { ...EMPTY_COMPOSER, draft: "Draft B" },
    };

    const attA1 = sampleAttachment({ attachment_id: "att-a1", room_id: "room-a", filename: "a1.png" });
    const attA2 = sampleAttachment({ attachment_id: "att-a2", room_id: "room-a", filename: "a2.png" });

    // Upload started in room-a completes after user switched to room-b -> MUST land in room-a only.
    map = addStagedAttachmentForRoom(map, "room-a", attA1);
    map = addStagedAttachmentForRoom(map, "room-a", attA2);

    expect(map["room-a"]?.stagedAttachments.map((a) => a.attachment_id)).toEqual([
      "att-a1",
      "att-a2",
    ]);
    expect(map["room-b"]?.stagedAttachments).toEqual([]);
    expect(map["room-b"]?.draft).toBe("Draft B");

    // Sending room-a with only att-a1 clears room-a's draft and att-a1, preserving att-a2 and room-b.
    map = clearSentComposerStateForRoom(map, "room-a", ["att-a1"]);
    expect(map["room-a"]?.draft).toBe("");
    expect(map["room-a"]?.stagedAttachments.map((a) => a.attachment_id)).toEqual(["att-a2"]);
    expect(map["room-b"]?.draft).toBe("Draft B");
    expect(map["room-b"]?.stagedAttachments).toEqual([]);
  });
});

class MockWebSocket {
  static readonly OPEN = 1;
  static instances: MockWebSocket[] = [];

  readyState = MockWebSocket.OPEN;
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: string }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  sent: string[] = [];

  constructor(public readonly url: string) {
    MockWebSocket.instances.push(this);
  }

  send(data: string): void {
    this.sent.push(data);
  }

  close(code = 1000, reason = ""): void {
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

describe("UiWsClient offline session expiry probe (REQ-030 R4)", () => {
  const originalWebSocket = globalThis.WebSocket;

  afterEach(() => {
    vi.useRealTimers();
    globalThis.WebSocket = originalWebSocket;
    MockWebSocket.instances = [];
  });

  it("retries on transient network errors without logging out, then halts cleanly when session is revoked offline", async () => {
    vi.useFakeTimers();
    MockWebSocket.instances = [];
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;

    const states: WsConnectionState[] = [];
    const revoked: string[] = [];
    const probeResults: SessionProbeResult[] = ["network_error", "revoked"];
    const verifySession = vi.fn(async (): Promise<SessionProbeResult> => {
      return probeResults.shift() ?? "revoked";
    });

    const client = new UiWsClient({
      onStateChange: (s) => states.push(s),
      onFrame: () => {},
      onSessionRevoked: (reason) => revoked.push(reason),
      verifySession,
    });

    client.start("general");
    expect(MockWebSocket.instances).toHaveLength(1);

    // Simulate abnormal disconnect (1006), e.g., network outage / 401 handshake failure.
    MockWebSocket.instances[0]!.onclose?.({ code: 1006, reason: "" });

    // 1st backoff (500ms): probe returns "network_error" -> must NOT log out, keeps retrying.
    await vi.advanceTimersByTimeAsync(500);
    expect(verifySession).toHaveBeenCalledTimes(1);
    expect(revoked).toHaveLength(0);
    expect(MockWebSocket.instances).toHaveLength(1);

    // 2nd backoff (1000ms): hub reachable again and returns 401 ("revoked") -> must sign out and halt.
    await vi.advanceTimersByTimeAsync(1000);
    expect(verifySession).toHaveBeenCalledTimes(2);
    expect(revoked).toHaveLength(1);
    expect(states[states.length - 1]).toBe("disconnected");

    // Advance 30 seconds: zero further probes or WS sockets (no infinite reconnect loop).
    await vi.advanceTimersByTimeAsync(30_000);
    expect(verifySession).toHaveBeenCalledTimes(2);
    expect(MockWebSocket.instances).toHaveLength(1);
  });

  it("immediately halts and notifies on explicit server close 4001 without probing", () => {
    MockWebSocket.instances = [];
    globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;

    const revoked: string[] = [];
    const verifySession = vi.fn(async (): Promise<SessionProbeResult> => "valid");

    const client = new UiWsClient({
      onStateChange: () => {},
      onFrame: () => {},
      onSessionRevoked: (reason) => revoked.push(reason),
      verifySession,
    });

    client.start("general");
    MockWebSocket.instances[0]!.onclose?.({ code: 4001, reason: "token rotated" });

    expect(revoked).toEqual(["token rotated"]);
    expect(verifySession).not.toHaveBeenCalled();
  });
});

describe("AdminUsersModal refresh on reopen (REQ-030 R5)", () => {
  const originalFetch = globalThis.fetch;

  afterEach(() => {
    globalThis.fetch = originalFetch;
    adminUsersModalOpen.value = false;
    me.value = null;
    document.body.innerHTML = "";
  });

  it("refreshes the Human account list every time the modal is reopened", async () => {
    let callCount = 0;
    globalThis.fetch = vi.fn(async () => {
      callCount += 1;
      const humans =
        callCount === 1
          ? [
              {
                human_id: "admin",
                display_name: "Admin",
                role: "admin",
                is_active: true,
                created_at: "2026-11-29T00:00:00Z",
                revoked_at: null,
              },
            ]
          : [
              {
                human_id: "admin",
                display_name: "Admin",
                role: "admin",
                is_active: true,
                created_at: "2026-11-29T00:00:00Z",
                revoked_at: null,
              },
              {
                human_id: "alice",
                display_name: "Alice",
                role: "member",
                is_active: true,
                created_at: "2026-11-29T01:00:00Z",
                revoked_at: null,
              },
            ];
      return new Response(JSON.stringify({ humans }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    }) as unknown as typeof fetch;

    me.value = { human_id: "admin", display_name: "Admin", role: "admin" };
    adminUsersModalOpen.value = false;

    const host = document.createElement("div");
    document.body.appendChild(host);
    render(h(AdminUsersModal, null), host);

    const flush = async () => {
      await Promise.resolve();
      await new Promise((r) => window.requestAnimationFrame(() => r(undefined)));
      await new Promise((r) => setTimeout(r, 20));
    };

    expect(callCount).toBe(0);
    expect(host.textContent).toBe("");

    // First open
    adminUsersModalOpen.value = true;
    await flush();
    expect(callCount).toBe(1);
    expect(host.textContent).toContain("admin");
    expect(host.textContent).not.toContain("alice");

    // Close
    adminUsersModalOpen.value = false;
    await flush();
    expect(host.textContent).toBe("");

    // Reopen -> MUST fetch fresh server state including "alice"
    adminUsersModalOpen.value = true;
    await flush();
    expect(callCount).toBe(2);
    expect(host.textContent).toContain("alice");

    render(null, host);
  });
});
