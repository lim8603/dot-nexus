// @vitest-environment jsdom
import { h, render } from "preact";
import { act } from "preact/test-utils";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ParallelAskThread } from "../../components/ParallelAsk";
import { WorkerRunsDrawer } from "../../components/WorkerRunsDrawer";
import { WorkersPanel } from "../../components/WorkersPanel";
import { Workspace } from "../../components/Workspace";
import { ApiClientError } from "../api";
import {
  DEFAULT_WORKER_RUN_FILTERS,
  applyLiveWorkerRunUpdate,
  formatRunDuration,
  formatRunStatusBadge,
  formatTokenCount,
  mergeWorkerRunsNewestFirst,
  reconcileWorkerRunsPage,
} from "../workerRuns";
import {
  activeRoomId,
  clearHighlightedMessage,
  clearRoomJumpFocusWindow,
  closeWorkerHistory,
  handleWsFrame,
  highlightedMessageId,
  jumpToRoomMessage,
  loadWorkerRunsAction,
  locks,
  me,
  openWorkerHistory,
  rooms,
  signInWithHumanToken,
  signOut,
  timelines,
  workerHistoryTargetId,
  workers,
} from "../../state/store";
import type {
  HumanIdentity,
  MessageDto,
  MessageListResponse,
  RoomSummary,
  WorkerRunDto,
  WorkerRunListResponse,
  WorkerSummary,
} from "../../types";

const ADMIN: HumanIdentity = {
  human_id: "admin",
  display_name: "Master Admin",
  role: "admin",
};

const GENERAL_ROOM: RoomSummary = {
  room_id: "general",
  name: "general",
  description: "Default room",
  leader_type: "none",
  leader_id: null,
  turn_budget: 6,
  auto_turn_count: 0,
  kill_switch: false,
  ambient_worker_count: 0, ambient_worker_ids: [],
};

const OPS_ROOM: RoomSummary = {
  room_id: "ops",
  name: "ops",
  description: "Operations",
  leader_type: "worker",
  leader_id: "alpha",
  turn_budget: 6,
  auto_turn_count: 1,
  kill_switch: false,
  ambient_worker_count: 0, ambient_worker_ids: [],
};

const ALPHA_WORKER: WorkerSummary = {
  worker_id: "alpha",
  display_name: "Alpha",
  mode: "daemon",
  adapter_kind: "claude_code",
  model_id: "claude-sonnet-4",
  supports_readonly_plan: true,
  status: "idle",
  active_generation: 2,
  context_pct: 32,
  context_metric_kind: "exact",
  host_name: "ws-01",
  skills: [],
};

const OFFLINE_WORKER: WorkerSummary = {
  worker_id: "beta-offline",
  display_name: "Beta",
  mode: "daemon",
  adapter_kind: "codex",
  model_id: "gpt-5-codex",
  supports_readonly_plan: true,
  status: "offline",
  active_generation: 1,
  context_pct: null,
  context_metric_kind: null,
  host_name: "ws-02",
  skills: [],
};

function makeRun(overrides: Partial<WorkerRunDto> = {}): WorkerRunDto {
  return {
    run_id: "run-001",
    worker_id: "alpha",
    generation: 2,
    room_id: "general",
    thread_id: null,
    trigger_message_id: "msg-src-1",
    trigger_message_seq_id: 10,
    result_message_id: "msg-res-1",
    result_message_seq_id: 11,
    trigger_kind: "mention",
    mission_phase: null,
    mission_task_id: null,
    mission_task_revision: null,
    mission_task_outcome: null,
    origin_actor_type: "human",
    suppressed_no_reply: false,
    status: "succeeded",
    adapter_kind: "claude_code",
    model_id: "claude-sonnet-4",
    prompt_preview: "@alpha inspect pipeline",
    started_at: "2026-12-09T09:00:00Z",
    finished_at: "2026-12-09T09:00:01.400Z",
    duration_ms: 1400,
    input_tokens: 1200,
    output_tokens: 340,
    error_message: null,
    created_at: "2026-12-09T09:00:00Z",
    ...overrides,
  };
}

function makeMessage(seq: number, roomId = "general", id = `msg-${seq}`): MessageDto {
  return {
    message_id: id,
    room_id: roomId,
    thread_id: null,
    seq_id: seq,
    sender_type: "human",
    sender_id: "admin",
    sender_display_name: "Master Admin",
    body_md: `Message #${seq}`,
    attachments: [],
    created_at: "2026-12-09T09:00:00Z",
  };
}

afterEach(async () => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  closeWorkerHistory();
  clearHighlightedMessage();
  await signOut(async () => ({ logged_out: true }));
});

it("isolates human moderator drafts across Workspace thread switches and submits the selected thread", async () => {
  const container = document.createElement("div");
  await signInWithHumanToken("test-thread-switch", async () => ADMIN);
  rooms.value = [GENERAL_ROOM];
  activeRoomId.value = "general";
  timelines.value = { general: {
    messages: [makeMessage(1, "general", "root-a"), makeMessage(2, "general", "root-b")],
    loaded: true, loading: false, loadingOlder: false, hasMore: false, oldestCursor: 1,
    lastRoomSeq: 2, stale: false, staleEpoch: 0, resyncCursor: null, resyncInProgress: false,
    resyncError: null, jumpFocusWindow: null,
  } };
  const thread = (id: string) => ({
    thread_id: id, room_id: "general", root_message_id: `root-${id}`, kind: "debate",
    status: "summarizing", created_by: "admin", moderator_type: "human", moderator_id: "admin",
    participants: [], current_round: 1, max_rounds: 3,
  });
  const fetchMock = vi.fn(async (url: RequestInfo | URL, init?: RequestInit) => {
    void init;
    const path = String(url);
    if (path.endsWith("/conclude")) return Response.json({});
    if (path.endsWith("/rooms/general/threads")) return Response.json({ threads: [thread("a"), thread("b")] });
    const id = path.endsWith("/threads/a") ? "a" : "b";
    return Response.json({ thread: thread(id), messages: [], debate_rounds: [] });
  });
  vi.stubGlobal("fetch", fetchMock);
  try {
    await act(async () => render(h(Workspace, {}), container));
    await vi.waitFor(() => expect(container.querySelectorAll(".thread-link")).toHaveLength(2));
    const links = container.querySelectorAll<HTMLButtonElement>(".thread-link");
    await act(async () => links[0].click());
    await vi.waitFor(() => expect(container.querySelectorAll(".debate-controls textarea")).toHaveLength(3));
    const write = async (index: number, value: string) => {
      const field = container.querySelectorAll<HTMLTextAreaElement>(".debate-controls textarea")[index];
      await act(async () => { field.value = value; field.dispatchEvent(new Event("input", { bubbles: true })); });
    };
    await write(0, "Draft for A");
    await write(2, "Conclusion A");
    await act(async () => links[1].click());
    await vi.waitFor(() => expect(container.querySelectorAll(".debate-controls textarea")).toHaveLength(3));
    expect(container.querySelectorAll<HTMLTextAreaElement>(".debate-controls textarea")[0].value).toBe("");
    expect(container.querySelectorAll<HTMLTextAreaElement>(".debate-controls textarea")[2].value).toBe("");
    await write(0, "Summary B");
    await write(2, "Conclusion B");
    const form = container.querySelector<HTMLFormElement>("form.debate-controls")!;
    await act(async () => { form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true })); });
    await vi.waitFor(() => expect(fetchMock.mock.calls.some(([url]) => String(url).endsWith("/threads/b/conclude"))).toBe(true));
    const call = fetchMock.mock.calls.find(([url]) => String(url).endsWith("/threads/b/conclude"))!;
    expect(JSON.parse(String(call[1]?.body))).toEqual({ summary_md: "Summary B", conclusion_md: "Conclusion B" });
    expect(fetchMock.mock.calls.some(([url]) => String(url).endsWith("/threads/a/conclude"))).toBe(false);
  } finally {
    render(null, container);
  }
});

describe("workerRuns pure helpers", () => {
  it("formats durations, token counts, and NO_REPLY status badges accurately", () => {
    expect(formatRunDuration(null)).toBe("—");
    expect(formatRunDuration(450)).toBe("450ms");
    expect(formatRunDuration(1400)).toBe("1.4s");
    expect(formatRunDuration(135_000)).toBe("2m 15s");
    expect(formatTokenCount(340)).toBe("340");
    expect(formatTokenCount(1250)).toBe("1.3k");
    expect(formatTokenCount(1_500_000)).toBe("1.5M");

    const silent = makeRun({
      trigger_kind: "ambient",
      status: "succeeded",
      suppressed_no_reply: true,
    });
    expect(formatRunStatusBadge(silent)).toEqual({
      label: "NO_REPLY",
      badgeClass: "badge-muted",
    });
  });

  it("merges newest-first and applies live worker_run.updated filter transitions", () => {
    const older = makeRun({ run_id: "run-a", created_at: "2026-12-09T08:00:00Z" });
    const newer = makeRun({
      run_id: "run-b",
      status: "running",
      created_at: "2026-12-09T09:00:00Z",
    });
    const merged = mergeWorkerRunsNewestFirst([older], [newer, older]);
    expect(merged.map((r) => r.run_id)).toEqual(["run-b", "run-a"]);

    // Live update for a different worker is ignored.
    const otherWorker = makeRun({ run_id: "run-other", worker_id: "beta" });
    expect(
      applyLiveWorkerRunUpdate(merged, otherWorker, "alpha", DEFAULT_WORKER_RUN_FILTERS).map(
        (r) => r.run_id,
      ),
    ).toEqual(["run-b", "run-a"]);

    // When filtering by `running`, a transition to `succeeded` removes the run from the list.
    const runningOnly = [newer];
    const completed = { ...newer, status: "succeeded" as const };
    expect(
      applyLiveWorkerRunUpdate(runningOnly, completed, "alpha", {
        status: "running",
        roomId: "",
        hideNoReply: false,
      }),
    ).toEqual([]);

    // When `hideNoReply` is active, a `NO_REPLY` completion is excluded.
    const silent = { ...newer, status: "succeeded" as const, suppressed_no_reply: true };
    expect(
      applyLiveWorkerRunUpdate(runningOnly, silent, "alpha", {
        status: "all",
        roomId: "",
        hideNoReply: true,
      }),
    ).toEqual([]);
  });
});

describe("loadWorkerRunsAction & jumpToRoomMessage store behavior", () => {
  it("forces sign-out on active 401 and ignores delayed 401 from an older auth generation", async () => {
    await signInWithHumanToken("dnx_h_admin_session1", async () => ADMIN);
    expect(me.value?.human_id).toBe("admin");

    let rejectOldSession!: (err: unknown) => void;
    const delayedOldPromise = loadWorkerRunsAction(
      "alpha",
      {},
      () =>
        new Promise<WorkerRunListResponse>((_resolve, reject) => {
          rejectOldSession = reject;
        }),
    );

    // Re-login rotates `authGeneration`.
    await signOut(async () => ({ logged_out: true }));
    await signInWithHumanToken("dnx_h_admin_session2", async () => ADMIN);
    expect(me.value?.human_id).toBe("admin");

    // Stale 401 from session 1 MUST NOT sign out session 2.
    rejectOldSession(new ApiClientError(401, "ERR_UNAUTHORIZED", "Expired"));
    expect(await delayedOldPromise).toBeNull();
    expect(me.value?.human_id).toBe("admin");

    // Active-session 401 MUST sign out immediately.
    const active401 = await loadWorkerRunsAction("alpha", {}, async () => {
      throw new ApiClientError(401, "ERR_UNAUTHORIZED", "Revoked");
    });
    expect(active401).toBeNull();
    expect(me.value).toBeNull();
  });

  it("reconciles delayed initial, refresh, and older-page REST responses against newer WS completions (REQ-083 R1)", async () => {
    const runningRun = makeRun({
      run_id: "run-race-1",
      status: "running",
      duration_ms: null,
      result_message_id: null,
      result_message_seq_id: null,
    });
    const succeededRun = makeRun({
      run_id: "run-race-1",
      status: "succeeded",
      duration_ms: 1500,
      result_message_id: "msg-done-1",
      result_message_seq_id: 42,
    });
    const olderRun = makeRun({
      run_id: "run-older-2",
      status: "succeeded",
      created_at: "2026-12-09T07:00:00Z",
    });

    // Pure helper checks: delayed REST replace/append never reverts newer WS state or re-adds filtered-out run.
    const overrides = new Map<string, WorkerRunDto>([["run-race-1", succeededRun]]);
    expect(
      reconcileWorkerRunsPage(
        [],
        [runningRun],
        overrides,
        "alpha",
        DEFAULT_WORKER_RUN_FILTERS,
        "replace",
      )[0].status,
    ).toBe("succeeded");
    expect(
      reconcileWorkerRunsPage(
        [],
        [runningRun],
        overrides,
        "alpha",
        { status: "running", roomId: "", hideNoReply: false },
        "replace",
      ),
    ).toEqual([]);
    expect(
      reconcileWorkerRunsPage(
        [succeededRun],
        [runningRun, olderRun],
        overrides,
        "alpha",
        DEFAULT_WORKER_RUN_FILTERS,
        "append",
      ).map((r) => `${r.run_id}:${r.status}`),
    ).toEqual(["run-race-1:succeeded", "run-older-2:succeeded"]);

    // End-to-end drawer component test for delayed first page, refresh, and older page.
    await signInWithHumanToken("dnx_h_admin_r1", async () => ADMIN);
    rooms.value = [GENERAL_ROOM];
    workers.value = [ALPHA_WORKER];

    let resolveFirst!: (res: Response) => void;
    let resolveRefresh!: (res: Response) => void;
    let resolveOlder!: (res: Response) => void;
    let callCount = 0;
    const fetchMock = vi.fn(() => {
      callCount += 1;
      if (callCount === 1) {
        return new Promise<Response>((resolve) => {
          resolveFirst = resolve;
        });
      }
      if (callCount === 2) {
        return new Promise<Response>((resolve) => {
          resolveRefresh = resolve;
        });
      }
      return new Promise<Response>((resolve) => {
        resolveOlder = resolve;
      });
    });
    vi.stubGlobal("fetch", fetchMock);

    const container = document.createElement("div");
    openWorkerHistory("alpha");
    await act(async () => {
      render(
        h(WorkerRunsDrawer, {
          onJumpToMessage: vi.fn(async () => {}),
          onOpenThread: vi.fn(async () => {}),
        }),
        container,
      );
    });

    // 1. While first page is in flight, WS delivers `Succeeded`.
    await act(async () => {
      handleWsFrame({ type: "worker_run.updated", payload: succeededRun }, false);
    });
    await act(async () => {
      resolveFirst(
        Response.json({
          runs: [runningRun],
          has_more: true,
          next_before_run_id: "run-race-1",
        } satisfies WorkerRunListResponse),
      );
    });
    await vi.waitFor(() => expect(container.textContent).toContain("Succeeded"));
    expect(container.textContent).not.toContain("Running\n");

    // 2. Filter to `running` (triggers call #2), deliver `Succeeded` before refresh resolves -> must stay empty!
    const statusSelect = container.querySelector("select") as HTMLSelectElement;
    await act(async () => {
      statusSelect.value = "running";
      statusSelect.dispatchEvent(new Event("change", { bubbles: true }));
    });
    await act(async () => {
      handleWsFrame({ type: "worker_run.updated", payload: succeededRun }, false);
    });
    await act(async () => {
      resolveRefresh(
        Response.json({
          runs: [runningRun],
          has_more: true,
          next_before_run_id: "run-race-1",
        } satisfies WorkerRunListResponse),
      );
    });
    await vi.waitFor(() =>
      expect(container.textContent).toContain("No runs match the current filters"),
    );

    // 3. Load older runs (call #3) while still on `running` filter; delayed older page containing
    //    `run-race-1: running` MUST NOT re-add it, while keeping server pagination cursor intact.
    const loadMoreBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Load older runs"),
    );
    expect(loadMoreBtn).toBeDefined();
    await act(async () => {
      loadMoreBtn!.click();
    });
    await act(async () => {
      resolveOlder(
        Response.json({
          runs: [runningRun],
          has_more: false,
          next_before_run_id: null,
        } satisfies WorkerRunListResponse),
      );
    });
    await vi.waitFor(() =>
      expect(container.textContent).toContain("No runs match the current filters"),
    );

    render(null, container);
  });

  it("jumps directly to messages older than 550 entries via detached archive window without corrupting latest cursors (REQ-083 R3)", async () => {
    await signInWithHumanToken("dnx_h_admin_jump_deep", async () => ADMIN);
    rooms.value = [GENERAL_ROOM, OPS_ROOM];
    activeRoomId.value = "general";

    const fetchPage = vi.fn(
      async (
        _roomId: string,
        opts: { beforeSeq?: number; afterSeq?: number; limit?: number },
      ): Promise<MessageListResponse> => {
        if (opts.beforeSeq === undefined && opts.afterSeq === undefined) {
          return {
            messages: [makeMessage(1151, "ops"), makeMessage(1200, "ops")],
            next_seq: 1151,
            has_more: true,
          };
        }
        if (opts.beforeSeq === 16) {
          return {
            messages: [makeMessage(10, "ops"), makeMessage(15, "ops", "msg-ancient-15")],
            next_seq: 10,
            has_more: true,
          };
        }
        if (opts.afterSeq === 15) {
          return {
            messages: [makeMessage(16, "ops"), makeMessage(25, "ops")],
            next_seq: 25,
            has_more: true,
          };
        }
        return { messages: [], next_seq: null, has_more: false };
      },
    );

    const res = await jumpToRoomMessage("ops", "msg-ancient-15", 15, fetchPage);
    expect(res).toEqual({ found: true });
    expect(activeRoomId.value).toBe("ops");
    expect(highlightedMessageId.value).toBe("msg-ancient-15");
    // Detached archive focus window holds the surrounding context while preserving latest timeline & oldestCursor.
    expect(timelines.value.ops.jumpFocusWindow?.targetMessageId).toBe("msg-ancient-15");
    expect(timelines.value.ops.jumpFocusWindow?.messages.map((m) => m.seq_id)).toEqual([
      10, 15, 16, 25,
    ]);
    expect(timelines.value.ops.oldestCursor).toBe(1151);
    expect(timelines.value.ops.messages.map((m) => m.seq_id)).toEqual([1151, 1200]);

    await clearRoomJumpFocusWindow("ops", fetchPage);
    expect(timelines.value.ops.jumpFocusWindow).toBeNull();
    expect(timelines.value.ops.messages.map((m) => m.seq_id)).toEqual([1151, 1200]);
  });

  it("keeps archive slice detached when initial latest-page load fails and retries latest on return (REQ-084 R1)", async () => {
    await signInWithHumanToken("dnx_h_admin_r1_unloaded", async () => ADMIN);
    rooms.value = [GENERAL_ROOM, OPS_ROOM];
    activeRoomId.value = "general";

    let initialAttempts = 0;
    const fetchPage = vi.fn(
      async (
        _roomId: string,
        opts: { beforeSeq?: number; afterSeq?: number; limit?: number },
      ): Promise<MessageListResponse> => {
        if (opts.beforeSeq === undefined && opts.afterSeq === undefined) {
          initialAttempts += 1;
          if (initialAttempts === 1) {
            throw new ApiClientError(503, "ERR_UNAVAILABLE", "Transient hub hiccup");
          }
          return {
            messages: [makeMessage(1151, "ops"), makeMessage(1200, "ops")],
            next_seq: 1151,
            has_more: true,
          };
        }
        if (opts.beforeSeq === 602) {
          return {
            messages: [makeMessage(577, "ops"), makeMessage(601, "ops", "msg-old-601")],
            next_seq: 577,
            has_more: true,
          };
        }
        if (opts.afterSeq === 601) {
          return {
            messages: [makeMessage(602, "ops"), makeMessage(626, "ops")],
            next_seq: 626,
            has_more: true,
          };
        }
        return { messages: [], next_seq: null, has_more: false };
      },
    );

    const res = await jumpToRoomMessage("ops", "msg-old-601", 601, fetchPage);
    expect(res).toEqual({ found: true });
    // Unloaded room MUST NOT absorb the historical slice into `messages` or advance `lastRoomSeq`.
    expect(timelines.value.ops.loaded).toBe(false);
    expect(timelines.value.ops.messages).toEqual([]);
    expect(timelines.value.ops.lastRoomSeq).toBe(0);
    expect(timelines.value.ops.oldestCursor).toBeNull();
    expect(timelines.value.ops.jumpFocusWindow?.targetMessageId).toBe("msg-old-601");
    expect(timelines.value.ops.jumpFocusWindow?.messages.map((m) => m.seq_id)).toEqual([
      577, 601, 602, 626,
    ]);

    // Returning to latest retries the unloaded room cleanly without mixing in 577..626.
    await clearRoomJumpFocusWindow("ops", fetchPage);
    expect(timelines.value.ops.jumpFocusWindow).toBeNull();
    expect(timelines.value.ops.loaded).toBe(true);
    expect(timelines.value.ops.oldestCursor).toBe(1151);
    expect(timelines.value.ops.messages.map((m) => m.seq_id)).toEqual([1151, 1200]);
  });

  it("does not auto-scroll archive window to bottom on incoming live messages after highlight clears (REQ-084 R2)", async () => {
    const container = document.createElement("div");
    await signInWithHumanToken("dnx_h_admin_r2_archive_scroll", async () => ADMIN);
    rooms.value = [GENERAL_ROOM];
    activeRoomId.value = "general";

    const scrollSpy = vi.fn();
    Object.defineProperty(HTMLElement.prototype, "scrollIntoView", {
      configurable: true,
      writable: true,
      value: scrollSpy,
    });

    timelines.value = {
      general: {
        messages: [makeMessage(1151, "general"), makeMessage(1200, "general")],
        loaded: true,
        loading: false,
        loadingOlder: false,
        hasMore: true,
        oldestCursor: 1151,
        lastRoomSeq: 1200,
        stale: false,
        staleEpoch: 0,
        resyncCursor: null,
        resyncInProgress: false,
        resyncError: null,
        jumpFocusWindow: {
          targetMessageId: "msg-arch-601",
          targetSeqId: 601,
          messages: [makeMessage(600, "general"), makeMessage(601, "general", "msg-arch-601")],
        },
      },
    };

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ threads: [] })),
    );

    await act(async () => {
      render(h(Workspace, {}), container);
    });
    // Highlight timer ends while user stays on the archive view.
    await act(async () => {
      clearHighlightedMessage();
    });
    scrollSpy.mockClear();

    // Live message arrives in the active room -> archive scroll position MUST NOT jump to bottom.
    await act(async () => {
      handleWsFrame(
        {
          type: "message.created",
          payload: makeMessage(1201, "general", "msg-live-1201"),
        },
        false,
      );
    });
    expect(scrollSpy).not.toHaveBeenCalled();
    expect(container.textContent).toContain("Viewing archived history around #601");

    // Clicking "Return to latest messages" closes the archive and scrolls once to the latest feed.
    const returnBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Return to latest messages"),
    );
    expect(returnBtn).toBeDefined();
    await act(async () => {
      returnBtn!.click();
    });
    await vi.waitFor(() => expect(timelines.value.general.jumpFocusWindow).toBeNull());
    expect(scrollSpy).toHaveBeenCalledTimes(1);

    render(null, container);
  });

  it("defers return-to-latest scroll on unloaded rooms until delayed retry fetch resolves once (REQ-085 R1)", async () => {
    const container = document.createElement("div");
    await signInWithHumanToken("dnx_h_admin_r1_delayed_return", async () => ADMIN);
    rooms.value = [GENERAL_ROOM];
    activeRoomId.value = "general";

    const scrollSpy = vi.fn();
    Object.defineProperty(HTMLElement.prototype, "scrollIntoView", {
      configurable: true,
      writable: true,
      value: scrollSpy,
    });

    timelines.value = {
      general: {
        messages: [],
        loaded: false,
        loading: false,
        loadingOlder: false,
        hasMore: false,
        oldestCursor: null,
        lastRoomSeq: 0,
        stale: false,
        staleEpoch: 0,
        resyncCursor: null,
        resyncInProgress: false,
        resyncError: null,
        jumpFocusWindow: {
          targetMessageId: "msg-arch-601",
          targetSeqId: 601,
          messages: [makeMessage(600, "general"), makeMessage(601, "general", "msg-arch-601")],
        },
      },
    };

    let resolveLatest!: (res: Response) => void;
    vi.stubGlobal(
      "fetch",
      vi.fn((input: RequestInfo | URL) => {
        const url = String(input);
        if (url.includes("/threads")) {
          return Promise.resolve(Response.json({ threads: [] }));
        }
        return new Promise<Response>((resolve) => {
          resolveLatest = resolve;
        });
      }),
    );

    await act(async () => {
      render(h(Workspace, {}), container);
    });
    scrollSpy.mockClear();

    const returnBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Return to latest messages"),
    );
    expect(returnBtn).toBeDefined();
    await act(async () => {
      returnBtn!.click();
    });

    // While delayed latest fetch is still pending, loading view MUST NOT scroll (0 calls).
    expect(timelines.value.general.jumpFocusWindow).toBeNull();
    expect(timelines.value.general.loaded).toBe(false);
    expect(scrollSpy).toHaveBeenCalledTimes(0);

    // Once delayed latest page resolves, Workspace scrolls to bottom exactly once.
    await act(async () => {
      resolveLatest(
        Response.json({
          messages: [makeMessage(1151, "general"), makeMessage(1200, "general")],
          next_seq: 1151,
          has_more: true,
        } satisfies MessageListResponse),
      );
    });
    await vi.waitFor(() => expect(timelines.value.general.loaded).toBe(true));
    expect(scrollSpy).toHaveBeenCalledTimes(1);

    render(null, container);
  });

  it("merges seamlessly into main timeline when jumping to a nearby older message in another room", async () => {
    await signInWithHumanToken("dnx_h_admin_jump", async () => ADMIN);
    rooms.value = [GENERAL_ROOM, OPS_ROOM];
    activeRoomId.value = "general";

    const fetchPage = vi.fn(
      async (
        _roomId: string,
        opts: { beforeSeq?: number; afterSeq?: number },
      ): Promise<MessageListResponse> => {
        if (opts.beforeSeq === undefined && opts.afterSeq === undefined) {
          return {
            messages: [makeMessage(51, "ops"), makeMessage(52, "ops")],
            next_seq: 51,
            has_more: true,
          };
        }
        if (opts.beforeSeq === 11) {
          return {
            messages: [makeMessage(10, "ops", "msg-target-10")],
            next_seq: null,
            has_more: false,
          };
        }
        if (opts.afterSeq === 10) {
          return {
            messages: [makeMessage(11, "ops"), makeMessage(51, "ops")],
            next_seq: 51,
            has_more: false,
          };
        }
        return { messages: [], next_seq: null, has_more: false };
      },
    );

    const res = await jumpToRoomMessage("ops", "msg-target-10", 10, fetchPage);
    expect(res).toEqual({ found: true });
    expect(activeRoomId.value).toBe("ops");
    expect(highlightedMessageId.value).toBe("msg-target-10");
    expect(timelines.value.ops.jumpFocusWindow).toBeNull();
    expect(timelines.value.ops.messages.map((m) => m.message_id)).toContain("msg-target-10");

    const missingRoom = await jumpToRoomMessage("deleted-room", "msg-x", 1, fetchPage);
    expect(missingRoom.found).toBe(false);
    expect(missingRoom.reason).toContain("deleted-room");
  });
});

describe("WorkerRunsDrawer, WorkersPanel & Mobile SCR-005 UI", () => {
  it("opens run history for online and offline workers, live-updates via WS, and triggers jumps", async () => {
    const container = document.createElement("div");
    await signInWithHumanToken("dnx_h_admin_drawer", async () => ADMIN);
    rooms.value = [GENERAL_ROOM, OPS_ROOM];
    workers.value = [ALPHA_WORKER, OFFLINE_WORKER];
    activeRoomId.value = "general";

    // WorkersPanel must render History button even for offline workers.
    await act(async () => {
      render(h(WorkersPanel, { onMentionInserted: undefined }), container);
    });
    const historyButtons = Array.from(container.querySelectorAll("button")).filter(
      (b) => b.textContent?.trim() === "History",
    );
    expect(historyButtons).toHaveLength(2);
    await act(async () => {
      historyButtons[0].click();
    });
    expect(workerHistoryTargetId.value).toBe("alpha");

    const runListPayload: WorkerRunListResponse = {
      runs: [
        makeRun({
          run_id: "run-live-1",
          status: "running",
          result_message_id: null,
          result_message_seq_id: null,
          duration_ms: null,
          input_tokens: null,
          output_tokens: null,
        }),
        makeRun({
          run_id: "run-thread-2",
          room_id: "ops",
          thread_id: "thr-42",
          trigger_kind: "parallel_ask",
          status: "failed",
          error_message: "Adapter timed out",
          created_at: "2026-12-09T08:00:00Z",
        }),
      ],
      has_more: false,
      next_before_run_id: null,
    };

    const fetchMock = vi.fn(async () => Response.json(runListPayload));
    vi.stubGlobal("fetch", fetchMock);

    const onJumpToMessage = vi.fn(async () => {});
    const onOpenThread = vi.fn(async () => {});

    const drawerContainer = document.createElement("div");
    openWorkerHistory("alpha");
    await act(async () => {
      render(
        h(WorkerRunsDrawer, {
          onJumpToMessage,
          onOpenThread,
        }),
        drawerContainer,
      );
    });

    await vi.waitFor(() =>
      expect(drawerContainer.textContent).toContain("@alpha inspect pipeline"),
    );
    expect(drawerContainer.textContent).toContain("Adapter timed out");
    expect(drawerContainer.textContent).toContain("claude_code / claude-sonnet-4");

    // Push a live `worker_run.updated` WS event completing `run-live-1`.
    await act(async () => {
      handleWsFrame(
        {
          type: "worker_run.updated",
          payload: makeRun({
            run_id: "run-live-1",
            status: "succeeded",
            duration_ms: 1400,
            input_tokens: 1200,
            output_tokens: 340,
            result_message_id: "msg-res-99",
            result_message_seq_id: 99,
          }),
        },
        false,
      );
    });

    await vi.waitFor(() =>
      expect(drawerContainer.textContent).toContain("Jump to Result (#99)"),
    );
    expect(drawerContainer.textContent).toContain("1.4s");
    expect(drawerContainer.textContent).toContain("1.2k in / 340 out");

    const jumpResultBtn = Array.from(drawerContainer.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Jump to Result (#99)"),
    );
    expect(jumpResultBtn).toBeDefined();
    await act(async () => {
      jumpResultBtn!.click();
    });
    expect(onJumpToMessage).toHaveBeenCalledWith("general", "msg-res-99", 99);

    const openThreadBtn = Array.from(drawerContainer.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Jump to Result (#11)"),
    );
    expect(openThreadBtn).toBeDefined();
    await act(async () => {
      openThreadBtn!.click();
    });
    expect(onOpenThread).toHaveBeenCalledWith("ops", "thr-42", {
      messageId: "msg-res-1",
      workerId: "alpha",
    });

    render(null, container);
    render(null, drawerContainer);
  });

  it("focuses the targeted worker result message inside multi-worker ParallelAskThread (REQ-083 R3)", async () => {
    const container = document.createElement("div");
    await signInWithHumanToken("dnx_h_admin_thread_focus", async () => ADMIN);

    const detail = {
      thread: {
        thread_id: "thr-multi",
        room_id: "ops",
        kind: "parallel_ask",
        status: "completed",
        created_by: "admin",
        blind_mode: true,
        root_message_id: "msg-root",
        participants: [
          { worker_id: "alpha", display_name: "Alpha", response_status: "responded", error_message: null },
          { worker_id: "beta", display_name: "Beta", response_status: "responded", error_message: null },
        ],
      },
      root_message: makeMessage(100, "ops", "msg-root"),
      messages: [
        {
          ...makeMessage(101, "ops", "msg-alpha-ans"),
          thread_id: "thr-multi",
          sender_type: "worker" as const,
          sender_id: "alpha",
          sender_display_name: "Alpha",
          body_md: "Alpha opinion",
        },
        {
          ...makeMessage(102, "ops", "msg-beta-ans"),
          thread_id: "thr-multi",
          sender_type: "worker" as const,
          sender_id: "beta",
          sender_display_name: "Beta",
          body_md: "Beta opinion",
        },
      ],
    };

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json(detail)),
    );

    await act(async () => {
      render(
        h(ParallelAskThread, {
          threadId: "thr-multi",
          focusMessageId: "msg-beta-ans",
          focusWorkerId: "beta",
          onClose: vi.fn(),
        }),
        container,
      );
    });

    await vi.waitFor(() => expect(container.textContent).toContain("Beta opinion"));
    const focusedCard = container.querySelector("#thread-worker-beta");
    const otherCard = container.querySelector("#thread-worker-alpha");
    const focusedMsg = container.querySelector("#thread-msg-msg-beta-ans");
    expect(focusedCard?.classList.contains("ask-answer-focused")).toBe(true);
    expect(otherCard?.classList.contains("ask-answer-focused")).toBe(false);
    expect(focusedMsg?.classList.contains("ask-answer-msg-focused")).toBe(true);

    render(null, container);
  });

  it("renders SCR-005 mobile bottom tabs with live counters and collapsible mobile header menu", async () => {
    const container = document.createElement("div");
    await signInWithHumanToken("dnx_h_admin_mobile", async () => ADMIN);
    rooms.value = [GENERAL_ROOM];
    workers.value = [ALPHA_WORKER, OFFLINE_WORKER];
    locks.value = [
      {
        resource_name: "docker",
        owner_worker_id: "alpha",
        lease_id: 7,
        reason: "build",
        acquired_at: "2026-12-09T09:00:00Z",
        expires_at: "2026-12-09T09:05:00Z",
      },
    ];
    activeRoomId.value = "general";

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => Response.json({ threads: [] })),
    );

    await act(async () => {
      render(h(Workspace, {}), container);
    });

    const tabs = Array.from(container.querySelectorAll('[role="tab"]')) as HTMLButtonElement[];
    expect(tabs).toHaveLength(3);
    expect(tabs[0].textContent).toContain("Rooms & Locks");
    expect(tabs[0].textContent).toContain("1");
    expect(tabs[1].textContent).toContain("#general");
    expect(tabs[1].getAttribute("aria-selected")).toBe("true");
    expect(tabs[2].textContent).toContain("Workers");
    expect(tabs[2].textContent).toContain("1");

    // Switching mobile tab activates the corresponding pane.
    await act(async () => {
      tabs[2].click();
    });
    expect(tabs[2].getAttribute("aria-selected")).toBe("true");
    expect(container.querySelector(".pane-right.mobile-active")).not.toBeNull();
    expect(container.querySelector(".pane-center.mobile-active")).toBeNull();

    // Mobile compact menu toggle reveals `.topbar-right-open`.
    const menuBtn = container.querySelector(".topbar-mobile-toggle") as HTMLButtonElement | null;
    expect(menuBtn).not.toBeNull();
    expect(container.querySelector(".topbar-right.topbar-right-open")).toBeNull();
    await act(async () => {
      menuBtn!.click();
    });
    expect(container.querySelector(".topbar-right.topbar-right-open")).not.toBeNull();

    render(null, container);
  });
});
