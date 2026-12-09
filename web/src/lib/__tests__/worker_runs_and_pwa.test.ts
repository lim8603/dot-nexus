// @vitest-environment jsdom
import { h, render } from "preact";
import { act } from "preact/test-utils";
import { afterEach, describe, expect, it, vi } from "vitest";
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
} from "../workerRuns";
import {
  activeRoomId,
  clearHighlightedMessage,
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
  ambient_worker_count: 0,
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
  ambient_worker_count: 0,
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

  it("backfills older timeline pages when jumping to an earlier message in another room", async () => {
    await signInWithHumanToken("dnx_h_admin_jump", async () => ADMIN);
    rooms.value = [GENERAL_ROOM, OPS_ROOM];
    activeRoomId.value = "general";

    const fetchPage = vi.fn(
      async (_roomId: string, opts: { beforeSeq?: number }): Promise<MessageListResponse> => {
        if (opts.beforeSeq === undefined) {
          return {
            messages: [makeMessage(51, "ops"), makeMessage(52, "ops")],
            next_seq: 51,
            has_more: true,
          };
        }
        if (opts.beforeSeq === 51) {
          return {
            messages: [makeMessage(10, "ops", "msg-target-10"), makeMessage(11, "ops")],
            next_seq: null,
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
      b.textContent?.includes("Open Thread"),
    );
    expect(openThreadBtn).toBeDefined();
    await act(async () => {
      openThreadBtn!.click();
    });
    expect(onOpenThread).toHaveBeenCalledWith("ops", "thr-42");

    render(null, container);
    render(null, drawerContainer);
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
