// @vitest-environment jsdom
import { h, render } from "preact";
import { act } from "preact/test-utils";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GuardrailBanners, GuardrailBar } from "../../components/GuardrailBar";
import { LocksPanel } from "../../components/LocksPanel";
import { ParallelAskOptions, ParallelAskThread } from "../../components/ParallelAsk";
import { useState } from "preact/hooks";
import { WorkersPanel } from "../../components/WorkersPanel";
import { ApiClientError } from "../api";
import {
  appendWorkerMentionToDraft,
  classifyRoomBudget,
  formatRemainingTtl,
  formatRoomLeader,
  getRoomKillSwitchFlags,
  isCurrentHumanLeader,
  parseHandoffSlashCommand,
  sortWaitersFifo,
  sortWorkersForDisplay,
} from "../guardrails";
import {
  actionNotice,
  activeRoomId,
  composers,
  endParallelAsk,
  forceReleaseLockAction,
  globalError,
  handleWsFrame,
  humansOnline,
  kickWorkerAction,
  killSwitch,
  loadActiveAdminHumans,
  loadRoomThreads,
  loadThread,
  locks,
  me,
  pendingControlAction,
  refreshLocks,
  removeLockWaiterAction,
  resumeKillSwitchAction,
  rooms,
  setRoomBudgetAction,
  setRoomLeaderAction,
  signInWithHumanToken,
  signOut,
  threadStreams,
  transferRoomLeaderAction,
  triggerKillSwitchAction,
  triggerWorkerHandoffAction,
  waiters,
  workerHandoffStates,
  workers,
} from "../../state/store";
import type {
  DebateOptions,
  HumanIdentity,
  LockWaiterDto,
  ResourceLockDto,
  RoomSummary,
  WorkerSummary,
} from "../../types";

it("keeps zero distinct from an empty debate input and warns about an offline moderator", async () => {
  const container = document.createElement("div");
  const previousWorkers = workers.value;
  workers.value = [sampleWorker({ worker_id: "offline-chair", status: "offline" })];
  function Form() {
    const [debate, setDebate] = useState<DebateOptions>({ moderator_type: "human", max_rounds: 3, time_limit_sec: 300 });
    return h(ParallelAskOptions, { debate, setDebate, selectedWorkers: undefined, setSelectedWorkers: vi.fn(), blind: false, setBlind: vi.fn(), disabled: false, targetCount: 2 });
  }
  try {
    await act(async () => render(h(Form, {}), container));
    const input = container.querySelector<HTMLInputElement>('input[type="number"]')!;
    await act(async () => { input.value = "0"; input.dispatchEvent(new Event("input", { bubbles: true })); });
    expect(input.value).toBe("0");
    expect(input.getAttribute("aria-invalid")).toBe("true");
    expect(container.querySelector('[role="alert"]')?.textContent).toContain("rounds 1–20");
    await act(async () => { input.value = ""; input.dispatchEvent(new Event("input", { bubbles: true })); });
    expect(input.value).toBe("");
    expect(input.getAttribute("aria-invalid")).toBe("true");
    const select = container.querySelector("select")!;
    await act(async () => { select.value = "offline-chair"; select.dispatchEvent(new Event("change", { bubbles: true })); });
    expect(container.textContent).toContain("selected moderator is offline");
  } finally {
    render(null, container);
    workers.value = previousWorkers;
  }
});

it("shows a debate log and pins the hub fallback when the moderator fails", async () => {
  const container = document.createElement("div");
  const detail = {
    thread: { thread_id: "debate", room_id: "general", kind: "debate", status: "executing",
      created_by: "admin", moderator_id: "chair", moderator_type: "worker", participants: [],
      current_round: 2, max_rounds: 3, conclusion_message_id: "", conclusion_fallback: false },
    debate_rounds: [["first"], ["second"]],
    messages: [
      { message_id: "first", sender_display_name: "Alpha", sender_id: "alpha", sender_type: "worker", body_md: "Check costs" },
      { message_id: "second", sender_display_name: "Beta", sender_id: "beta", sender_type: "worker", body_md: "Check timing" },
      { message_id: "raw", sender_display_name: "Chair", sender_id: "chair", sender_type: "worker", body_md: "Raw moderator response" },
    ],
  };
  vi.stubGlobal("fetch", vi.fn(async () => Response.json(detail)));
  me.value = ADMIN;
  try {
    await act(async () => render(h(ParallelAskThread, { threadId: "debate", onClose: vi.fn() }), container));
    await vi.waitFor(() => expect(container.textContent).toContain("Round 2/3"));
    expect(container.textContent).toContain("End rounds");
    detail.thread.status = "completed";
    detail.thread.conclusion_message_id = "pin";
    detail.thread.conclusion_fallback = true;
    detail.messages.push({ message_id: "pin", sender_display_name: "Hub", sender_id: "hub", sender_type: "system", body_md: "Moderator offline" });
    await act(async () => handleWsFrame({ type: "thread.updated", payload: detail.thread }, false));
    await vi.waitFor(() => expect(container.textContent).toContain("Hub fallback"));
    expect(container.querySelector("article")?.textContent).toContain("Moderator offline");
    expect(container.querySelectorAll("#thread-msg-pin")).toHaveLength(1);
    expect(detail.debate_rounds.flat()).not.toContain("pin");
    expect(container.textContent).toContain("Check costs");
    expect(container.textContent).not.toContain("Raw moderator response");
    expect(container.querySelectorAll("details")).toHaveLength(2);
    const rounds = container.querySelectorAll("details");
    expect(rounds[0].textContent).toContain("Check costs");
    expect(rounds[0].textContent).not.toContain("Check timing");
    expect(rounds[1].textContent).toContain("Check timing");
    expect(rounds[1].textContent).not.toContain("Check costs");
    expect(container.textContent).not.toContain("End rounds");
  } finally {
    render(null, container);
    vi.unstubAllGlobals();
  }
});

it("shows live Parallel Ask replies and refreshes progress after a worker settles", async () => {
  const container = document.createElement("div");
  const detail = {
    thread: {
      thread_id: "thread", room_id: "general", kind: "parallel_ask", status: "open",
      created_by: "admin", blind_mode: true, root_message_id: "question",
      participants: [
        { worker_id: "alpha", display_name: "Alpha", response_status: "pending", error_message: null },
        { worker_id: "beta", display_name: "Beta", response_status: "failed", error_message: "Offline" },
      ],
    },
    root_message: { body_md: "Compare these options" },
    messages: [],
  };
  const fetchThread = vi.fn(async () => Response.json(detail));
  vi.stubGlobal("fetch", fetchThread);
  me.value = ADMIN;
  try {
    await act(async () => render(h(ParallelAskThread, { threadId: "thread", onClose: vi.fn() }), container));
    await vi.waitFor(() => expect(container.textContent).toContain("1/2 settled"));
    expect(container.textContent).toContain("Offline");
    await act(async () => handleWsFrame({
      type: "message.stream_delta",
      payload: { run_id: "run", thread_id: "thread", worker_id: "alpha", delta: "Live answer" },
    }, false));
    expect(container.textContent).toContain("Live answer");
    detail.thread.status = "completed";
    detail.thread.participants[0].response_status = "responded";
    await act(async () => handleWsFrame({
      type: "worker_run.updated",
      payload: { run_id: "run", thread_id: "thread", trigger_kind: "parallel_ask", status: "succeeded" },
    }, false));
    await vi.waitFor(() => expect(container.textContent).toContain("2/2 settled"));
    expect(container.textContent).not.toContain("Live answer");
    expect(fetchThread).toHaveBeenCalledTimes(2);
  } finally {
    render(null, container);
    threadStreams.value = {};
    vi.unstubAllGlobals();
  }
});

it("signs out on expired Parallel Ask requests and ignores a stale unauthorized response", async () => {
  const signal = new AbortController().signal;
  const unauthorized = () => new Response(null, { status: 401 });
  const fetchThread = vi.fn(async (..._args: Parameters<typeof fetch>) => unauthorized());
  vi.stubGlobal("fetch", fetchThread);
  try {
    const requests = [
      () => loadRoomThreads("general", signal),
      () => loadThread("thread", signal),
      () => endParallelAsk("thread", signal),
    ];
    for (const request of requests) {
      me.value = ADMIN;
      await request();
      expect(me.value).toBeNull();
    }
    expect(fetchThread.mock.calls.map(([path, options]) => [path, options?.method ?? "GET"])).toEqual([
      ["/api/v1/rooms/general/threads", "GET"],
      ["/api/v1/threads/thread", "GET"],
      ["/api/v1/threads/thread/conclude", "POST"],
    ]);

    let reply!: (response: Response) => void;
    fetchThread.mockImplementationOnce(() => new Promise((resolve) => { reply = resolve; }));
    me.value = ADMIN;
    const previous = loadThread("thread", signal);
    await signOut(async () => ({ logged_out: true }));
    me.value = ALICE;
    reply(unauthorized());
    expect(await previous).toBeNull();
    expect(me.value).toEqual(ALICE);
  } finally {
    vi.unstubAllGlobals();
  }
});

function sampleRoom(overrides: Partial<RoomSummary> = {}): RoomSummary {
  return {
    room_id: "general",
    name: "general",
    description: "Main room",
    leader_type: "none",
    leader_id: null,
    turn_budget: 6,
    auto_turn_count: 0,
    kill_switch: false,
    ambient_worker_count: 0, ambient_worker_ids: [],
    ...overrides,
  };
}

function sampleWorker(overrides: Partial<WorkerSummary> = {}): WorkerSummary {
  return {
    worker_id: "w-claude",
    display_name: "Claude",
    mode: "daemon",
    adapter_kind: "claude_code",
    model_id: "claude-sonnet-4-6",
    supports_readonly_plan: true,
    status: "idle",
    active_generation: 1,
    context_pct: 42,
    context_metric_kind: "exact",
    host_name: "dev-win",
    skills: ["rust-arch"],
    ...overrides,
  };
}

function sampleLock(overrides: Partial<ResourceLockDto> = {}): ResourceLockDto {
  return {
    resource_name: "docker",
    owner_worker_id: "w-codex",
    lease_id: 3,
    reason: "integration test build",
    acquired_at: "2026-12-04T09:00:00Z",
    expires_at: "2026-12-04T09:05:00Z",
    ...overrides,
  };
}

function sampleWaiter(overrides: Partial<LockWaiterDto> = {}): LockWaiterDto {
  return {
    resource_name: "docker",
    seq: 1,
    worker_id: "w-gemini",
    expires_at: "2026-12-04T09:10:00Z",
    ...overrides,
  };
}

const ADMIN: HumanIdentity = { human_id: "admin", display_name: "Admin", role: "admin" };
const ALICE: HumanIdentity = { human_id: "alice", display_name: "Alice", role: "member" };

function flushMicrotasks(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

afterEach(async () => {
  await signOut(async () => ({ logged_out: true }));
  vi.restoreAllMocks();
});

describe("Guardrail & coordination pure helpers (TASK-008)", () => {
  it("formats lock TTL countdowns accurately across normal, urgent, hour, and expired states", () => {
    const base = Date.parse("2026-12-04T09:00:00Z");
    expect(formatRemainingTtl("2026-12-04T09:04:15Z", base)).toEqual({
      label: "04:15",
      remainingSec: 255,
      urgent: false,
      expired: false,
    });
    expect(formatRemainingTtl("2026-12-04T09:00:25Z", base)).toEqual({
      label: "00:25",
      remainingSec: 25,
      urgent: true,
      expired: false,
    });
    expect(formatRemainingTtl("2026-12-04T10:05:09Z", base)).toEqual({
      label: "1:05:09",
      remainingSec: 3909,
      urgent: false,
      expired: false,
    });
    expect(formatRemainingTtl("2026-12-04T08:59:55Z", base)).toEqual({
      label: "00:00",
      remainingSec: 0,
      urgent: true,
      expired: true,
    });
    expect(formatRemainingTtl("not-a-date", base).label).toBe("--:--");
  });

  it("sorts FIFO waiters by ascending seq, classifies room budgets/leaders/kill-switch, and sorts workers", () => {
    const sorted = sortWaitersFifo(
      [
        sampleWaiter({ resource_name: "docker", seq: 7, worker_id: "w-c" }),
        sampleWaiter({ resource_name: "gpu", seq: 1, worker_id: "w-x" }),
        sampleWaiter({ resource_name: "docker", seq: 2, worker_id: "w-b" }),
      ],
      "docker",
    );
    expect(sorted.map((w) => w.worker_id)).toEqual(["w-b", "w-c"]);

    const rAlice = sampleRoom({ leader_type: "human", leader_id: "alice" });
    expect(isCurrentHumanLeader(rAlice, ALICE)).toBe(true);
    expect(isCurrentHumanLeader(rAlice, ADMIN)).toBe(false);
    expect(formatRoomLeader(rAlice)).toBe("alice");
    expect(formatRoomLeader(sampleRoom({ leader_type: "worker", leader_id: "w-1" }))).toBe(
      "@w-1",
    );
    expect(formatRoomLeader(sampleRoom())).toBe("Unassigned");

    expect(classifyRoomBudget(sampleRoom({ turn_budget: 6, auto_turn_count: 5 }))).toBe("normal");
    expect(classifyRoomBudget(sampleRoom({ turn_budget: 6, auto_turn_count: 6 }))).toBe("reached");
    expect(classifyRoomBudget(sampleRoom({ turn_budget: 0, auto_turn_count: 0 }))).toBe(
      "disabled",
    );

    expect(
      getRoomKillSwitchFlags({ global: true, rooms: ["general"] }, sampleRoom()),
    ).toEqual({
      globalActive: true,
      roomActive: true,
      anyActive: true,
    });

    const orderedWorkers = sortWorkersForDisplay([
      sampleWorker({ worker_id: "w-off", status: "offline" }),
      sampleWorker({ worker_id: "w-idle-b", status: "idle" }),
      sampleWorker({ worker_id: "w-busy", status: "busy" }),
      sampleWorker({ worker_id: "w-idle-a", status: "idle" }),
    ]);
    expect(orderedWorkers.map((w) => w.worker_id)).toEqual([
      "w-busy",
      "w-idle-a",
      "w-idle-b",
      "w-off",
    ]);

    expect(appendWorkerMentionToDraft("", "w-1")).toBe("@w-1 ");
    expect(appendWorkerMentionToDraft("Check logs", "w-1")).toBe("Check logs @w-1 ");
    expect(appendWorkerMentionToDraft("Check logs ", "w-1")).toBe("Check logs @w-1 ");
  });
});

describe("Coordination store actions, WS sync, and race guards (TASK-008)", () => {
  it("enforces bidirectional Kill Switch server revision ordering across REST, delayed WS frames, and delayed room.updated (REQ-044 R2)", async () => {
    me.value = ADMIN;
    rooms.value = [sampleRoom({ room_id: "general", name: "general", kill_switch: false })];
    activeRoomId.value = "general";

    // Initial snapshot establishes revision 1 (`global=false`).
    handleWsFrame(
      {
        type: "snapshot.init",
        payload: {
          me: ADMIN,
          humans_online: [],
          rooms: [sampleRoom({ room_id: "general", name: "general", kill_switch: false })],
          workers: [],
          locks: [],
          waiters: [],
          kill_switch: { global: false, rooms: [], revision: 1 },
        },
      },
      false,
    );
    expect(killSwitch.value).toEqual({ global: false, rooms: [], revision: 1 });

    // Direction A (REQ-044 R2): REST `Kill All` commits rev=4 and returns BEFORE delayed earlier WS
    // frames (rev=2 kill, rev=3 resume) arrive on the socket.
    const killResp = await triggerKillSwitchAction({ scope: "global" }, async () => ({
      state: { global: true, rooms: [], revision: 4 },
      cancelled_runs: 1,
      cancelled_threads: 0,
    }));
    expect(killResp?.state.revision).toBe(4);
    expect(killSwitch.value).toEqual({ global: true, rooms: [], revision: 4 });

    // Delayed earlier WS frames (rev=2, rev=3 `global=false`) MUST be discarded.
    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: true, rooms: [], revision: 2 } },
      false,
    );
    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: false, rooms: [], revision: 3 } },
      false,
    );
    expect(killSwitch.value).toEqual({ global: true, rooms: [], revision: 4 });

    // Room Kill Switch commits rev=5 (`rooms: ["general"]`), followed by a delayed `room.updated`
    // carrying stale `kill_switch: false` -> authoritative rev=5 room state MUST be preserved.
    await triggerKillSwitchAction({ scope: "room", room_id: "general" }, async () => ({
      state: { global: true, rooms: ["general"], revision: 5 },
      cancelled_runs: 0,
      cancelled_threads: 0,
    }));
    expect(killSwitch.value).toEqual({ global: true, rooms: ["general"], revision: 5 });
    expect(rooms.value[0]?.kill_switch).toBe(true);

    handleWsFrame(
      {
        type: "room.updated",
        payload: sampleRoom({ room_id: "general", name: "general", kill_switch: false }),
      },
      false,
    );
    expect(rooms.value[0]?.kill_switch).toBe(true);

    // Direction B (reverse race): delayed REST rev=6 resolves AFTER fresher WS rev=7 arrived.
    let resolveDelayedRest!: (val: {
      state: { global: boolean; rooms: string[]; revision: number };
      cancelled_runs: number;
      cancelled_threads: number;
    }) => void;
    const delayedRestPromise = triggerKillSwitchAction(
      { scope: "room", room_id: "general" },
      () =>
        new Promise((resolve) => {
          resolveDelayedRest = resolve;
        }),
    );

    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: true, rooms: ["general"], revision: 6 } },
      false,
    );
    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: false, rooms: [], revision: 7 } },
      false,
    );
    expect(killSwitch.value).toEqual({ global: false, rooms: [], revision: 7 });
    expect(rooms.value[0]?.kill_switch).toBe(false);

    resolveDelayedRest({
      state: { global: true, rooms: ["general"], revision: 6 },
      cancelled_runs: 1,
      cancelled_threads: 0,
    });
    await delayedRestPromise;

    expect(killSwitch.value).toEqual({ global: false, rooms: [], revision: 7 });
    expect(rooms.value[0]?.kill_switch).toBe(false);
    expect(pendingControlAction.value).toBeNull();
  });

  it("discards late manual GET /locks responses that resolve after force-release or a newer GET /locks (REQ-044 R1)", async () => {
    me.value = ADMIN;
    locks.value = [sampleLock({ resource_name: "docker", owner_worker_id: "w-owner-a", lease_id: 3 })];
    waiters.value = [sampleWaiter({ resource_name: "docker", seq: 1, worker_id: "w-waiter-b" })];

    // 1. Start manual Refresh A (reads stale owner A + waiter B, delayed in network).
    let resolveManualA!: (v: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] }) => void;
    const manualRefreshA = refreshLocks(
      () =>
        new Promise((resolve) => {
          resolveManualA = resolve;
        }),
    );

    // 2. While Refresh A is in flight (WS disconnected), execute Force Release + post-release Refresh B.
    let resolveRefreshB!: (v: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] }) => void;
    const forceReleasePromise = forceReleaseLockAction(
      "docker",
      async () => ({
        released: true,
        promoted_worker_id: "w-waiter-b",
        promoted_lease_id: 4,
      }),
      () =>
        new Promise((resolve) => {
          resolveRefreshB = resolve;
        }),
    );
    await flushMicrotasks();

    // Refresh B completes FIRST with promoted owner B (lease #4, empty queue).
    resolveRefreshB({
      locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-waiter-b", lease_id: 4 })],
      waiters: [],
    });
    await forceReleasePromise;
    expect(locks.value[0]?.owner_worker_id).toBe("w-waiter-b");
    expect(locks.value[0]?.lease_id).toBe(4);
    expect(waiters.value).toEqual([]);

    // 3. Delayed manual Refresh A resolves LATE with old owner A (lease #3) + waiter B -> MUST be discarded!
    resolveManualA({
      locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-owner-a", lease_id: 3 })],
      waiters: [sampleWaiter({ resource_name: "docker", seq: 1, worker_id: "w-waiter-b" })],
    });
    await manualRefreshA;
    expect(locks.value[0]?.owner_worker_id).toBe("w-waiter-b");
    expect(locks.value[0]?.lease_id).toBe(4);
    expect(waiters.value).toEqual([]);

    // 4. Two overlapping manual refreshes completing in reverse order keep only the newer request.
    let resolveOld!: (v: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] }) => void;
    let resolveNew!: (v: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] }) => void;
    const reqOld = refreshLocks(
      () =>
        new Promise((resolve) => {
          resolveOld = resolve;
        }),
    );
    const reqNew = refreshLocks(
      () =>
        new Promise((resolve) => {
          resolveNew = resolve;
        }),
    );
    resolveNew({
      locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-newer", lease_id: 9 })],
      waiters: [],
    });
    await reqNew;
    resolveOld({
      locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-older", lease_id: 2 })],
      waiters: [],
    });
    await reqOld;
    expect(locks.value[0]?.owner_worker_id).toBe("w-newer");
    expect(locks.value[0]?.lease_id).toBe(9);
  });

  it("forces sign-out on 401 from auxiliary lock refreshes and admin human listing, while ignoring stale 401s from ended sessions (REQ-044 R3)", async () => {
    // 1. Secondary GET /locks returns 401 after force-release -> immediate sign-out.
    me.value = ADMIN;
    locks.value = [sampleLock()];
    await forceReleaseLockAction(
      "docker",
      async () => ({ released: true, promoted_worker_id: null, promoted_lease_id: null }),
      async () => {
        throw new ApiClientError(401, "ERR_UNAUTHORIZED", "Session revoked");
      },
    );
    expect(me.value).toBeNull();
    expect(locks.value).toEqual([]);

    // 2. Secondary GET /locks returns 401 after waiter removal -> immediate sign-out.
    me.value = ADMIN;
    waiters.value = [sampleWaiter()];
    await removeLockWaiterAction(
      "docker",
      "w-gemini",
      async () => ({ cancelled: true }),
      async () => {
        throw new ApiClientError(401, "ERR_UNAUTHORIZED", "Session expired");
      },
    );
    expect(me.value).toBeNull();
    expect(waiters.value).toEqual([]);

    // 3. Auxiliary `loadActiveAdminHumans` returns 401 -> immediate sign-out; non-401 falls back cleanly.
    me.value = ADMIN;
    const fallback = await loadActiveAdminHumans(async () => {
      throw new ApiClientError(503, "ERR_UNAVAILABLE", "Transient");
    });
    expect(fallback).toBeNull();
    expect(me.value).toEqual(ADMIN);
    expect(globalError.value).toBeNull();

    const expired = await loadActiveAdminHumans(async () => {
      throw new ApiClientError(401, "ERR_UNAUTHORIZED", "Expired");
    });
    expect(expired).toBeNull();
    expect(me.value).toBeNull();

    // 4. Stale 401 from an ended session MUST NOT terminate a newly signed-in session.
    me.value = ADMIN;
    let rejectStaleHumans!: (err: unknown) => void;
    let rejectStaleLocks!: (err: unknown) => void;
    const staleHumansPromise = loadActiveAdminHumans(
      () =>
        new Promise((_resolve, reject) => {
          rejectStaleHumans = reject;
        }),
    );
    const staleForcePromise = forceReleaseLockAction(
      "docker",
      async () => ({ released: true, promoted_worker_id: null, promoted_lease_id: null }),
      () =>
        new Promise((_resolve, reject) => {
          rejectStaleLocks = reject;
        }),
    );
    await flushMicrotasks();

    // End session 1 and sign in fresh session 2.
    await signOut(async () => ({ logged_out: true }));
    const ADMIN2: HumanIdentity = { human_id: "admin2", display_name: "Admin 2", role: "admin" };
    await signInWithHumanToken("dnx_h_admin2_fresh", async () => ADMIN2);
    expect(me.value).toEqual(ADMIN2);

    // Late 401s from session 1 settle -> session 2 MUST stay active!
    rejectStaleHumans(new ApiClientError(401, "ERR_UNAUTHORIZED", "Old session revoked"));
    rejectStaleLocks(new ApiClientError(401, "ERR_UNAUTHORIZED", "Old session revoked"));
    await Promise.all([staleHumansPromise, staleForcePromise]);
    expect(me.value).toEqual(ADMIN2);
  });

  it("blocks Member from Admin mutations and prevents stale lock GET from clobbering newer lock.updated WS frames", async () => {
    me.value = ALICE;
    const spyForce = vi.fn();
    expect(await forceReleaseLockAction("docker", spyForce)).toBeNull();
    expect(await removeLockWaiterAction("docker", "w-1", spyForce)).toBe(false);
    expect(await setRoomLeaderAction("general", { leader_type: "none", leader_id: null }, spyForce)).toBeNull();
    expect(await setRoomBudgetAction("general", 10, spyForce)).toBeNull();
    expect(await triggerKillSwitchAction({ scope: "global" }, spyForce)).toBeNull();
    expect(await resumeKillSwitchAction({ scope: "global" }, spyForce)).toBeNull();
    expect(await kickWorkerAction("w-1", spyForce)).toBeNull();
    expect(spyForce).not.toHaveBeenCalled();

    // Switch to Admin and test `forceReleaseLockAction` with concurrent WS `lock.updated`.
    me.value = ADMIN;
    locks.value = [sampleLock({ resource_name: "docker", lease_id: 3 })];
    waiters.value = [sampleWaiter({ resource_name: "docker", worker_id: "w-gemini" })];

    let resolveGetLocks!: (v: { locks: ResourceLockDto[]; waiters: LockWaiterDto[] }) => void;
    const releasePromise = forceReleaseLockAction(
      "docker",
      async () => ({
        released: true,
        promoted_worker_id: "w-gemini",
        promoted_lease_id: 4,
      }),
      () =>
        new Promise((resolve) => {
          resolveGetLocks = resolve;
        }),
    );

    await flushMicrotasks();

    // Newer WS `lock.updated` arrives while secondary `GET /api/v1/locks` is in flight.
    handleWsFrame(
      {
        type: "lock.updated",
        payload: {
          locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-newest", lease_id: 5 })],
          waiters: [],
        },
      },
      false,
    );

    // Older GET resolves with lease #4 -> must NOT overwrite fresher lease #5 from WS.
    resolveGetLocks({
      locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-gemini", lease_id: 4 })],
      waiters: [],
    });
    const res = await releasePromise;
    expect(res?.promoted_worker_id).toBe("w-gemini");
    expect(locks.value[0]?.lease_id).toBe(5);
    expect(locks.value[0]?.owner_worker_id).toBe("w-newest");
    expect(actionNotice.value).toContain("promoted @w-gemini");
  });

  it("handles 401 on control action by forcing sign-out cleanly and updates worker/leader on success", async () => {
    me.value = ADMIN;
    rooms.value = [sampleRoom()];
    workers.value = [sampleWorker({ worker_id: "w-1", status: "idle" })];

    const updated = await setRoomBudgetAction("general", 12, async () =>
      sampleRoom({ turn_budget: 12 }),
    );
    expect(updated?.turn_budget).toBe(12);
    expect(rooms.value[0]?.turn_budget).toBe(12);

    const kicked = await kickWorkerAction("w-1", async () => ({
      worker_id: "w-1",
      conn_epoch: 2,
      kicked: true,
    }));
    expect(kicked?.kicked).toBe(true);
    expect(workers.value[0]?.status).toBe("offline");

    // 401 during leader update signs the user out immediately.
    const failed = await transferRoomLeaderAction(
      "general",
      { target_type: "worker", target_id: "w-1" },
      async () => {
        throw new ApiClientError(401, "ERR_UNAUTHORIZED", "Session expired");
      },
    );
    expect(failed).toBeNull();
    expect(me.value).toBeNull();
  });
});

describe("TASK-008 UI panels jsdom rendering & RBAC enforcement", () => {
  it("renders LocksPanel with live FIFO queue, hides Admin controls from Member, and updates live on lock.updated", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ALICE;
      locks.value = [
        sampleLock({
          resource_name: "docker",
          owner_worker_id: "w-codex",
          lease_id: 3,
          expires_at: new Date(Date.now() + 120_000).toISOString(),
        }),
      ];
      waiters.value = [
        sampleWaiter({
          resource_name: "docker",
          seq: 2,
          worker_id: "w-second",
          expires_at: new Date(Date.now() + 300_000).toISOString(),
        }),
        sampleWaiter({
          resource_name: "docker",
          seq: 1,
          worker_id: "w-first",
          expires_at: new Date(Date.now() + 300_000).toISOString(),
        }),
      ];

      render(h(LocksPanel, {}), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("docker");
      expect(container.textContent).toContain("lease #3");
      expect(container.textContent).toContain("@w-codex");
      expect(container.textContent).toContain("#1 @w-first");
      expect(container.textContent).toContain("#2 @w-second");
      // Member MUST NOT see Admin force-release or waiter removal buttons.
      expect(container.textContent).not.toContain("Force Release");
      expect(container.querySelector('button[aria-label*="Remove @w-first"]')).toBeNull();

      // Switch to Admin -> both [Force Release] and waiter [×] appear.
      me.value = ADMIN;
      render(h(LocksPanel, {}), container);
      await flushMicrotasks();
      expect(container.textContent).toContain("Force Release");
      expect(container.querySelector('button[aria-label*="Remove @w-first"]')).not.toBeNull();

      // Live WS `lock.updated` clears locks immediately.
      handleWsFrame({ type: "lock.updated", payload: { locks: [], waiters: [] } }, false);
      render(h(LocksPanel, {}), container);
      await flushMicrotasks();
      expect(container.textContent).toContain("No active resource locks.");
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("enforces RBAC on GuardrailBar & GuardrailBanners across Member, Leader-Member, and Admin", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      rooms.value = [
        sampleRoom({
          room_id: "general",
          name: "general",
          leader_type: "worker",
          leader_id: "w-claude",
          turn_budget: 6,
          auto_turn_count: 6,
        }),
      ];
      activeRoomId.value = "general";
      workers.value = [sampleWorker({ worker_id: "w-claude" })];
      killSwitch.value = { global: false, rooms: [] };

      // 1. Non-leader Member: read-only Leader & Budget badges, NO Kill Switch buttons, sees budget banner.
      me.value = ALICE;
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Leader: @w-claude");
      expect(container.textContent).toContain("Turns: 6/6");
      expect(container.textContent).toContain("Autonomous turn budget reached (6/6)");
      expect(container.textContent).not.toContain("Stop Room");
      expect(container.textContent).not.toContain("Kill All");
      expect(container.textContent).not.toContain("(Transfer)");

      // 2. Member who IS current leader: sees Transfer button, still NO Kill Switch or Budget edit.
      rooms.value = [
        sampleRoom({
          room_id: "general",
          name: "general",
          leader_type: "human",
          leader_id: "alice",
        }),
      ];
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Leader: alice (Transfer)");
      expect(container.textContent).not.toContain("Stop Room");

      // 3. Admin: sees Stop Room & Kill All; live `kill_switch.updated` flips to Resume controls & red banner.
      me.value = ADMIN;
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Stop Room");
      expect(container.textContent).toContain("Kill All");

      handleWsFrame(
        { type: "kill_switch.updated", payload: { global: true, rooms: ["general"], revision: 2 } },
        false,
      );
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Kill Switch active (Global + #general)");
      expect(container.textContent).toContain("Resume #general");
      expect(container.textContent).toContain("Resume Global");

      // Delayed earlier WS frame (rev=1, global=false) MUST NOT revert Stop/Resume buttons in DOM.
      handleWsFrame(
        { type: "kill_switch.updated", payload: { global: false, rooms: [], revision: 1 } },
        false,
      );
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Kill Switch active (Global + #general)");
      expect(container.textContent).toContain("Resume #general");
      expect(container.textContent).toContain("Resume Global");
      expect(container.textContent).not.toContain("Kill All");
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("renders WorkersPanel with leader badge, mention insertion, and RBAC-gated Set Leader / Transfer / Kick buttons", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      rooms.value = [
        sampleRoom({
          room_id: "general",
          name: "general",
          leader_type: "worker",
          leader_id: "w-busy",
        }),
      ];
      activeRoomId.value = "general";
      humansOnline.value = [
        {
          human_id: "alice",
          display_name: "Alice",
          role: "member",
          active_room_id: "general",
          connected_at: "2026-12-04T09:00:00Z",
        },
      ];
      workers.value = [
        sampleWorker({ worker_id: "w-busy", status: "busy", context_pct: 92 }),
        sampleWorker({ worker_id: "w-idle", status: "idle", context_pct: 78 }),
        sampleWorker({ worker_id: "w-off", status: "offline", context_pct: 10 }),
      ];

      // Admin view: sees Leader badge on @w-busy, Set Leader on @w-idle/@w-off, Kick on online only.
      me.value = ADMIN;
      const onMention = vi.fn();
      render(h(WorkersPanel, { onMentionInserted: onMention }), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("@w-busy");
      expect(container.textContent).toContain("Leader");
      expect(container.querySelector(".ctx-fill-error")).not.toBeNull();
      expect(container.querySelector(".ctx-fill-warn")).not.toBeNull();

      const kickButtons = Array.from(container.querySelectorAll("button")).filter(
        (b) => b.textContent?.trim() === "Kick",
      );
      expect(kickButtons.length).toBe(2); // w-busy + w-idle only, NOT w-off!

      // Clicking @Mention inserts `@w-busy ` into active room composer draft.
      const mentionButtons = Array.from(container.querySelectorAll("button")).filter(
        (b) => b.textContent?.trim() === "@Mention",
      );
      mentionButtons[0]?.click();
      await flushMicrotasks();
      expect(composers.value.general?.draft).toBe("@w-busy ");
      expect(onMention).toHaveBeenCalledTimes(1);

      // Member who is current leader sees Transfer buttons and ZERO Kick/Set Leader buttons.
      me.value = ALICE;
      rooms.value = [
        sampleRoom({
          room_id: "general",
          name: "general",
          leader_type: "human",
          leader_id: "alice",
        }),
      ];
      render(h(WorkersPanel, { onMentionInserted: undefined }), container);
      await flushMicrotasks();

      expect(container.textContent).not.toContain("Kick");
      expect(container.textContent).not.toContain("Set Leader");
      expect(container.textContent).toContain("Transfer");
      expect(globalError.value).toBeNull();
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("REQ-045 R1: stale reconnect snapshot.init never reverts room kill_switch flag or Stop/Resume button", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ADMIN;
      rooms.value = [sampleRoom({ room_id: "general", name: "general", kill_switch: true })];
      activeRoomId.value = "general";
      killSwitch.value = { global: false, rooms: ["general"], revision: 6 };

      // 1. Admin resumes `#general` via REST (`revision = 7`, room cleared).
      const resumed = await resumeKillSwitchAction(
        { scope: "room", room_id: "general" },
        async () => ({
          global: false,
          rooms: [],
          revision: 7,
        }),
      );
      expect(resumed?.revision).toBe(7);
      expect(killSwitch.value.rooms).toEqual([]);
      expect(rooms.value[0]?.kill_switch).toBe(false);

      // 2. Stale reconnect `snapshot.init` (`revision = 6`, `#general` still `kill_switch = true`) arrives.
      handleWsFrame(
        {
          type: "snapshot.init",
          payload: {
            me: ADMIN,
            humans_online: [],
            rooms: [sampleRoom({ room_id: "general", name: "general", kill_switch: true })],
            workers: [],
            locks: [],
            waiters: [],
            lock_revision: 0,
            kill_switch: { global: false, rooms: ["general"], revision: 6 },
          },
        },
        true,
      );

      // Authoritative revision 7 MUST survive AND `rooms[0].kill_switch` MUST remain `false`.
      expect(killSwitch.value.revision).toBe(7);
      expect(killSwitch.value.rooms).toEqual([]);
      expect(rooms.value[0]?.kill_switch).toBe(false);

      render(h(GuardrailBar, {}), container);
      await flushMicrotasks();
      expect(container.textContent).toContain("Stop Room");
      expect(container.textContent).not.toContain("Resume Room");
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("REQ-045 R2: delayed lock.updated and stale snapshot.init never overwrite newer REST lock revision", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ADMIN;
      locks.value = [sampleLock({ resource_name: "docker", owner_worker_id: "w-a", lease_id: 41 })];
      waiters.value = [sampleWaiter({ resource_name: "docker", seq: 1, worker_id: "w-b" })];

      // 1. Admin force-releases `docker` -> server promotes `w-b` to lease #42 at `revision = 42`.
      //    Post-mutation `GET /locks` returns revision 42 immediately.
      const res = await forceReleaseLockAction(
        "docker",
        async () => ({
          released: true,
          promoted_worker_id: "w-b",
          promoted_lease_id: 42,
        }),
        async () => ({
          locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-b", lease_id: 42 })],
          waiters: [],
          revision: 42,
        }),
      );
      expect(res?.promoted_lease_id).toBe(42);
      expect(locks.value[0]?.owner_worker_id).toBe("w-b");
      expect(locks.value[0]?.lease_id).toBe(42);
      expect(waiters.value).toHaveLength(0);

      // 2. Delayed WS `lock.updated` from BEFORE force release (`revision = 41`, owner `w-a` lease 41, waiter `w-b`) arrives.
      handleWsFrame(
        {
          type: "lock.updated",
          payload: {
            locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-a", lease_id: 41 })],
            waiters: [sampleWaiter({ resource_name: "docker", seq: 1, worker_id: "w-b" })],
            revision: 41,
          },
        },
        false,
      );

      // Delayed frame MUST be discarded; lease #42 (`w-b`) and empty queue remain authoritative.
      expect(locks.value[0]?.owner_worker_id).toBe("w-b");
      expect(locks.value[0]?.lease_id).toBe(42);
      expect(waiters.value).toHaveLength(0);

      // 3. Stale reconnect `snapshot.init` (`lock_revision = 41`) MUST also be discarded.
      handleWsFrame(
        {
          type: "snapshot.init",
          payload: {
            me: ADMIN,
            humans_online: [],
            rooms: [sampleRoom({ room_id: "general", name: "general" })],
            workers: [],
            locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-a", lease_id: 41 })],
            waiters: [sampleWaiter({ resource_name: "docker", seq: 1, worker_id: "w-b" })],
            lock_revision: 41,
            kill_switch: { global: false, rooms: [], revision: 0 },
          },
        },
        true,
      );
      expect(locks.value[0]?.owner_worker_id).toBe("w-b");
      expect(locks.value[0]?.lease_id).toBe(42);
      expect(waiters.value).toHaveLength(0);

      render(h(LocksPanel, {}), container);
      await flushMicrotasks();
      expect(container.textContent).toContain("@w-b");
      expect(container.textContent).toContain("lease #42");
      expect(container.textContent).not.toContain("@w-a");
      expect(container.textContent).not.toContain("lease #41");

      // 4. Subsequent newer WS `lock.updated` (`revision = 43`) applies normally.
      handleWsFrame(
        {
          type: "lock.updated",
          payload: {
            locks: [sampleLock({ resource_name: "docker", owner_worker_id: "w-b", lease_id: 42 })],
            waiters: [sampleWaiter({ resource_name: "docker", seq: 2, worker_id: "w-c" })],
            revision: 43,
          },
        },
        false,
      );
      expect(waiters.value.map((w) => w.worker_id)).toEqual(["w-c"]);
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("parses /handoff slash commands cleanly and rejects ordinary messages (US-006 AC-1)", () => {
    expect(parseHandoffSlashCommand("/handoff @claude-desk")).toEqual({
      workerId: "claude-desk",
    });
    expect(parseHandoffSlashCommand("  /handoff @Codex_1 preserve lock state  ")).toEqual({
      workerId: "codex_1",
      note: "preserve lock state",
    });
    expect(parseHandoffSlashCommand("/handoff gemini-pro")).toEqual({
      workerId: "gemini-pro",
    });
    expect(parseHandoffSlashCommand("/handoff")).toBeNull();
    expect(parseHandoffSlashCommand("Please run /handoff @claude-desk later")).toBeNull();
  });

  it("renders one-click Handoff button, tracks handoff.updated WS lifecycle, and surfaces mcp_only 409 hint (US-006)", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ALICE;
      rooms.value = [sampleRoom({ room_id: "general", name: "general" })];
      activeRoomId.value = "general";
      workers.value = [
        sampleWorker({ worker_id: "w-claude", status: "idle", active_generation: 1 }),
        sampleWorker({ worker_id: "w-mcp", mode: "mcp_only", status: "idle", active_generation: 1 }),
        sampleWorker({ worker_id: "w-off", status: "offline", active_generation: 1 }),
      ];
      workerHandoffStates.value = {};

      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      const buttons = Array.from(container.querySelectorAll("button")).filter((b) =>
        b.textContent?.includes("Handoff"),
      );
      // Shown for online workers (`w-claude`, `w-mcp`), hidden for offline worker (`w-off`).
      expect(buttons).toHaveLength(2);
      expect(buttons[0]?.disabled).toBe(false);

      // 1. Triggering handoff marks worker as in-flight and disables duplicate click.
      const res = await triggerWorkerHandoffAction(
        "w-claude",
        { trigger_kind: "manual", room_id: "general" },
        async () => ({ handoff_id: "hf-1", status: "pending", from_generation: 1 }),
      );
      expect(res).toEqual({ handoff_id: "hf-1", status: "pending", from_generation: 1 });
      expect(workerHandoffStates.value["w-claude"]).toEqual({
        handoff_id: "hf-1",
        status: "pending",
      });
      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      expect(container.textContent).toContain("Handing Off");

      // 2. WS `handoff.updated(completed)` + `worker.updated(gen #2, ctx 0%)` clears progress badge.
      handleWsFrame(
        {
          type: "worker.updated",
          payload: sampleWorker({
            worker_id: "w-claude",
            status: "idle",
            active_generation: 2,
            context_pct: 0,
            handoff_requested: false,
          }),
        },
        false,
      );
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-1", status: "completed" },
        },
        false,
      );
      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();
      expect(workers.value.find((w) => w.worker_id === "w-claude")?.active_generation).toBe(2);
      expect(actionNotice.value).toContain("completed");

      // 3. `mcp_only` 409 surfaces manual summary prompt hint cleanly.
      const mcpRes = await triggerWorkerHandoffAction(
        "w-mcp",
        { trigger_kind: "manual" },
        async () => {
          throw new ApiClientError(409, "ERR_HANDOFF_CONFLICT", "mcp_only worker rejected", {
            worker_mode: "mcp_only",
            manual_summary_prompt: "Summarize with 5 required sections.",
          });
        },
      );
      expect(mcpRes).toBeNull();
      expect(globalError.value).toContain("5 required sections");
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("ignores delayed POST /handoff 202 response that resolves after WS handoff.updated(completed) (REQ-073 R8)", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ALICE;
      rooms.value = [sampleRoom({ room_id: "general", name: "general" })];
      activeRoomId.value = "general";
      workers.value = [
        sampleWorker({ worker_id: "w-claude", status: "idle", active_generation: 1 }),
      ];
      workerHandoffStates.value = {};
      actionNotice.value = null;

      let resolveDelayed202!: (val: {
        handoff_id: string;
        status: string;
        from_generation: number;
      }) => void;
      const pendingAction = triggerWorkerHandoffAction(
        "w-claude",
        { trigger_kind: "manual", room_id: "general" },
        () =>
          new Promise((resolve) => {
            resolveDelayed202 = resolve;
          }),
      );

      // WS frames arrive BEFORE the HTTP 202 promise resolves: pending -> worker gen #2 -> completed.
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-race-1", status: "pending" },
        },
        false,
      );
      handleWsFrame(
        {
          type: "worker.updated",
          payload: sampleWorker({
            worker_id: "w-claude",
            status: "idle",
            active_generation: 2,
            context_pct: 0,
            handoff_requested: false,
          }),
        },
        false,
      );
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-race-1", status: "completed" },
        },
        false,
      );
      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();
      expect(actionNotice.value).toBe("Context handoff completed for @w-claude.");

      // Now the delayed HTTP 202 resolves: it MUST NOT re-lock the worker or overwrite actionNotice.
      resolveDelayed202({ handoff_id: "hf-race-1", status: "pending", from_generation: 1 });
      await pendingAction;

      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();
      expect(workers.value.find((w) => w.worker_id === "w-claude")?.active_generation).toBe(2);
      expect(workers.value.find((w) => w.worker_id === "w-claude")?.handoff_requested).toBe(false);
      expect(actionNotice.value).toBe("Context handoff completed for @w-claude.");

      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      const handoffBtn = Array.from(container.querySelectorAll("button")).find((b) =>
        b.textContent?.includes("Handoff"),
      );
      expect(handoffBtn).toBeDefined();
      expect(handoffBtn?.disabled).toBe(false);
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("ignores delayed POST /handoff 202 response even after reconnect snapshot.init arrives (REQ-074 R7)", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ALICE;
      rooms.value = [sampleRoom({ room_id: "general", name: "general" })];
      activeRoomId.value = "general";
      workers.value = [
        sampleWorker({
          worker_id: "w-claude",
          status: "idle",
          active_generation: 1,
          handoff_requested: false,
        }),
      ];
      workerHandoffStates.value = {};
      actionNotice.value = null;

      let resolveDelayed202!: (val: {
        handoff_id: string;
        status: string;
        from_generation: number;
      }) => void;
      const pendingAction = triggerWorkerHandoffAction(
        "w-claude",
        { trigger_kind: "manual", room_id: "general" },
        () =>
          new Promise((resolve) => {
            resolveDelayed202 = resolve;
          }),
      );

      // 1. WS delivers completion for `hf-resync-1`.
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-resync-1", status: "completed" },
        },
        false,
      );
      expect(actionNotice.value).toBe("Context handoff completed for @w-claude.");

      // 2. Before HTTP 202 resolves, WS reconnects and delivers a fresh `snapshot.init` showing
      //    `active_generation: 2, handoff_requested: false`.
      handleWsFrame(
        {
          type: "snapshot.init",
          payload: {
            me: ALICE,
            humans_online: [],
            rooms: [sampleRoom({ room_id: "general", name: "general" })],
            workers: [
              sampleWorker({
                worker_id: "w-claude",
                status: "idle",
                active_generation: 2,
                context_pct: 0,
                handoff_requested: false,
              }),
            ],
            locks: [],
            waiters: [],
            kill_switch: { global: false, rooms: [], revision: 1 },
            lock_revision: 1,
          },
        },
        false,
      );

      // 3. Delayed HTTP 202 now resolves: MUST NOT re-lock button or overwrite completion notice.
      resolveDelayed202({ handoff_id: "hf-resync-1", status: "pending", from_generation: 1 });
      await pendingAction;

      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();
      expect(workers.value.find((w) => w.worker_id === "w-claude")?.active_generation).toBe(2);
      expect(workers.value.find((w) => w.worker_id === "w-claude")?.handoff_requested).toBe(false);
      expect(actionNotice.value).toBe("Context handoff completed for @w-claude.");

      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      const handoffBtn = Array.from(container.querySelectorAll("button")).find((b) =>
        b.textContent?.includes("Handoff"),
      );
      expect(handoffBtn).toBeDefined();
      expect(handoffBtn?.disabled).toBe(false);
    } finally {
      render(null, container);
      container.remove();
    }
  });

  it("ignores delayed A 202 when reconnect snapshot shows B on same generation and clears stale state after B completes (REQ-075 R4)", async () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    try {
      me.value = ALICE;
      rooms.value = [sampleRoom({ room_id: "general", name: "general" })];
      activeRoomId.value = "general";
      workers.value = [
        sampleWorker({
          worker_id: "w-claude",
          status: "idle",
          active_generation: 1,
          handoff_requested: false,
          handoff_requested_id: null,
        }),
      ];
      workerHandoffStates.value = {};
      actionNotice.value = null;

      // Case 1: Reconnect snapshot reports reservation B (`handoff_requested_id: "hf-b"`) on
      // the SAME generation #1 after A failed while WS was disconnected.
      let resolveDelayedA!: (val: {
        handoff_id: string;
        status: string;
        from_generation: number;
      }) => void;
      const pendingA = triggerWorkerHandoffAction(
        "w-claude",
        { trigger_kind: "manual", room_id: "general" },
        () =>
          new Promise((resolve) => {
            resolveDelayedA = resolve;
          }),
      );

      handleWsFrame(
        {
          type: "snapshot.init",
          payload: {
            me: ALICE,
            humans_online: [],
            rooms: [sampleRoom({ room_id: "general", name: "general" })],
            workers: [
              sampleWorker({
                worker_id: "w-claude",
                status: "idle",
                active_generation: 1,
                handoff_requested: true,
                handoff_requested_id: "hf-b",
              }),
            ],
            locks: [],
            waiters: [],
            kill_switch: { global: false, rooms: [], revision: 1 },
            lock_revision: 1,
          },
        },
        false,
      );

      // Delayed A 202 resolves now: MUST be ignored because `handoff_requested_id` is `"hf-b"`.
      resolveDelayedA({ handoff_id: "hf-a", status: "pending", from_generation: 1 });
      await pendingA;
      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();

      // B finishes via `worker.updated(handoff_requested: false)` + `handoff.updated(completed)`.
      handleWsFrame(
        {
          type: "worker.updated",
          payload: sampleWorker({
            worker_id: "w-claude",
            status: "idle",
            active_generation: 2,
            context_pct: 0,
            handoff_requested: false,
            handoff_requested_id: null,
          }),
        },
        false,
      );
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-b", status: "completed" },
        },
        false,
      );

      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();
      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      const handoffBtn1 = Array.from(container.querySelectorAll("button")).find((b) =>
        b.textContent?.includes("Handoff"),
      );
      expect(handoffBtn1).toBeDefined();
      expect(handoffBtn1?.disabled).toBe(false);

      // Case 2: Defensive fallback even if a legacy snapshot omitted `handoff_requested_id` and
      // local state held `hf-a-legacy`: `worker.updated(handoff_requested: false)` + `hf-b2`
      // completion still purges `hf-a-legacy` so the button is never stuck disabled.
      workerHandoffStates.value = {
        "w-claude": { handoff_id: "hf-a-legacy", status: "pending" },
      };
      handleWsFrame(
        {
          type: "worker.updated",
          payload: sampleWorker({
            worker_id: "w-claude",
            status: "idle",
            active_generation: 2,
            handoff_requested: false,
            handoff_requested_id: null,
          }),
        },
        false,
      );
      handleWsFrame(
        {
          type: "handoff.updated",
          payload: { worker_id: "w-claude", handoff_id: "hf-b2", status: "completed" },
        },
        false,
      );
      expect(workerHandoffStates.value["w-claude"]).toBeUndefined();

      render(h(WorkersPanel, { onMentionInserted: vi.fn() }), container);
      await flushMicrotasks();
      const handoffBtn2 = Array.from(container.querySelectorAll("button")).find((b) =>
        b.textContent?.includes("Handoff"),
      );
      expect(handoffBtn2?.disabled).toBe(false);
    } finally {
      render(null, container);
      container.remove();
    }
  });
});
