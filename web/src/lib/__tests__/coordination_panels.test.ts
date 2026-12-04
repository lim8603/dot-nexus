// @vitest-environment jsdom
import { h, render } from "preact";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GuardrailBanners, GuardrailBar } from "../../components/GuardrailBar";
import { LocksPanel } from "../../components/LocksPanel";
import { WorkersPanel } from "../../components/WorkersPanel";
import { ApiClientError } from "../api";
import {
  appendWorkerMentionToDraft,
  classifyRoomBudget,
  formatRemainingTtl,
  formatRoomLeader,
  getRoomKillSwitchFlags,
  isCurrentHumanLeader,
  sortWaitersFifo,
  sortWorkersForDisplay,
} from "../guardrails";
import {
  actionNotice,
  activeRoomId,
  composers,
  forceReleaseLockAction,
  globalError,
  handleWsFrame,
  humansOnline,
  kickWorkerAction,
  killSwitch,
  locks,
  me,
  pendingControlAction,
  removeLockWaiterAction,
  resumeKillSwitchAction,
  rooms,
  setRoomBudgetAction,
  setRoomLeaderAction,
  signOut,
  transferRoomLeaderAction,
  triggerKillSwitchAction,
  waiters,
  workers,
} from "../../state/store";
import type {
  HumanIdentity,
  LockWaiterDto,
  ResourceLockDto,
  RoomSummary,
  WorkerSummary,
} from "../../types";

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
    ambient_worker_count: 0,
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
  it("keeps room.kill_switch synchronized with live kill_switch.updated WS events and prevents stale REST overwrite", async () => {
    me.value = ADMIN;
    rooms.value = [sampleRoom({ room_id: "general", name: "general", kill_switch: false })];
    activeRoomId.value = "general";

    let resolveTrigger!: (val: {
      state: { global: boolean; rooms: string[] };
      cancelled_runs: number;
      cancelled_threads: number;
    }) => void;
    const triggerPromise = triggerKillSwitchAction(
      { scope: "room", room_id: "general" },
      () =>
        new Promise((resolve) => {
          resolveTrigger = resolve;
        }),
    );

    // A fresher WS `kill_switch.updated` arrives (e.g. another Admin already resumed) BEFORE
    // our older REST response resolves.
    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: false, rooms: ["general"] } },
      false,
    );
    expect(killSwitch.value.rooms).toEqual(["general"]);
    expect(rooms.value[0]?.kill_switch).toBe(true);

    handleWsFrame(
      { type: "kill_switch.updated", payload: { global: false, rooms: [] } },
      false,
    );
    expect(killSwitch.value.rooms).toEqual([]);
    expect(rooms.value[0]?.kill_switch).toBe(false);

    // Resolving the older trigger response MUST NOT clobber the fresher WS state.
    resolveTrigger({
      state: { global: false, rooms: ["general"] },
      cancelled_runs: 1,
      cancelled_threads: 0,
    });
    await triggerPromise;

    expect(killSwitch.value.rooms).toEqual([]);
    expect(rooms.value[0]?.kill_switch).toBe(false);
    expect(pendingControlAction.value).toBeNull();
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
        { type: "kill_switch.updated", payload: { global: true, rooms: ["general"] } },
        false,
      );
      render(h("div", {}, [h(GuardrailBar, {}), h(GuardrailBanners, {})]), container);
      await flushMicrotasks();

      expect(container.textContent).toContain("Kill Switch active (Global + #general)");
      expect(container.textContent).toContain("Resume #general");
      expect(container.textContent).toContain("Resume Global");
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
});
