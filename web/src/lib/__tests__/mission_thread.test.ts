// @vitest-environment jsdom
import { h, render } from "preact";
import { useState } from "preact/hooks";
import { act } from "preact/test-utils";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MissionOptionsFields } from "../../components/MissionOptions";
import { ParallelAskThread } from "../../components/ParallelAsk";
import { Workspace } from "../../components/Workspace";
import {
  activeRoomId,
  handleWsFrame,
  me,
  openWorkerHistory,
  rooms,
  signInWithHumanToken,
  signOut,
  threadStreams,
  timelines,
  workers,
} from "../../state/store";
import type { HumanIdentity, MissionOptions, MissionTaskDto, ThreadDto, WorkerSummary } from "../../types";

const ADMIN: HumanIdentity = { human_id: "admin", display_name: "Admin", role: "admin" };
const ALICE: HumanIdentity = { human_id: "alice", display_name: "Alice", role: "member" };

function worker(worker_id: string, patch: Partial<WorkerSummary> = {}): WorkerSummary {
  return {
    worker_id, display_name: worker_id.toUpperCase(), mode: "daemon", adapter_kind: "claude_code",
    model_id: "model", supports_readonly_plan: true, status: "idle", active_generation: 1,
    context_pct: null, context_metric_kind: null, host_name: "host", skills: [], ...patch,
  };
}

function mission(patch: Partial<ThreadDto> = {}): ThreadDto {
  return {
    thread_id: "m1", room_id: "general", kind: "mission", status: "paused",
    paused_from_status: "planning", pause_reason: "ERR_PLAN_PARSE_FAILED", created_by: "alice",
    moderator_id: "chair", moderator_type: "worker", plan_version: 2, approved_plan_version: null,
    approved_by_human_id: null, approved_by_display_name: null, approved_at: null,
    max_turns: 20, used_turns: 1, completion_criteria: "List risks", root_message_id: "question",
    blind_mode: false, participants: [
      { worker_id: "chair", display_name: "Chair", response_status: "responded", error_message: null },
      { worker_id: "peer", display_name: "Peer", response_status: "pending", error_message: null },
    ],
    ...patch,
  };
}

function task(patch: Partial<MissionTaskDto> = {}): MissionTaskDto {
  return {
    task_id: "t1", thread_id: "m1", seq: 1, task_revision: 1, title: "Check inputs",
    description: "Review facts", assignee_worker_id: "peer", status: "todo",
    result_message_id: null, completed_run_id: null, ...patch,
  };
}

function message(message_id: string, body_md: string, sender = "Chair") {
  return { message_id, sender_id: sender, sender_display_name: sender, sender_type: "worker", body_md };
}

/** A hub holding one mission detail; commands can be answered per test. */
function hub(thread: ThreadDto, tasks: MissionTaskDto[] = []) {
  const state = {
    detail: { thread, tasks, root_message: message("question", "Audit the process", "Alice"), messages: [] as unknown[] },
    commands: [] as { method: string; path: string; body: Record<string, unknown> }[],
    reads: 0,
    reply: (_command: { path: string; body: Record<string, unknown> }): Response | Promise<Response> => Response.json({}),
  };
  vi.stubGlobal("fetch", vi.fn(async (url: RequestInfo | URL, init?: RequestInit) => {
    const path = String(url);
    if (!init?.method || init.method === "GET") {
      state.reads += 1;
      return Response.json(state.detail);
    }
    const command = { method: init.method, path, body: JSON.parse(String(init.body)) };
    state.commands.push(command);
    return state.reply(command);
  }));
  return state;
}

let container: HTMLElement;

beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  me.value = ALICE;
  workers.value = [
    worker("chair"),
    worker("peer", { supports_readonly_plan: false }),
    worker("backup"),
    worker("tool", { mode: "mcp_only", supports_readonly_plan: false }),
    worker("away", { status: "offline" }),
  ];
});

afterEach(async () => {
  render(null, container);
  container.remove();
  threadStreams.value = {};
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  await signOut(async () => ({ logged_out: true }));
});

async function open(threadId = "m1") {
  await act(async () => render(
    h(ParallelAskThread, { key: threadId, threadId, onClose: vi.fn() }), container,
  ));
  await vi.waitFor(() => expect(container.querySelector(".mission-thread")).not.toBeNull());
}

const field = <T extends HTMLElement = HTMLInputElement>(selector: string) => container.querySelector<T>(selector)!;
const button = (label: string) => Array.from(container.querySelectorAll("button"))
  .find((entry) => entry.textContent?.trim() === label);
const options = (name: string) => Array.from(field<HTMLSelectElement>(`select[name="${name}"]`).options)
  .map((option) => option.value).filter(Boolean);

async function type(selector: string, value: string) {
  const input = field<HTMLInputElement>(selector);
  await act(async () => {
    input.value = value;
    input.dispatchEvent(new Event("input", { bubbles: true }));
  });
}

async function select(selector: string, value: string) {
  const input = field<HTMLSelectElement>(selector);
  await act(async () => {
    input.value = value;
    input.dispatchEvent(new Event("change", { bubbles: true }));
  });
}

/** Waits like a user would while an earlier command still disables the buttons. */
async function click(label: string) {
  await vi.waitFor(() => expect(button(label)?.disabled, label).toBe(false));
  await act(async () => button(label)!.click());
}

async function reload() {
  await act(async () => handleWsFrame({ type: "mission_tasks.updated", payload: { thread_id: "m1" } }, false));
}

describe("mission composer", () => {
  it("shows range errors for empty numbers and requires an eligible chair", async () => {
    function Form() {
      const [value, setValue] = useState<MissionOptions>({
        max_turns: 20, time_limit_sec: 1800, require_plan_approval: true,
      });
      const [selected, setSelected] = useState<string[]>();
      return h(MissionOptionsFields, {
        options: value, setOptions: setValue, selectedWorkers: selected, setSelectedWorkers: setSelected, disabled: false,
      });
    }
    await act(async () => render(h(Form, {}), container));
    const alert = () => container.querySelector('[role="alert"]')?.textContent ?? "";
    expect(alert()).toBe("");
    const chairs = Array.from(container.querySelectorAll("select option")).map((o) => (o as HTMLOptionElement).value);
    expect(chairs).toEqual(["", "chair", "backup"]);

    await type('input[name="max_turns"]', "");
    expect(field('input[name="max_turns"]').value).toBe("");
    expect(field('input[name="max_turns"]').getAttribute("aria-invalid")).toBe("true");
    expect(alert()).toContain("at least 3 turns (3–100)");
    await type('input[name="max_turns"]', "2");
    expect(alert()).toContain("at least 3 turns");
    await type('input[name="max_turns"]', "3");
    await type('input[name="time_limit_sec"]', "59");
    expect(alert()).toContain("60 to 14400");
    await type('input[name="time_limit_sec"]', "14400");
    expect(alert()).toBe("");

    await select("select", "chair");
    await act(async () => { workers.value = [worker("chair", { status: "offline" })]; });
    expect(alert()).toContain("selected chair is not available");
    expect(container.textContent).toContain("@chair (unavailable)");
  });

  it("starts a mission with one worker and links it from the timeline", async () => {
    await signInWithHumanToken("test-mission", async () => ADMIN);
    workers.value = [worker("chair")];
    rooms.value = [{
      room_id: "general", name: "general", description: "", leader_type: "none", leader_id: null,
      turn_budget: 6, auto_turn_count: 0, kill_switch: false, ambient_worker_count: 0, ambient_worker_ids: [],
    }];
    activeRoomId.value = "general";
    timelines.value = { general: {
      messages: [], loaded: true, loading: false, loadingOlder: false, hasMore: false, oldestCursor: null,
      lastRoomSeq: 0, stale: false, staleEpoch: 0, resyncCursor: null, resyncInProgress: false,
      resyncError: null, jumpFocusWindow: null,
    } };
    const created = mission({ status: "awaiting_approval", paused_from_status: null, created_by: "admin" });
    const root = {
      message_id: "question", room_id: "general", thread_id: null, seq_id: 1, sender_type: "human",
      sender_id: "admin", sender_display_name: "Admin", body_md: "Audit", attachments: [],
      created_at: "2026-12-22T09:00:00Z",
    };
    let body: unknown;
    let started = false;
    vi.stubGlobal("fetch", vi.fn(async (url: RequestInfo | URL, init?: RequestInit) => {
      const path = String(url);
      if (init?.method === "POST") {
        body = JSON.parse(String(init.body));
        started = true;
        return Response.json({ thread: created, root_message: root });
      }
      if (path.endsWith("/rooms/general/threads")) return Response.json({ threads: started ? [created] : [] });
      return Response.json({ thread: created, tasks: [task()], root_message: root, messages: [] });
    }));
    Element.prototype.scrollIntoView = vi.fn();
    await act(async () => render(h(Workspace, {}), container));
    const mode = Array.from(container.querySelectorAll(".composer-mode label"))
      .find((label) => label.textContent?.includes("Autonomous mission"))!.querySelector("input")!;
    await act(async () => mode.click());
    await type('input[placeholder="Recommended"]', "List risks");
    await type(".composer-input", "Audit");
    expect(button("Start mission")?.disabled).toBe(false);
    await type('input[name="max_turns"]', "");
    expect(button("Start mission")?.disabled).toBe(true);
    await type('input[name="max_turns"]', "8");
    await click("Start mission");

    await vi.waitFor(() => expect(container.querySelector(".mission-thread")).not.toBeNull());
    expect(body).toEqual({
      kind: "mission", prompt_md: "Audit", moderator_type: "worker", blind_mode: false,
      max_turns: 8, time_limit_sec: 1800, require_plan_approval: true, completion_criteria: "List risks",
    });
    await vi.waitFor(() => expect(container.querySelector(".thread-link")?.textContent)
      .toContain("Review mission plan · awaiting approval · Turns 1/20"));
  });
});

describe("manual plan correction", () => {
  it("keeps typed values across live reloads and sends only what changed", async () => {
    const server = hub(mission(), [task()]);
    await open();
    expect(container.textContent).toContain("Plan v2");
    expect(container.textContent).toContain("The chair's plan could not be read.");
    expect(container.textContent).toContain("Timer paused");

    await type('input[name="title"]', "Check every input");
    await type('input[name="new-title"]', "Half typed");
    server.detail.tasks = [task({ title: "Renamed elsewhere", description: "Updated elsewhere" })];
    server.detail.thread = mission({ plan_version: 3 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Plan v3"));
    expect(field('input[name="title"]').value).toBe("Check every input");
    expect(field('textarea[name="description"]').value).toBe("Updated elsewhere");
    expect(field('input[name="new-title"]').value).toBe("Half typed");
    expect(button("Submit v3 for approval")?.disabled).toBe(true);

    server.reply = () => {
      server.detail.tasks = [task({ title: "Check every input", description: "Updated elsewhere" })];
      return Response.json({ plan_version: 4 });
    };
    await click("Save task");
    await vi.waitFor(() => expect(button("Discard edits")).toBeUndefined());
    expect(server.commands).toEqual([
      { method: "PATCH", path: "/api/v1/threads/m1/tasks", body: { task_id: "t1", title: "Check every input" } },
    ]);
    expect(field('input[name="title"]').value).toBe("Check every input");
    await click("Clear");
    expect(button("Submit v3 for approval")?.disabled).toBe(false);
  });

  it("adds, reassigns and deletes tasks, and locks completed ones", async () => {
    const server = hub(mission(), [task(), task({ task_id: "t2", seq: 2, status: "done" })]);
    await open();
    expect(container.querySelector('[data-task-id="t2"] button')).toBeNull();
    expect(field('[data-task-id="t2"] input[name="title"]').disabled).toBe(true);

    await select('select[name="assignee"]', "");
    await click("Save task");
    await type('input[name="new-title"]', "Write report");
    await select('select[name="new-assignee"]', "chair");
    await click("Add task");
    await vi.waitFor(() => expect(field('input[name="new-title"]').value).toBe(""));
    await click("Delete task");

    await vi.waitFor(() => expect(server.commands).toHaveLength(3));
    expect(server.commands.map(({ method, body }) => [method, body])).toEqual([
      ["PATCH", { task_id: "t1", assignee_worker_id: null }],
      ["POST", { title: "Write report", description: "", assignee_worker_id: "chair" }],
      ["DELETE", { task_id: "t1" }],
    ]);
  });

  it("reloads after a version conflict and never resends the stale decision", async () => {
    const server = hub(mission(), [task()]);
    server.reply = () => {
      server.detail.thread = mission({ plan_version: 5 });
      return Response.json({ error: { code: "ERR_PLAN_VERSION_MISMATCH", message: "changed" } }, { status: 409 });
    };
    await open();
    await click("Submit v2 for approval");
    await vi.waitFor(() => expect(button("Submit v5 for approval")).toBeDefined());
    expect(container.querySelector('[role="alert"]')?.textContent).toContain("The plan changed");
    expect(server.commands.map((c) => c.body)).toEqual([{ expected_plan_version: 2 }]);

    server.reply = () => Response.json({});
    await click("Submit v5 for approval");
    expect(server.commands[1]).toEqual({
      method: "POST", path: "/api/v1/threads/m1/ready-for-approval", body: { expected_plan_version: 5 },
    });
  });

  it("offers only read-only planners when retrying or replacing the chair", async () => {
    const server = hub(mission(), [task()]);
    await open();
    expect(options("replacement")).toEqual(["backup"]);
    expect(button("Replace chair and retry")?.disabled).toBe(true);
    await click("Retry chair");
    await select('select[name="replacement"]', "backup");
    await click("Replace chair and retry");
    expect(server.commands).toEqual([
      { method: "POST", path: "/api/v1/threads/m1/resume", body: {} },
      { method: "PUT", path: "/api/v1/threads/m1/moderator", body: { moderator_id: "backup", resume: true } },
    ]);
  });

  it("resumes paused execution with any connected worker and no plan editor", async () => {
    const server = hub(mission({
      paused_from_status: "executing", pause_reason: "moderator_unavailable",
      approved_plan_version: 2, approved_at: "2026-12-22T09:00:00Z", approved_by_display_name: "Alice",
    }), [task()]);
    await open();
    expect(container.querySelector(".mission-editor")).toBeNull();
    expect(container.textContent).toContain("Paused during executing.");
    expect(container.textContent).toContain("Approved: Alice · v2 · ");
    expect(options("replacement")).toEqual(["peer", "backup", "tool"]);
    await click("Resume mission");
    await select('select[name="replacement"]', "tool");
    await click("Replace chair and resume");
    expect(server.commands.map((c) => c.body)).toEqual([{}, { moderator_id: "tool", resume: true }]);
  });

  it("is read-only for a member who did not create the mission", async () => {
    hub(mission({ created_by: "bob" }), [task()]);
    await open();
    expect(container.querySelector("input, textarea, select")).toBeNull();
    expect(container.querySelectorAll("button")).toHaveLength(1);
    expect(container.textContent).toContain("Check inputs");
  });

  it("asks before a retry or a new chair would discard unsaved edits", async () => {
    const server = hub(mission(), [task()]);
    await open();
    await type('input[name="title"]', "Unsaved title");
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    await click("Retry chair");
    await select('select[name="replacement"]', "backup");
    await click("Replace chair and retry");
    expect(confirm).toHaveBeenCalledTimes(2);
    expect(server.commands).toEqual([]);
    expect(field('input[name="title"]').value).toBe("Unsaved title");

    confirm.mockReturnValue(true);
    await click("Retry chair");
    await vi.waitFor(() => expect(field('input[name="title"]').value).toBe("Check inputs"));
    expect(server.commands.map((c) => c.path)).toEqual(["/api/v1/threads/m1/resume"]);
  });

  it("locks what a pending request is about to remove", async () => {
    const server = hub(mission(), [task()]);
    let release!: (response: Response) => void;
    server.reply = () => new Promise<Response>((resolve) => { release = resolve; });
    await open();
    const disabled = (selector: string) => field(selector).matches(":disabled");

    await click("Delete task");
    expect(disabled('input[name="title"]')).toBe(true);
    expect(disabled('input[name="new-title"]')).toBe(false);
    await act(async () => release(Response.json({})));
    await vi.waitFor(() => expect(disabled('input[name="title"]')).toBe(false));

    await click("Submit v2 for approval");
    expect(disabled('input[name="title"]')).toBe(true);
    expect(disabled('input[name="new-title"]')).toBe(true);
    await act(async () => release(Response.json({})));
    await vi.waitFor(() => expect(disabled('input[name="new-title"]')).toBe(false));
  });

  it("keeps drafts when the plan leaves and re-enters the pause elsewhere", async () => {
    const server = hub(mission(), [task()]);
    await open();
    await type('input[name="title"]', "Kept title");
    await type('input[name="new-title"]', "Kept new task");

    server.detail.thread = mission({ status: "planning", paused_from_status: null, pause_reason: null });
    await reload();
    await vi.waitFor(() => expect(container.querySelector(".mission-editor")).toBeNull());
    server.detail.thread = mission({ plan_version: 3 });
    await reload();
    await vi.waitFor(() => expect(container.querySelector(".mission-editor")).not.toBeNull());
    expect(field('input[name="title"]').value).toBe("Kept title");
    expect(field('input[name="new-title"]').value).toBe("Kept new task");
  });

  it("shows completion evidence and the result link while correcting the plan", async () => {
    const server = hub(mission(), [task({
      status: "done", result_message_id: "result", completed_run_id: "run",
      completed_by_worker_id: "peer", completed_adapter_kind: "codex", completed_model_id: "model-x",
    })]);
    server.detail.messages = [message("result", "Task finished", "Peer")];
    await open();
    const row = container.querySelector<HTMLElement>('[data-task-id="t1"]')!;
    expect(row.textContent).toContain("Completed by @peer · codex · model-x");
    expect(row.textContent).toContain("Show result");
  });

  it("keeps plan drafts while run history and the timeline move within the open mission", async () => {
    await signInWithHumanToken("test-mission", async () => ADMIN);
    const thread = mission({ created_by: "admin" });
    const root = {
      message_id: "question", room_id: "general", thread_id: null, seq_id: 1, sender_type: "human",
      sender_id: "admin", sender_display_name: "Admin", body_md: "Audit", attachments: [],
      created_at: "2026-12-22T09:00:00Z",
    };
    rooms.value = [{
      room_id: "general", name: "general", description: "", leader_type: "none", leader_id: null,
      turn_budget: 6, auto_turn_count: 0, kill_switch: false, ambient_worker_count: 0, ambient_worker_ids: [],
    }];
    activeRoomId.value = "general";
    timelines.value = { general: {
      messages: [root as never], loaded: true, loading: false, loadingOlder: false, hasMore: false,
      oldestCursor: null, lastRoomSeq: 1, stale: false, staleEpoch: 0, resyncCursor: null,
      resyncInProgress: false, resyncError: null, jumpFocusWindow: null,
    } };
    vi.stubGlobal("fetch", vi.fn(async (url: RequestInfo | URL) => {
      const path = String(url);
      if (path.includes("/workers/chair/runs")) {
        return Response.json({ has_more: false, next_before_run_id: null, runs: [{
          run_id: "run", worker_id: "chair", generation: 1, adapter_kind: "claude_code", model_id: "model",
          room_id: "general", thread_id: "m1", trigger_kind: "mission", status: "succeeded",
          trigger_message_id: null, trigger_message_seq_id: null, result_message_id: "result",
          result_message_seq_id: 2, prompt_preview: "Audit", duration_ms: null, input_tokens: null,
          output_tokens: null, suppressed_no_reply: false, error_message: null,
          created_at: "2026-12-22T09:00:00Z", started_at: null, finished_at: null,
        }] });
      }
      if (path.endsWith("/rooms/general/threads")) return Response.json({ threads: [thread] });
      if (path.includes("/threads/m1")) {
        return Response.json({
          thread, tasks: [task()], root_message: root, messages: [message("result", "Planning notes")],
        });
      }
      return Response.json({ messages: [], has_more: false, next_seq: null });
    }));
    const scroll = vi.fn();
    Element.prototype.scrollIntoView = scroll;
    await act(async () => render(h(Workspace, {}), container));
    const card = () => container.querySelector<HTMLButtonElement>(".thread-link")!;
    await vi.waitFor(() => expect(card()).not.toBeNull());
    await act(async () => card().click());
    await vi.waitFor(() => expect(field('input[name="title"]')).not.toBeNull());
    await type('input[name="title"]', "Unsaved title");
    await type('input[name="new-title"]', "Unsaved task");

    await act(async () => openWorkerHistory("chair"));
    const jump = () => Array.from(container.querySelectorAll("button"))
      .find((entry) => entry.textContent?.includes("Jump to Result"));
    await vi.waitFor(() => expect(jump()).toBeDefined());
    await act(async () => jump()!.click());
    await vi.waitFor(() => expect(scroll.mock.contexts.map((element) => (element as Element).id))
      .toContain("thread-msg-result"));
    expect(field('input[name="title"]').value).toBe("Unsaved title");
    expect(field('input[name="new-title"]').value).toBe("Unsaved task");

    await act(async () => card().click());
    expect(field('input[name="title"]').value).toBe("Unsaved title");
    expect(field('input[name="new-title"]').value).toBe("Unsaved task");
  });

  it("reads the thread again when a result is requested after a failed load", async () => {
    const server = hub(mission(), [task()]);
    server.detail.messages = [message("result", "Planning notes")];
    const fetchMock = vi.mocked(fetch);
    const read = fetchMock.getMockImplementation()!;
    let fail = true;
    fetchMock.mockImplementation((url, init) => fail
      ? Promise.resolve(Response.json({ error: { code: "ERR_INTERNAL", message: "First load failed" } }, { status: 500 }))
      : read(url, init));
    const scroll = vi.fn();
    Element.prototype.scrollIntoView = scroll;
    const panel = (focusMessageId: string | null) =>
      h(ParallelAskThread, { key: "m1", threadId: "m1", focusMessageId, onClose: vi.fn() });
    await act(async () => render(panel(null), container));
    await vi.waitFor(() => expect(container.textContent).toContain("First load failed"));

    fail = false;
    await act(async () => render(panel("result"), container));
    await vi.waitFor(() => expect(container.querySelector(".mission-thread")).not.toBeNull());
    await vi.waitFor(() => expect(scroll.mock.contexts.map((element) => (element as Element).id))
      .toContain("thread-msg-result"));
    expect(container.textContent).not.toContain("First load failed");
  });

  it("follows later plan changes in fields that are no longer edited", async () => {
    const server = hub(mission(), [task()]);
    await open();
    await type('input[name="title"]', "Changed and then reverted");
    await type('input[name="title"]', "Check inputs");
    await type('textarea[name="description"]', "Saved elsewhere");
    server.detail.tasks = [task({ description: "Saved elsewhere" })];
    server.detail.thread = mission({ plan_version: 3 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Plan v3"));

    server.detail.thread = mission({ status: "planning", paused_from_status: null, pause_reason: null });
    await reload();
    await vi.waitFor(() => expect(container.querySelector(".mission-editor")).toBeNull());
    server.detail.tasks = [task({ title: "Chair title", description: "Chair text" })];
    server.detail.thread = mission({ plan_version: 4 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Plan v4"));
    expect(field('input[name="title"]').value).toBe("Chair title");
    expect(field('textarea[name="description"]').value).toBe("Chair text");
    expect(button("Discard edits")).toBeUndefined();
  });

  it("keeps what is typed into a task while it is being saved", async () => {
    const server = hub(mission(), [task()]);
    let release!: (response: Response) => void;
    server.reply = () => new Promise<Response>((resolve) => { release = resolve; });
    await open();
    await type('input[name="title"]', "First");
    await click("Save task");
    // Typing the old text again is a new edit once the save lands.
    await type('input[name="title"]', "Check inputs");
    server.detail.tasks = [task({ title: "First" })];
    await act(async () => release(Response.json({})));
    await vi.waitFor(() => expect(button("Discard edits")).toBeDefined());
    expect(field('input[name="title"]').value).toBe("Check inputs");
  });

  it("does not carry drafts to another mission", async () => {
    const server = hub(mission(), [task()]);
    await open();
    await type('input[name="title"]', "Draft for the first mission");
    await type('input[name="new-title"]', "Another draft");
    server.detail.thread = mission({ thread_id: "m2" });
    await open("m2");
    await vi.waitFor(() => expect(field('input[name="title"]')).not.toBeNull());
    expect(field('input[name="title"]').value).toBe("Check inputs");
    expect(field('input[name="new-title"]').value).toBe("");
  });
});

describe("plan approval", () => {
  const awaiting = (patch: Partial<ThreadDto> = {}) => mission({
    status: "awaiting_approval", paused_from_status: null, pause_reason: null, ...patch,
  });

  it("sends each decision with the reviewed version and shows the earlier approval", async () => {
    const server = hub(awaiting({
      plan_version: 4, approved_plan_version: 2, approved_by_display_name: "Admin", approved_at: "2026-12-22T09:00:00Z",
    }), [task()]);
    await open();
    expect(container.textContent).toContain("Previous approval: Admin · v2 · ");
    await type('textarea[placeholder^="Optional"]', "Split the first task");
    await reload();
    expect(field('textarea[placeholder^="Optional"]').value).toBe("Split the first task");

    await click("Approve plan v4 and start");
    await click("Request changes");
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    await click("Cancel mission");
    confirm.mockReturnValue(true);
    await click("Cancel mission");

    expect(server.commands.map((c) => c.body)).toEqual([
      { expected_plan_version: 4, action: "approve" },
      { expected_plan_version: 4, action: "revise", note: "Split the first task" },
      { expected_plan_version: 4, action: "cancel" },
    ]);
    expect(server.commands.every((c) => c.path === "/api/v1/threads/m1/approve")).toBe(true);

    server.detail.thread = awaiting({
      status: "executing", plan_version: 4, approved_plan_version: 4,
      approved_by_display_name: "Alice", approved_at: "2026-12-22T10:00:00Z",
    });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Approved: Alice · v4 · "));
    expect(container.textContent).not.toContain("Timer paused");
  });

  it("signs out when a decision is rejected as unauthenticated", async () => {
    const server = hub(awaiting(), [task()]);
    server.reply = () => new Response(null, { status: 401 });
    await open();
    await click("Approve plan v2 and start");
    await vi.waitFor(() => expect(me.value).toBeNull());
  });
});

describe("mission progress", () => {
  const running = (patch: Partial<ThreadDto> = {}) => mission({
    status: "executing", paused_from_status: null, pause_reason: null,
    deadline_at: new Date(Date.now() + 90_000).toISOString(), ...patch,
  });

  it("follows checklist, stream and conclusion updates", async () => {
    const server = hub(running(), [task()]);
    await open();
    expect(container.textContent).toContain("executing · Turns 1/20 · Chair @chair");
    expect(container.querySelector('[role="timer"]')?.textContent).toContain("left");
    expect(container.textContent).toContain("Checklist · 0/1 done");

    await act(async () => handleWsFrame({
      type: "message.stream_delta",
      payload: { run_id: "run", thread_id: "m1", worker_id: "peer", delta: "Live progress" },
    }, false));
    expect(container.querySelector(".mission-log")?.textContent).toContain("Live progress");

    server.detail.tasks = [
      task({
        status: "done", result_message_id: "result", completed_run_id: "run",
        completed_by_worker_id: "peer", completed_adapter_kind: "codex", completed_model_id: "model-x",
      }),
      task({ task_id: "t2", seq: 2, title: "Signed off", status: "done" }),
    ];
    server.detail.messages = [message("result", "Task finished", "Peer")];
    await act(async () => handleWsFrame({
      type: "worker_run.updated",
      payload: { run_id: "run", thread_id: "m1", trigger_kind: "mission", status: "succeeded" },
    }, false));
    await vi.waitFor(() => expect(container.textContent).toContain("Checklist · 2/2 done"));
    expect(container.textContent).not.toContain("Live progress");
    expect(container.textContent).toContain("Completed by @peer · codex · model-x");
    expect(container.textContent).toContain("Completed manually");
    const scroll = vi.fn();
    container.querySelector<HTMLElement>("#thread-msg-result")!.scrollIntoView = scroll;
    await click("Show result");
    expect(scroll).toHaveBeenCalled();

    server.detail.thread = running({
      status: "completed", conclusion_message_id: "pin", conclusion_fallback: true,
    });
    server.detail.messages.push(message("pin", "Progress report", "Hub"));
    await act(async () => handleWsFrame({ type: "thread.updated", payload: server.detail.thread }, false));
    await vi.waitFor(() => expect(container.textContent).toContain("Hub fallback"));
    expect(container.querySelector(".mission-conclusion")?.textContent).toContain("Progress report");
    expect(container.querySelectorAll("#thread-msg-pin")).toHaveLength(1);
    expect(container.querySelector('[role="timer"]')).toBeNull();
  });

  it("drops a reload that resolves after a newer one", async () => {
    const server = hub(running(), [task()]);
    server.detail.thread = awaitingThread();
    await open();
    let release!: (response: Response) => void;
    const stale = structuredClone(server.detail);
    const fetchMock = vi.mocked(fetch);
    const read = fetchMock.getMockImplementation()!;
    // The command's own reload is held back while a later live update reloads first.
    let held = false;
    fetchMock.mockImplementation((url, init) => {
      if (!held && (!init?.method || init.method === "GET")) {
        held = true;
        return new Promise<Response>((resolve) => { release = resolve; });
      }
      return read(url, init);
    });
    await click("Approve plan v2 and start");
    await vi.waitFor(() => expect(held).toBe(true));
    server.detail.thread = running({ used_turns: 7 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Turns 7/20"));
    await act(async () => {
      release(Response.json(stale));
      // The body is parsed asynchronously, so give a wrong overwrite the chance to happen.
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    expect(container.textContent).toContain("Turns 7/20");
  });

  it("keeps a newer load failure when an older reload succeeds late", async () => {
    const server = hub(running(), [task()]);
    server.detail.thread = awaitingThread();
    await open();
    let release!: (response: Response) => void;
    const late = structuredClone(server.detail);
    late.thread = running({ used_turns: 3 });
    let gets = 0;
    const fetchMock = vi.mocked(fetch);
    const read = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((url, init) => {
      if (init?.method && init.method !== "GET") return read(url, init);
      gets += 1;
      if (gets === 1) return new Promise<Response>((resolve) => { release = resolve; });
      return Promise.resolve(Response.json({ error: { code: "ERR_INTERNAL", message: "Latest load failed" } }, { status: 500 }));
    });
    await click("Approve plan v2 and start");
    await vi.waitFor(() => expect(gets).toBe(1));
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Latest load failed"));
    await act(async () => {
      release(Response.json(late));
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    expect(container.textContent).toContain("Latest load failed");
    expect(container.textContent).not.toContain("Turns 3/20");
  });

  it("counts a save as confirmed when an older reload fails after a newer one succeeded", async () => {
    const server = hub(mission(), [task()]);
    await open();
    let release!: (response: Response) => void;
    let gets = 0;
    const fetchMock = vi.mocked(fetch);
    const read = fetchMock.getMockImplementation()!;
    fetchMock.mockImplementation((url, init) => {
      if (init?.method && init.method !== "GET") return read(url, init);
      gets += 1;
      if (gets === 1) return new Promise<Response>((resolve) => { release = resolve; });
      return read(url, init);
    });
    await type('input[name="title"]', "Saved title");
    await click("Save task");
    await vi.waitFor(() => expect(gets).toBe(1));
    server.detail.tasks = [task({ title: "Saved title" })];
    server.detail.thread = mission({ plan_version: 3 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Plan v3"));
    await act(async () => {
      release(Response.json({ error: { code: "ERR_INTERNAL", message: "Old load failed" } }, { status: 500 }));
      await new Promise((resolve) => setTimeout(resolve, 20));
    });
    expect(container.textContent).not.toContain("Old load failed");

    server.detail.tasks = [task({ title: "Changed by someone else" })];
    server.detail.thread = mission({ plan_version: 4 });
    await reload();
    await vi.waitFor(() => expect(container.textContent).toContain("Plan v4"));
    expect(field('input[name="title"]').value).toBe("Changed by someone else");
  });

  const awaitingThread = () => mission({ status: "awaiting_approval", paused_from_status: null, pause_reason: null });
});
