// @vitest-environment jsdom
import { h, render } from "preact";
import { act } from "preact/test-utils";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AmbientSettings } from "../../components/AmbientSettings";
import { WorkersPanel } from "../../components/WorkersPanel";
import { Workspace } from "../../components/Workspace";
import {
  activeRoomId,
  handleWsFrame,
  me,
  rooms,
  subscribeAmbientUpdates,
  workers,
} from "../../state/store";
import type { AmbientWorkerDto, HumanIdentity, RoomSummary, WorkerSummary } from "../../types";
import {
  ambientFormValues,
  buildAmbientRequest,
  validateAmbientForm,
} from "../ambient";
import { deleteAmbientWorker, listAmbientWorkers, putAmbientWorker } from "../api";

const ADMIN: HumanIdentity = { human_id: "admin", display_name: "Admin", role: "admin" };
const fetchMock = vi.fn<(url: string, init?: RequestInit) => Promise<Response>>();

function room(room_id: string, ids: string[] = []): RoomSummary {
  return {
    room_id, name: room_id, description: "", leader_type: "none", leader_id: null,
    turn_budget: 6, auto_turn_count: 0, kill_switch: false,
    ambient_worker_count: ids.length, ambient_worker_ids: ids,
  };
}

function worker(worker_id: string, mode: WorkerSummary["mode"] = "daemon"): WorkerSummary {
  return {
    worker_id, display_name: worker_id, mode, status: "idle", adapter_kind: "codex",
    model_id: "m", host_name: "host", os_info: "linux", active_generation: 1,
    context_pct: null, context_metric_kind: null, skills: [], handoff_requested: false,
  } as unknown as WorkerSummary;
}

function binding(worker_id: string, patch: Partial<AmbientWorkerDto> = {}): AmbientWorkerDto {
  return {
    room_id: "general", worker_id, display_name: `Name ${worker_id}`, enabled: true,
    listen_worker_messages: false, debounce_ms: 1500, cooldown_sec: 15, interjection_policy_md: "",
    last_triggered_at: null, updated_by_human_id: "admin", updated_at: "2026-12-22T00:00:00Z",
    ...patch,
  };
}

const list = (workersList: AmbientWorkerDto[], room_id = "general") =>
  Response.json({ room_id, workers: workersList });

function deferred() {
  let resolve!: (response: Response) => void;
  const promise = new Promise<Response>((done) => { resolve = done; });
  return { promise, resolve };
}

beforeEach(() => {
  vi.stubGlobal("fetch", fetchMock.mockReset());
  Object.defineProperty(HTMLDialogElement.prototype, "showModal", {
    value(this: HTMLDialogElement) { this.open = true; }, configurable: true,
  });
});

afterEach(() => {
  me.value = null;
  rooms.value = [];
  workers.value = [];
  activeRoomId.value = "general";
  vi.unstubAllGlobals();
});

describe("ambient listener API", () => {
  it("reads, writes and removes bindings on the room route", async () => {
    fetchMock.mockImplementation(async () => list([]));
    await listAmbientWorkers("a/b");
    await putAmbientWorker("general", { worker_id: "alpha", enabled: false });
    await deleteAmbientWorker("general", "a b&c");
    expect(fetchMock.mock.calls.map(([url, init]) => [init?.method ?? "GET", url, init?.body])).toEqual([
      ["GET", "/api/v1/admin/rooms/a%2Fb/ambient-workers", undefined],
      ["PUT", "/api/v1/admin/rooms/general/ambient-workers", '{"worker_id":"alpha","enabled":false}'],
      ["DELETE", "/api/v1/admin/rooms/general/ambient-workers?worker_id=a+b%26c", undefined],
    ]);
  });
});

describe("ambient form rules", () => {
  const check = (patch: Parameters<typeof ambientFormValues>[0], others: AmbientWorkerDto[] = []) =>
    validateAmbientForm("alpha", ambientFormValues(patch), others);

  it("accepts the range limits and rejects values outside them", () => {
    for (const debounce_ms of ["500", "10000"]) expect(check({ debounce_ms })).toBeNull();
    for (const debounce_ms of ["", "499", "10001", "600.5"]) expect(check({ debounce_ms })).toContain("Debounce");
    for (const cooldown_sec of ["5", "300"]) expect(check({ cooldown_sec })).toBeNull();
    for (const cooldown_sec of ["", "4", "301"]) expect(check({ cooldown_sec })).toContain("Cooldown");
    expect(validateAmbientForm("", ambientFormValues({}), [])).toContain("worker");
  });

  it("limits the policy by UTF-8 bytes rather than characters", () => {
    expect(check({ interjection_policy_md: "a".repeat(8192) })).toBeNull();
    expect(check({ interjection_policy_md: "한".repeat(2731) })).toContain("8192 bytes");
  });

  it("allows at most three enabled listeners, not counting the edited one", () => {
    const full = [binding("b"), binding("c"), binding("d")];
    expect(check({}, full)).toContain("At most 3");
    expect(check({ enabled: false }, full)).toBeNull();
    expect(check({}, [binding("alpha"), binding("b"), binding("c")])).toBeNull();
  });

  it("sends only edited fields for a stored binding and every shown value otherwise", () => {
    const draft = { cooldown_sec: "30" };
    const values = ambientFormValues(draft, binding("alpha", { debounce_ms: 900 }));
    expect(buildAmbientRequest("alpha", draft, values, true)).toEqual({ worker_id: "alpha", cooldown_sec: 30 });
    expect(buildAmbientRequest("alpha", draft, values, false)).toEqual({
      worker_id: "alpha", enabled: true, listen_worker_messages: false, debounce_ms: 900,
      cooldown_sec: 30, interjection_policy_md: "",
    });
  });
});

describe("ambient.updated in the store", () => {
  it("updates only that room and notifies subscribers", () => {
    rooms.value = [room("general"), room("dev")];
    const seen: (string | null)[] = [];
    const stop = subscribeAmbientUpdates((roomId) => seen.push(roomId));
    handleWsFrame({
      type: "ambient.updated",
      payload: { room_id: "dev", ambient_worker_count: 2, ambient_worker_ids: ["a", "b"] },
    }, false);
    stop();
    expect(rooms.value[0]).toEqual(room("general"));
    expect(rooms.value[1]).toEqual(room("dev", ["a", "b"]));
    expect(seen).toEqual(["dev"]);
  });

  it("marks the current room's listeners on the worker cards and follows updates", async () => {
    me.value = { ...ADMIN, role: "member" };
    rooms.value = [room("general", ["alpha"])];
    workers.value = [worker("alpha"), worker("beta")];
    const root = document.body.appendChild(document.createElement("div"));
    const listening = () => Array.from(root.querySelectorAll(".worker-card"))
      .filter((card) => card.textContent?.includes("Listening"))
      .map((card) => card.querySelector("strong")?.textContent);
    try {
      await act(async () => { render(h(WorkersPanel, { onMentionInserted: undefined }), root); });
      expect(listening()).toEqual(["@alpha"]);
      expect(root.textContent).not.toContain("Ambient");
      await act(async () => handleWsFrame({
        type: "ambient.updated",
        payload: { room_id: "general", ambient_worker_count: 1, ambient_worker_ids: ["beta"] },
      }, false));
      expect(listening()).toEqual(["@beta"]);
    } finally {
      render(null, root);
      root.remove();
    }
  });
});

describe("timeline", () => {
  it("marks only messages posted without being addressed", async () => {
    me.value = ADMIN;
    rooms.value = [room("general")];
    const message = (message_id: string, seq_id: number) => ({
      message_id, seq_id, room_id: "general", thread_id: null, sender_type: "worker",
      sender_id: "alpha", sender_display_name: "Alpha", body_md: message_id, attachments: [],
      created_at: "2026-12-22T00:00:00Z",
    });
    fetchMock.mockImplementation(async (url) => Response.json(url.includes("/messages")
      ? { messages: [message("asked", 1), { ...message("chimed", 2), is_interjection: true }], has_more: false }
      : { threads: [], workers: [], locks: [], waiters: [] }));
    const root = document.body.appendChild(document.createElement("div"));
    Element.prototype.scrollIntoView = vi.fn();
    try {
      await act(async () => { render(h(Workspace, {}), root); });
      await act(async () => {
        for (const payload of [message("asked", 1), { ...message("chimed", 2), is_interjection: true }]) {
          handleWsFrame({ type: "message.created", payload } as Parameters<typeof handleWsFrame>[0], false);
        }
      });
      const marked = () => Array.from(root.querySelectorAll<HTMLElement>("[data-message-id]"))
        .map((row) => [row.dataset.messageId, row.textContent?.includes("Interjection")]);
      await vi.waitFor(() => expect(marked()).toEqual([["asked", false], ["chimed", true]]));
    } finally {
      render(null, root);
      root.remove();
    }
  });
});

describe("ambient listener dialog", () => {
  let root: HTMLElement;
  let stored: AmbientWorkerDto[];

  const serve = async (url: string) =>
    list(url.includes("/dev/") ? [binding("dev-bot", { room_id: "dev" })] : stored,
      url.includes("/dev/") ? "dev" : "general");

  function button(text: string) {
    const found = Array.from(root.querySelectorAll("button")).find((item) => item.textContent === text);
    if (!found) throw new Error(`Missing button: ${text}`);
    return found;
  }

  const field = <T extends HTMLElement = HTMLInputElement>(name: string) =>
    root.querySelector<T>(`[name=${name}]`)!;
  const flush = () => act(async () => { await new Promise((done) => setTimeout(done, 0)); });
  const click = async (text: string) => { await act(async () => { button(text).click(); }); await flush(); };

  async function type(name: string, value: string) {
    await act(async () => {
      const input = field<HTMLInputElement | HTMLTextAreaElement>(name);
      input.value = value;
      input.dispatchEvent(new Event("input", { bubbles: true }));
    });
  }

  async function ambientUpdated() {
    await act(async () => handleWsFrame({
      type: "ambient.updated",
      payload: { room_id: "general", ambient_worker_count: 1, ambient_worker_ids: ["alpha"] },
    }, false));
    await flush();
  }

  const puts = () => fetchMock.mock.calls
    .filter(([, init]) => init?.method === "PUT")
    .map(([, init]) => JSON.parse(String(init?.body)) as Record<string, unknown>);

  beforeEach(async () => {
    stored = [binding("alpha")];
    fetchMock.mockImplementation(serve);
    me.value = ADMIN;
    rooms.value = [room("general", ["alpha"]), room("dev", ["dev-bot"])];
    workers.value = [worker("alpha"), worker("beta"), worker("tool", "mcp_only")];
    root = document.body.appendChild(document.createElement("main"));
    await act(async () => { render(h(AmbientSettings, {}), root); });
  });

  afterEach(() => {
    render(null, root);
    root.remove();
  });

  it("is not offered to members", async () => {
    await act(async () => { me.value = { ...ADMIN, role: "member" }; });
    expect(root.textContent).toBe("");
    expect(fetchMock).not.toHaveBeenCalled();
  });

  it("offers only unbound daemon workers and saves a new binding with its defaults", async () => {
    await click("Ambient");
    expect(root.querySelector(".ambient-gauge")?.textContent).toBe("1 / 3 enabled");
    await click("Add listener");
    const select = root.querySelector("select")!;
    expect(Array.from(select.options).map((option) => option.value)).toEqual(["", "beta"]);
    await click("Save");
    expect(root.querySelector("[role=alert]")?.textContent).toContain("Choose a worker");
    await act(async () => {
      select.value = "beta";
      select.dispatchEvent(new Event("change", { bubbles: true }));
    });
    expect(field("listen_worker_messages").checked).toBe(false);
    await click("Save");
    expect(puts()).toEqual([{
      worker_id: "beta", enabled: true, listen_worker_messages: false,
      debounce_ms: 1500, cooldown_sec: 15, interjection_policy_md: "",
    }]);
    expect(root.querySelector("form")).toBeNull();
  });

  it("keeps typed edits across live updates and sends only those", async () => {
    await click("Ambient");
    await click("Edit");
    expect(document.activeElement).toBe(field("enabled"));
    await type("interjection_policy_md", "Only on build failures");
    await type("debounce_ms", "2000");
    stored = [binding("alpha", { cooldown_sec: 60, debounce_ms: 700 })];
    await ambientUpdated();
    await act(async () => { rooms.value = rooms.value.map((item) => ({ ...item })); me.value = { ...ADMIN }; });
    expect(field<HTMLTextAreaElement>("interjection_policy_md").value).toBe("Only on build failures");
    expect(field("debounce_ms").value).toBe("2000");
    expect(field("cooldown_sec").value).toBe("60");
    await click("Save");
    expect(puts()).toEqual([
      { worker_id: "alpha", interjection_policy_md: "Only on build failures", debounce_ms: 2000 },
    ]);
  });

  it("does not send an invalid value and keeps the form on a server error", async () => {
    await click("Ambient");
    await click("Edit");
    await type("cooldown_sec", "4");
    await click("Save");
    expect(root.querySelector("form [role=alert]")?.textContent).toContain("Cooldown");
    expect(puts()).toEqual([]);
    await type("cooldown_sec", "20");
    fetchMock.mockImplementationOnce(async () => Response.json(
      { error: { code: "ERR_VALIDATION", message: "Too many enabled listeners." } }, { status: 400 },
    ));
    await click("Save");
    expect(root.textContent).toContain("Too many enabled listeners.");
    expect(field("cooldown_sec").value).toBe("20");
  });

  it("warns when the edited binding was removed and saves everything shown", async () => {
    await click("Ambient");
    await click("Edit");
    await type("cooldown_sec", "30");
    stored = [];
    await ambientUpdated();
    expect(root.textContent).toContain("This listener was removed.");
    await click("Save");
    expect(puts()[0]).toMatchObject({ worker_id: "alpha", cooldown_sec: 30, debounce_ms: 1500 });
  });

  it("asks before removing", async () => {
    await click("Ambient");
    await click("Remove");
    expect(document.activeElement).toBe(button("Cancel"));
    expect(fetchMock.mock.calls.some(([, init]) => init?.method === "DELETE")).toBe(false);
    stored = [];
    await click("Remove listener");
    expect(fetchMock.mock.calls.some(([url, init]) => init?.method === "DELETE" && url.endsWith("?worker_id=alpha"))).toBe(true);
    expect(root.textContent).toContain("No listeners in this room yet.");
  });

  it("ignores a list that arrives after a newer one", async () => {
    await click("Ambient");
    const slow = deferred();
    fetchMock.mockImplementationOnce(() => slow.promise);
    await ambientUpdated();
    stored = [binding("beta")];
    await ambientUpdated();
    await act(async () => { slow.resolve(list([binding("alpha")])); });
    await flush();
    expect(root.textContent).toContain("Name beta");
    expect(root.textContent).not.toContain("Name alpha");
  });

  it("keeps the newest error when an older list arrives late", async () => {
    await click("Ambient");
    const slow = deferred();
    fetchMock.mockImplementationOnce(() => slow.promise);
    await ambientUpdated();
    fetchMock.mockImplementationOnce(async () => Response.json(
      { error: { code: "ERR_INTERNAL", message: "Hub storage failed." } }, { status: 500 },
    ));
    await ambientUpdated();
    expect(root.textContent).toContain("Hub storage failed.");
    await act(async () => { slow.resolve(list([binding("beta")])); });
    await flush();
    expect(root.textContent).toContain("Hub storage failed.");
    expect(root.textContent).toContain("Name alpha");
    await click("Retry");
    expect(root.textContent).not.toContain("Hub storage failed.");
  });

  it("never shows one room's slow response under another room", async () => {
    const slow = deferred();
    fetchMock.mockImplementationOnce(() => slow.promise);
    await click("Ambient");
    await act(async () => { activeRoomId.value = "dev"; });
    await flush();
    expect(root.querySelector("dialog")).toBeNull();
    await click("Ambient");
    await act(async () => { slow.resolve(list([binding("alpha")])); });
    await flush();
    expect(root.textContent).toContain("Name dev-bot");
    expect(root.textContent).not.toContain("Name alpha");
  });

  it("drops a slow save that finishes after switching rooms", async () => {
    await click("Ambient");
    const slow = deferred();
    fetchMock.mockImplementationOnce(() => slow.promise);
    await click("Disable");
    await act(async () => { activeRoomId.value = "dev"; });
    await flush();
    await click("Ambient");
    await act(async () => { slow.resolve(list([binding("alpha", { enabled: false })])); });
    await flush();
    expect(root.textContent).toContain("Name dev-bot");
    expect(root.textContent).not.toContain("Name alpha");
    expect(button("Close").disabled).toBe(false);
  });

  it("holds Close and Escape while saving, then returns focus to its button", async () => {
    await click("Ambient");
    const slow = deferred();
    fetchMock.mockImplementationOnce(() => slow.promise);
    await click("Disable");
    expect(button("Close").disabled).toBe(true);
    const held = new Event("cancel", { cancelable: true });
    root.querySelector("dialog")!.dispatchEvent(held);
    expect(held.defaultPrevented).toBe(true);
    await act(async () => { slow.resolve(list([binding("alpha", { enabled: false })])); });
    await flush();
    await click("Close");
    expect(root.querySelector("dialog")).toBeNull();
    expect(document.activeElement).toBe(button("Ambient"));
  });

  it("signs out on a revoked session", async () => {
    fetchMock.mockImplementation(async () => new Response(null, { status: 401 }));
    await click("Ambient");
    expect(me.value).toBeNull();
    expect(root.querySelector("dialog")).toBeNull();
  });
});
