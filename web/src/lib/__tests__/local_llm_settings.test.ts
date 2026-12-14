// @vitest-environment jsdom
import { h, render } from "preact";
import { act } from "preact/test-utils";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { LocalLlmSettings } from "../../components/LocalLlmSettings";
import { me } from "../../state/store";

let root: HTMLElement;
const fetchMock = vi.fn();
const ok = () => Promise.resolve(Response.json([]));

function button(text: string) {
  const found = Array.from(root.querySelectorAll("button")).find((item) => item.textContent === text);
  if (!found) throw new Error(`Missing button: ${text}`);
  return found;
}

async function input(selector: string, value: string) {
  await act(async () => {
    const field = root.querySelector<HTMLInputElement>(selector)!;
    field.value = value;
    field.dispatchEvent(new Event("input", { bubbles: true }));
  });
}

beforeEach(async () => {
  vi.useFakeTimers();
  vi.stubGlobal("fetch", fetchMock.mockReset().mockImplementation(ok));
  Object.defineProperty(HTMLDialogElement.prototype, "showModal", {
    value() { this.open = true; }, configurable: true,
  });
  me.value = { human_id: "admin", display_name: "Admin", role: "admin" };
  root = document.body.appendChild(document.createElement("main"));
  await act(async () => { render(h(LocalLlmSettings, {}), root); });
  await act(async () => { await vi.advanceTimersByTimeAsync(0); });
  await act(async () => { button("LLM settings").click(); });
  await act(async () => { await vi.advanceTimersByTimeAsync(0); });
});

afterEach(() => {
  render(null, root);
  root.remove();
  me.value = null;
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

it("signs out on a revoked session and stops polling", async () => {
  fetchMock.mockResolvedValueOnce(new Response(null, { status: 401 }));
  await act(async () => { await vi.advanceTimersByTimeAsync(2500); });
  expect(me.value).toBeNull();
  expect(root.querySelector("dialog")).toBeNull();
  const calls = fetchMock.mock.calls.length;
  await act(async () => { await vi.advanceTimersByTimeAsync(5000); });
  expect(fetchMock).toHaveBeenCalledTimes(calls);
});

it("rejects fractional and out-of-range token counts before checking the connection", async () => {
  await act(async () => { button("Add model worker").click(); });
  await input("input[list]", "test-model");
  const calls = fetchMock.mock.calls.length;
  for (const value of ["12.5", "-1", "0", "2147483648"]) {
    await input("input[type=number]", value);
    await act(async () => { button("Check connection").click(); });
    expect(root.querySelector("[role=alert]")?.textContent).toContain("whole number");
  }
  expect(fetchMock).toHaveBeenCalledTimes(calls);
});

it("blocks Close and Escape until a check finishes", async () => {
  await act(async () => { button("Add model worker").click(); });
  await input("input[list]", "test-model");
  let finish!: (response: Response) => void;
  fetchMock.mockImplementationOnce(() => new Promise<Response>((resolve) => { finish = resolve; }));
  await act(async () => { button("Check connection").click(); });
  expect(button("Close").disabled).toBe(true);
  const event = new Event("cancel", { cancelable: true });
  root.querySelector("dialog")!.dispatchEvent(event);
  expect(event.defaultPrevented).toBe(true);
  await act(async () => { finish(Response.json({ ok: true })); await vi.advanceTimersByTimeAsync(0); });
  expect(button("Close").disabled).toBe(false);
  expect(button("Save and start").disabled).toBe(false);
});
