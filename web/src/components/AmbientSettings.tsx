import { useEffect, useRef, useState } from "preact/hooks";
import {
  AMBIENT_COOLDOWN_SEC,
  AMBIENT_DEBOUNCE_MS,
  AMBIENT_MAX_ENABLED,
  AMBIENT_POLICY_MAX_BYTES,
  ambientFormValues,
  buildAmbientRequest,
  utf8ByteLength,
  validateAmbientForm,
  type AmbientDraft,
} from "../lib/ambient";
import { deleteAmbientWorker, listAmbientWorkers, putAmbientWorker } from "../lib/api";
import { activeRoom, me, subscribeAmbientUpdates, withSecondaryAuth, workers } from "../state/store";
import type { AmbientWorkerDto, AmbientWorkersResponse, PutAmbientWorkerRequest } from "../types";

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "The ambient listener request failed.";
}

/** Admin entry point for the current room's ambient listeners (`SCR-004`, `FR-020`). */
export function AmbientSettings() {
  const [openRoomId, setOpenRoomId] = useState<string | null>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const restoreFocus = useRef(false);
  const admin = me.value?.role === "admin";
  const room = activeRoom.value;
  const roomId = room?.room_id;

  useEffect(() => {
    if (openRoomId !== null && (openRoomId !== roomId || !admin)) setOpenRoomId(null);
  }, [openRoomId, roomId, admin]);

  // The trigger cannot take focus until the modal dialog has left the document.
  useEffect(() => {
    if (openRoomId === null && restoreFocus.current) {
      restoreFocus.current = false;
      trigger.current?.focus();
    }
  }, [openRoomId]);

  if (!admin || !room) return null;
  return (
    <>
      <button
        ref={trigger}
        class="btn btn-ghost btn-sm"
        type="button"
        title={`Ambient listeners for #${room.name}`}
        onClick={() => setOpenRoomId(room.room_id)}
      >
        Ambient
      </button>
      {openRoomId === room.room_id && (
        <AmbientDialog
          key={room.room_id}
          roomId={room.room_id}
          roomName={room.name}
          onClose={() => {
            restoreFocus.current = true;
            setOpenRoomId(null);
          }}
        />
      )}
    </>
  );
}

function AmbientDialog({ roomId, roomName, onClose }: {
  roomId: string;
  roomName: string;
  onClose: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [bindings, setBindings] = useState<AmbientWorkerDto[] | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  // `""` is the form for a new binding.
  const [editing, setEditing] = useState<string | null>(null);
  const [removing, setRemoving] = useState<string | null>(null);
  const keepButton = useRef<HTMLButtonElement>(null);
  const closed = useRef(new AbortController());
  // Orders responses, failures included, so that an older list never replaces a newer outcome.
  const issued = useRef(0);
  const applied = useRef(0);

  async function load() {
    const request = ++issued.current;
    const { signal } = closed.current;
    try {
      const response = await withSecondaryAuth(listAmbientWorkers(roomId, signal));
      if (signal.aborted || request <= applied.current || response.room_id !== roomId) return;
      applied.current = request;
      setBindings(response.workers);
      setLoadError(null);
    } catch (error) {
      if (signal.aborted || request <= applied.current) return;
      applied.current = request;
      setLoadError(errorMessage(error));
    }
  }

  useEffect(() => {
    dialog.current?.showModal();
    const unsubscribe = subscribeAmbientUpdates((changed) => {
      if (changed === null || changed === roomId) void load();
    });
    void load();
    return () => {
      unsubscribe();
      closed.current.abort();
    };
  }, []);

  // The confirmation replaces the focused button, so focus moves to its safe choice.
  useEffect(() => {
    if (removing !== null) keepButton.current?.focus();
  }, [removing]);

  async function change(request: () => Promise<AmbientWorkersResponse>) {
    const { signal } = closed.current;
    setBusy(true);
    setError(null);
    try {
      const response = await withSecondaryAuth(request());
      if (signal.aborted) return false;
      applied.current = ++issued.current;
      if (response.room_id === roomId) setBindings(response.workers);
      setLoadError(null);
      void load();
      return true;
    } catch (error) {
      if (!signal.aborted) {
        setError(errorMessage(error));
        void load();
      }
      return false;
    } finally {
      if (!signal.aborted) setBusy(false);
    }
  }

  const save = (body: PutAmbientWorkerRequest) => change(() => putAmbientWorker(roomId, body));

  async function remove(workerId: string) {
    if (await change(() => deleteAmbientWorker(roomId, workerId))) {
      setRemoving(null);
      setEditing((current) => (current === workerId ? null : current));
    }
  }

  const enabledCount = bindings?.filter((binding) => binding.enabled).length ?? 0;

  return (
    <dialog
      ref={dialog}
      class="modal-card ambient-dialog"
      aria-labelledby="ambient-settings-title"
      onClose={onClose}
      onCancel={(event) => { if (busy) event.preventDefault(); }}
    >
      <header class="modal-header">
        <h2 id="ambient-settings-title">Ambient listeners · #{roomName}</h2>
        <button class="btn btn-ghost btn-sm" type="button" disabled={busy} onClick={onClose}>Close</button>
      </header>
      <p class="muted small-note">
        Listeners read this room's main timeline without being mentioned and reply only when they have
        something to add.
      </p>

      {error && <p class="alert alert-error" role="alert">{error}</p>}
      {loadError && (
        <div class="alert alert-error" role="alert">
          {loadError}{" "}
          <button class="btn btn-ghost btn-xs" type="button" onClick={() => void load()}>Retry</button>
        </div>
      )}

      {bindings === null ? (
        !loadError && <p class="muted">Loading listeners…</p>
      ) : (
        <>
          <div class="ctx-wrap">
            <div class="ctx-label">
              <span class="ambient-gauge">{enabledCount} / {AMBIENT_MAX_ENABLED} enabled</span>
            </div>
            <div class="ctx-bar" aria-hidden="true">
              <div
                class="ctx-fill"
                style={{ width: `${Math.min(100, (enabledCount / AMBIENT_MAX_ENABLED) * 100)}%` }}
              />
            </div>
          </div>

          {bindings.length === 0 ? (
            <p class="muted small-note">No listeners in this room yet.</p>
          ) : (
            <ul class="worker-list ambient-list" aria-label="Ambient listeners">
              {bindings.map((binding) => (
                <li key={binding.worker_id} class="worker-card">
                  <div class="ambient-row">
                    <strong>{binding.display_name}</strong>
                    <span class="muted">@{binding.worker_id}</span>
                    <span class={`badge ${binding.enabled ? "badge-ok" : "badge-muted"}`}>
                      {binding.enabled ? "Enabled" : "Disabled"}
                    </span>
                    {binding.listen_worker_messages && (
                      <span class="badge badge-warn">Hears workers</span>
                    )}
                  </div>
                  <span class="muted">
                    Debounce {binding.debounce_ms} ms · Cooldown {binding.cooldown_sec} s
                    {binding.last_triggered_at &&
                      ` · Last replied ${new Date(binding.last_triggered_at).toLocaleString()}`}
                  </span>
                  {removing === binding.worker_id ? (
                    <div class="ambient-actions" role="group" aria-label={`Remove @${binding.worker_id}`}>
                      <span>Remove @{binding.worker_id} and its settings?</span>
                      <button ref={keepButton} class="btn btn-ghost btn-xs" type="button" disabled={busy} onClick={() => setRemoving(null)}>
                        Cancel
                      </button>
                      <button class="btn btn-danger btn-xs" type="button" disabled={busy} onClick={() => void remove(binding.worker_id)}>
                        Remove listener
                      </button>
                    </div>
                  ) : (
                    <div class="ambient-actions">
                      <button class="btn btn-ghost btn-xs" type="button" disabled={busy || editing !== null} onClick={() => setEditing(binding.worker_id)}>
                        Edit
                      </button>
                      <button
                        class="btn btn-ghost btn-xs"
                        type="button"
                        disabled={busy || (!binding.enabled && enabledCount >= AMBIENT_MAX_ENABLED)}
                        onClick={() => void save({ worker_id: binding.worker_id, enabled: !binding.enabled })}
                      >
                        {binding.enabled ? "Disable" : "Enable"}
                      </button>
                      <button class="btn btn-ghost btn-xs" type="button" disabled={busy} onClick={() => setRemoving(binding.worker_id)}>
                        Remove
                      </button>
                    </div>
                  )}
                </li>
              ))}
            </ul>
          )}

          {editing === null ? (
            <button class="btn btn-primary btn-sm" type="button" disabled={busy} onClick={() => setEditing("")}>
              Add listener
            </button>
          ) : (
            <AmbientForm
              key={editing}
              editingId={editing}
              bindings={bindings}
              busy={busy}
              onSave={async (body) => {
                if (await save(body)) setEditing(null);
              }}
              onCancel={() => {
                setError(null);
                setEditing(null);
              }}
            />
          )}
        </>
      )}
    </dialog>
  );
}

function AmbientForm({ editingId, bindings, busy, onSave, onCancel }: {
  editingId: string;
  bindings: AmbientWorkerDto[];
  busy: boolean;
  onSave: (body: PutAmbientWorkerRequest) => void;
  onCancel: () => void;
}) {
  const [workerId, setWorkerId] = useState(editingId);
  const [draft, setDraft] = useState<AmbientDraft>({});
  const [problem, setProblem] = useState<string | null>(null);
  const form = useRef<HTMLFormElement>(null);
  const binding = bindings.find((item) => item.worker_id === workerId);
  const lastStored = useRef(binding);
  if (binding) lastStored.current = binding;
  const shown = binding ?? (lastStored.current?.worker_id === workerId ? lastStored.current : undefined);
  const values = ambientFormValues(draft, shown);
  const policyBytes = utf8ByteLength(values.interjection_policy_md);
  const candidates = workers.value.filter(
    (worker) => worker.worker_id === workerId ||
      (worker.mode === "daemon" && !bindings.some((item) => item.worker_id === worker.worker_id)),
  );

  // Also brings the form into view below a long list.
  useEffect(() => {
    form.current?.querySelector<HTMLElement>("select, input")?.focus();
  }, []);

  function edit(change: AmbientDraft) {
    setDraft((current) => ({ ...current, ...change }));
    setProblem(null);
  }

  return (
    <form
      ref={form}
      class="ambient-form"
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        const found = validateAmbientForm(workerId, values, bindings);
        setProblem(found);
        if (!found) onSave(buildAmbientRequest(workerId, draft, values, binding !== undefined));
      }}
    >
      <fieldset disabled={busy}>
        <legend class="sr-only">{editingId ? `Edit @${editingId}` : "Add listener"}</legend>
        {editingId ? (
          <strong>Edit @{editingId}</strong>
        ) : (
          <label>
            Worker
            <select
              class="input"
              value={workerId}
              onChange={(event) => {
                setWorkerId(event.currentTarget.value);
                setProblem(null);
              }}
            >
              <option value="">Choose a worker…</option>
              {candidates.map((worker) => (
                <option key={worker.worker_id} value={worker.worker_id}>
                  @{worker.worker_id} ({worker.status})
                </option>
              ))}
            </select>
          </label>
        )}
        {!editingId && candidates.length === 0 && (
          <p class="muted small-note">No other daemon workers are available.</p>
        )}
        {!busy && !binding && shown && (
          <p class="alert alert-warn" role="status">
            This listener was removed. Saving adds it again with the values shown.
          </p>
        )}
        {!busy && !editingId && binding && (
          <p class="alert alert-warn" role="status">
            This worker already listens here. Saving changes its settings.
          </p>
        )}
        <label class="ambient-check">
          <input type="checkbox" name="enabled" checked={values.enabled} onChange={(event) => edit({ enabled: event.currentTarget.checked })} />
          Enabled
        </label>
        <label class="ambient-check">
          <input
            type="checkbox"
            name="listen_worker_messages"
            checked={values.listen_worker_messages}
            aria-describedby="ambient-listen-warning"
            onChange={(event) => edit({ listen_worker_messages: event.currentTarget.checked })}
          />
          Listen to worker messages
        </label>
        <p
          id="ambient-listen-warning"
          class={values.listen_worker_messages ? "alert alert-warn" : "muted small-note"}
        >
          Replies to worker messages spend the room's turn budget and can cause worker-to-worker chains.
        </p>
        <div class="ambient-numbers">
          <label>
            Debounce (ms, {AMBIENT_DEBOUNCE_MS.min}–{AMBIENT_DEBOUNCE_MS.max})
            <input class="input" type="number" name="debounce_ms" min={AMBIENT_DEBOUNCE_MS.min} max={AMBIENT_DEBOUNCE_MS.max} step={1}
              value={values.debounce_ms} onInput={(event) => edit({ debounce_ms: event.currentTarget.value })} />
          </label>
          <label>
            Cooldown (s, {AMBIENT_COOLDOWN_SEC.min}–{AMBIENT_COOLDOWN_SEC.max})
            <input class="input" type="number" name="cooldown_sec" min={AMBIENT_COOLDOWN_SEC.min} max={AMBIENT_COOLDOWN_SEC.max} step={1}
              value={values.cooldown_sec} onInput={(event) => edit({ cooldown_sec: event.currentTarget.value })} />
          </label>
        </div>
        <label>
          Interjection policy (Markdown)
          <textarea class="input" name="interjection_policy_md" rows={5} value={values.interjection_policy_md}
            placeholder="When should this worker speak up? Empty uses the built-in policy."
            onInput={(event) => edit({ interjection_policy_md: event.currentTarget.value })} />
          <span class={policyBytes > AMBIENT_POLICY_MAX_BYTES ? "small-note ambient-over" : "muted small-note"}>
            {policyBytes} / {AMBIENT_POLICY_MAX_BYTES} bytes
          </span>
        </label>
      </fieldset>
      {problem && <p class="alert alert-error" role="alert">{problem}</p>}
      <div class="ambient-actions">
        <button class="btn btn-ghost btn-sm" type="button" disabled={busy} onClick={onCancel}>Cancel</button>
        <button class="btn btn-primary btn-sm" type="submit" disabled={busy}>
          {busy ? "Saving…" : "Save"}
        </button>
      </div>
    </form>
  );
}
