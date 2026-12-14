import { useEffect, useRef, useState } from "preact/hooks";
import {
  checkLocalLlm,
  deleteLocalLlm,
  listLocalLlmModels,
  listLocalLlmProfiles,
  startLocalLlm,
  stopLocalLlm,
} from "../lib/api";
import { me, withSecondaryAuth } from "../state/store";
import type { LocalLlmProfile, LocalLlmSelection } from "../types";

const presets = [
  { name: "Ollama", url: "http://127.0.0.1:11434/v1" },
  { name: "LM Studio", url: "http://127.0.0.1:1234/v1" },
  { name: "vLLM", url: "http://127.0.0.1:8000/v1" },
  { name: "Other OpenAI-compatible server", url: "" },
];

const statusLabels: Record<LocalLlmProfile["status"], string> = {
  working: "Working",
  connecting: "Connecting to hub",
  registered: "Registered with hub",
  failed: "Worker failed",
  stopped: "Stopped",
};

function isActive(profile: LocalLlmProfile) {
  return profile.status === "working" || profile.status === "connecting" || profile.status === "registered";
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "The model operation failed.";
}

export function LocalLlmSettings() {
  const [available, setAvailable] = useState(false);
  const [open, setOpen] = useState(false);
  const [profiles, setProfiles] = useState<LocalLlmProfile[]>([]);
  const admin = me.value?.role === "admin";
  const trigger = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!admin) {
      setOpen(false);
      setAvailable(false);
      setProfiles([]);
      return;
    }
    const abort = new AbortController();
    void withSecondaryAuth(listLocalLlmProfiles(abort.signal)).then((profiles) => {
      if (!abort.signal.aborted) {
        setProfiles(profiles);
        setAvailable(true);
      }
    }).catch(() => {});
    return () => abort.abort();
  }, [admin]);

  return admin && available ? (
    <>
      <button ref={trigger} class="btn btn-ghost btn-sm" type="button" onClick={() => setOpen(true)}>
        LLM settings
      </button>
      {open && <LocalLlmDialog initialProfiles={profiles} onClose={() => {
        setOpen(false);
        trigger.current?.focus();
      }} />}
    </>
  ) : null;
}

function LocalLlmDialog({ initialProfiles, onClose }: {
  initialProfiles: LocalLlmProfile[];
  onClose: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [profiles, setProfiles] = useState(initialProfiles);
  const [editing, setEditing] = useState<LocalLlmProfile | "new" | null>(null);
  const [removing, setRemoving] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const revision = useRef(0);
  const [formPending, setFormPending] = useState(false);
  const locked = busy !== null || formPending;

  useEffect(() => {
    dialog.current?.showModal();
    const abort = new AbortController();
    const refresh = () => {
      const started = revision.current;
      void withSecondaryAuth(listLocalLlmProfiles(abort.signal)).then((result) => {
        if (!abort.signal.aborted && revision.current === started) setProfiles(result);
      }).catch((error: unknown) => {
        if (!abort.signal.aborted) setError(errorMessage(error));
      });
    };
    refresh();
    const timer = window.setInterval(refresh, 2500);
    return () => {
      window.clearInterval(timer);
      abort.abort();
    };
  }, []);

  async function changeProfile(workerId: string, action: "stop" | "remove") {
    setError(null);
    setBusy(workerId);
    revision.current += 1;
    try {
      if (action === "stop") await withSecondaryAuth(stopLocalLlm(workerId));
      else await withSecondaryAuth(deleteLocalLlm(workerId));
      revision.current += 1;
      setProfiles(await withSecondaryAuth(listLocalLlmProfiles()));
      setRemoving(null);
    } catch (error) {
      setError(errorMessage(error));
    } finally {
      setBusy(null);
    }
  }

  let nextId = "local-llm";
  for (let next = 2; profiles.some((profile) => profile.worker_id === nextId); next += 1) {
    nextId = `local-llm-${next}`;
  }

  return (
    <dialog ref={dialog} class="modal-card local-llm-dialog" aria-labelledby="llm-settings-title" onClose={onClose}
      onCancel={(event) => { if (locked) event.preventDefault(); }}>
      <header class="modal-header">
        <h2 id="llm-settings-title">LLM settings</h2>
        <button class="btn btn-ghost btn-sm" type="button" disabled={locked} onClick={onClose}>Close</button>
      </header>
      <p class="muted small-note">Models connect from the hub computer ({window.location.hostname}).</p>
      {error && <p class="alert alert-error" role="alert">{error}</p>}
      {profiles.length > 0 && <ul class="worker-list local-llm-list" aria-label="Saved model workers">
        {profiles.map((profile) => (
          <li key={profile.worker_id} class="worker-card local-llm-profile">
            <div class="local-llm-profile-text">
              <strong>{profile.display_name}</strong>
              <span class="muted small-note">@{profile.worker_id} · {profile.model_id}</span>
              <span class="muted small-note">Model checked {new Date(profile.verified_at).toLocaleString()}</span>
              <span class={`badge ${profile.status === "registered" ? "badge-accent" : "badge-muted"}`}>
                {statusLabels[profile.status]}
              </span>
              {profile.error_message && <span role="alert">{profile.error_message}</span>}
            </div>
            <div class="local-llm-actions">
              {isActive(profile) ? (
                <button class="btn btn-ghost btn-sm" type="button" disabled={locked || profile.status === "working"} onClick={() => void changeProfile(profile.worker_id, "stop")}>Stop</button>
              ) : removing === profile.worker_id ? (
                <>
                  <button class="btn btn-ghost btn-sm" type="button" onClick={() => setRemoving(null)}>Cancel</button>
                  <button class="btn btn-ghost btn-sm" type="button" disabled={locked} onClick={() => void changeProfile(profile.worker_id, "remove")}>Remove saved profile</button>
                </>
              ) : (
                <>
                  <button class="btn btn-ghost btn-sm" type="button" disabled={locked} onClick={() => setEditing(profile)}>Edit / start</button>
                  <button class="btn btn-ghost btn-sm" type="button" disabled={locked} onClick={() => setRemoving(profile.worker_id)}>Remove</button>
                </>
              )}
            </div>
          </li>
        ))}
      </ul>}
      {editing === null ? (
        <button class="btn btn-primary btn-sm" type="button" disabled={locked} onClick={() => setEditing("new")}>
          Add model worker
        </button>
      ) : (
        <ModelWorkerForm
          key={editing === "new" ? "new" : editing.worker_id}
          existing={editing === "new" ? undefined : editing}
          suggestedId={nextId}
          onPending={setFormPending}
          busy={busy !== null}
          onCancel={() => setEditing(null)}
          onStart={(profile) => {
            revision.current += 1;
            setProfiles((current) => [...current.filter((item) => item.worker_id !== profile.worker_id), profile]);
            setEditing(null);
          }}
        />
      )}
    </dialog>
  );
}

function ModelWorkerForm({ existing, suggestedId, onCancel, onStart, onPending, busy }: {
  existing?: LocalLlmProfile;
  suggestedId: string;
  onPending: (pending: boolean) => void;
  busy: boolean;
  onCancel: () => void;
  onStart: (profile: LocalLlmProfile) => void;
}) {
  const [provider, setProvider] = useState(existing ? "" : presets[0].url);
  const [url, setUrl] = useState(existing?.base_url ?? presets[0].url);
  const [name, setName] = useState(existing?.display_name ?? "Local LLM");
  const [workerId, setWorkerId] = useState(existing?.worker_id ?? suggestedId);
  const [model, setModel] = useState(existing?.model_id ?? "");
  const [apiKey, setApiKey] = useState("");
  const [contextWindow, setContextWindow] = useState(existing?.context_window_tokens.toString() ?? "");
  const [models, setModels] = useState<string[]>([]);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [verified, setVerified] = useState(false);
  const [pending, setPending] = useState<"models" | "check" | "start" | null>(null);
  const keyRequired = Boolean(existing?.requires_api_key && existing.base_url.replace(/\/+$/, "") === url.trim().replace(/\/+$/, ""));
  const selection: LocalLlmSelection = {
    base_url: url.trim(),
    model_id: model.trim(),
    api_key: apiKey || undefined,
    context_window_tokens: contextWindow ? Number(contextWindow) : undefined,
  };

  function clearVerification(clearModels = false) {
    setVerified(false);
    setNotice(null);
    setError(null);
    if (clearModels) setModels([]);
  }

  async function perform(action: "models" | "check" | "start") {
    if (busy || pending) return;
    const tokens = selection.context_window_tokens;
    if (action !== "models" && tokens !== undefined &&
        (!Number.isInteger(tokens) || tokens < 1 || tokens > 2147483647)) {
      setVerified(false);
      setError("Enter a whole number of tokens from 1 to 2147483647.");
      return;
    }
    onPending(true);
    setPending(action);
    setError(null);
    setNotice(null);
    try {
      if (action === "models") {
        const result = await withSecondaryAuth(listLocalLlmModels(selection.base_url, selection.api_key));
        setModels(result.models);
        if (!model && result.models.length === 1) {
          setModel(result.models[0]);
          setVerified(false);
        }
        if (!result.models.length) setNotice("No models were listed. Enter a model ID directly.");
      } else if (action === "check") {
        setVerified(false);
        await withSecondaryAuth(checkLocalLlm(selection));
        setVerified(true);
        setNotice("The selected model responded.");
      } else {
        const profile = await withSecondaryAuth(startLocalLlm({ ...selection, worker_id: workerId, display_name: name.trim() }));
        setApiKey("");
        onStart(profile);
      }
    } catch (error) {
      setError(errorMessage(error));
      if (action === "start") setVerified(false);
    } finally {
      setPending(null);
      onPending(false);
    }
  }

  return (
    <form class="local-llm-form" onSubmit={(event) => {
      event.preventDefault();
      if (verified && !pending) void perform("start");
    }}>
      <fieldset class="local-llm-fields" disabled={busy || pending !== null}>
        <legend>{existing ? `Configure @${existing.worker_id}` : "Add model worker"}</legend>
        <label>Server type
          <select value={provider} onChange={(event) => {
            const value = event.currentTarget.value;
            setProvider(value);
            setUrl(value);
            clearVerification(true);
          }}>
            {presets.map((preset) => <option value={preset.url} key={preset.name}>{preset.name}</option>)}
          </select>
        </label>
        <label>Server URL
          <input type="url" value={url} maxLength={2048} required placeholder="http://127.0.0.1:11434/v1" onInput={(event) => {
            setUrl(event.currentTarget.value);
            clearVerification(true);
          }} />
        </label>
        <div class="local-llm-model-row">
          <label>Model ID
            <input value={model} maxLength={256} required list="local-llm-models" placeholder="Select or enter a model" onInput={(event) => {
              setModel(event.currentTarget.value);
              clearVerification();
            }} />
          </label>
          <button class="btn btn-ghost btn-sm" type="button" disabled={!selection.base_url || (keyRequired && !apiKey)} onClick={() => void perform("models")}>
            {pending === "models" ? "Loading…" : "Load models"}
          </button>
        </div>
        <datalist id="local-llm-models">{models.map((id) => <option key={id} value={id} />)}</datalist>
        <div class="local-llm-name-row">
          <label>Worker name
            <input value={name} maxLength={128} required onInput={(event) => setName(event.currentTarget.value)} />
          </label>
          <label>Worker ID
            <input value={workerId} maxLength={64} pattern="[a-z0-9][a-z0-9_\-]{0,63}" required readOnly={Boolean(existing)} onInput={(event) => setWorkerId(event.currentTarget.value)} />
          </label>
        </div>
        <details open={keyRequired || undefined}>
          <summary>Authentication and context</summary>
          <label>API key {keyRequired ? "(required)" : "(optional)"}
            <input type="password" autoComplete="off" value={apiKey} maxLength={4096} onInput={(event) => {
              setApiKey(event.currentTarget.value);
              clearVerification(true);
            }} />
          </label>
          <p class="muted small-note">Enter the key each time you start the worker. The hub does not save it.</p>
          <label>Context window (tokens)
            <input type="number" min={1} max={2147483647} step={1} placeholder="32768" value={contextWindow} onInput={(event) => {
              setContextWindow(event.currentTarget.value);
              clearVerification();
            }} />
          </label>
          <p class="muted small-note">Use the server’s actual context limit for accurate handoff timing.</p>
        </details>
      </fieldset>
      {notice && <p role="status">{notice}</p>}
      {error && <p class="alert alert-error" role="alert">{error}</p>}
      <div class="local-llm-actions">
        <button class="btn btn-ghost btn-sm" type="button" disabled={busy || pending !== null} onClick={onCancel}>Cancel</button>
        <button class="btn btn-ghost btn-sm" type="button" disabled={busy || pending !== null || !selection.model_id || !selection.base_url || (keyRequired && !apiKey)} onClick={() => void perform("check")}>
          {pending === "check" ? "Checking model…" : "Check connection"}
        </button>
        <button class="btn btn-primary btn-sm" type="submit" disabled={busy || !verified || pending !== null}>
          {pending === "start" ? "Starting worker…" : "Save and start"}
        </button>
      </div>
    </form>
  );
}
