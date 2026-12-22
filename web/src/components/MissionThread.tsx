import { useEffect, useRef, useState, type Dispatch, type StateUpdater } from "preact/hooks";
import { ApiClientError } from "../lib/api";
import { renderSafeMarkdown } from "../lib/markdown";
import { me, runMissionCommand, threadStreams, workers } from "../state/store";
import type { MessageDto, MissionCommand, MissionTaskDto, ThreadDetail, ThreadDto, ThreadStatus } from "../types";
import { isPlanningChair } from "./MissionOptions";
import { RemainingTime } from "./RemainingTime";

export function threadStatusLabel(status: ThreadStatus | MissionTaskDto["status"]): string {
  return status.replace(/_/g, " ");
}

/** Plan decisions and recovery are reserved for the thread creator and Admins. */
export function canManageThread(thread: ThreadDto): boolean {
  return me.value?.role === "admin" || me.value?.human_id === thread.created_by;
}

const PAUSE_REASONS: Record<string, string> = {
  moderator_unavailable: "The chair or its run is unavailable.",
  planning_run_failed: "The chair's planning run failed.",
  empty_checklist: "The checklist is empty.",
  ERR_PLAN_PARSE_FAILED: "The chair's plan could not be read.",
  ERR_PLAN_VERSION_MISMATCH: "The checklist changed while the chair was planning.",
};

/**
 * Outcome of a command. `sent` means the hub accepted it but the latest detail could not be
 * loaded, so local edits must be kept on screen.
 */
type Outcome = "failed" | "sent" | "synced";
type Act = (command: MissionCommand) => Promise<Outcome>;

interface Props {
  detail: ThreadDetail;
  loadError?: string;
  /** Reloads the detail; resolves `false` when the latest state could not be shown. */
  refresh: () => Promise<boolean>;
  onClose: () => void;
}

/** `SCR-003` mission view. Mount with the thread ID as key so drafts never cross threads. */
export function MissionThread({ detail, loadError, refresh, onClose }: Props) {
  const { thread, tasks, messages, root_message: question } = detail;
  const [sending, setSending] = useState<MissionCommand>();
  const busy = sending !== undefined;
  // Held here rather than in the editor, which unmounts whenever the plan leaves the pause.
  const [drafts, setDrafts] = useState<Drafts>({});
  const [added, setAdded] = useState(EMPTY_TASK);
  const [notice, setNotice] = useState<string>();
  const request = useState(() => new AbortController())[0];
  const pending = useRef(false);
  useEffect(() => () => request.abort(), [request]);

  const act: Act = async (command) => {
    if (pending.current) return "failed";
    pending.current = true;
    setSending(command);
    setNotice(undefined);
    try {
      if (!(await runMissionCommand(thread.thread_id, command, request.signal))) return "failed";
      return (await refresh()) ? "synced" : "sent";
    } catch (err) {
      if (request.signal.aborted) return "failed";
      // A conflict means this view is stale. The decision is never resent on the user's behalf.
      if (err instanceof ApiClientError && err.status === 409) await refresh();
      if (!request.signal.aborted) {
        setNotice(!(err instanceof ApiClientError)
          ? "The mission could not be updated."
          : err.code === "ERR_PLAN_VERSION_MISMATCH" && (command.kind === "ready" || command.kind === "decide")
            ? "The plan changed before your request arrived. Review the latest version and try again."
            : err.message);
      }
      return "failed";
    } finally {
      pending.current = false;
      if (!request.signal.aborted) setSending(undefined);
    }
  };

  const manager = canManageThread(thread);
  const paused = thread.status === "paused";
  const planning = paused && thread.paused_from_status === "planning";
  const awaiting = thread.status === "awaiting_approval";
  const editing = planning && manager;
  const deadline = thread.status === "summarizing"
    ? thread.summary_deadline_at ?? thread.deadline_at
    : thread.status === "planning" || thread.status === "executing" ? thread.deadline_at : null;
  const approval = thread.approved_at
    ? `${thread.approved_by_display_name ?? thread.approved_by_human_id} · v${thread.approved_plan_version} · ${
      new Date(thread.approved_at).toLocaleString()}`
    : null;
  const pin = messages.find((message) => message.message_id === thread.conclusion_message_id);
  const live = Object.values(threadStreams.value).filter((run) => run.thread_id === thread.thread_id);
  const counted = tasks.filter((task) => task.status !== "cancelled");
  const saving = sending?.kind === "update_task" ? sending.task_id : undefined;
  useEffect(() => setDrafts((current) => settleDrafts(current, tasks, saving)), [tasks]);
  const unsaved = tasks.some((task) => Object.keys(taskChanges(task, drafts)).length > 0)
    || Object.values(added).some((value) => value !== "");
  const discard = () => {
    setDrafts({});
    setAdded(EMPTY_TASK);
  };

  return (
    <section class="ask-thread mission-thread" aria-label="Autonomous mission">
      <header class="ask-thread-header">
        <h2>Autonomous mission</h2>
        <span role="status">
          {threadStatusLabel(thread.status)} · Turns {thread.used_turns}/{thread.max_turns}
          {" "}· Chair @{thread.moderator_id}
          {deadline && <RemainingTime deadline={deadline} />}
        </span>
        {(paused || awaiting) && <span class="badge badge-warn">Timer paused</span>}
        {approval && !(awaiting && manager) && <span class="muted">
          {thread.approved_plan_version === thread.plan_version ? "Approved" : "Previous approval"}: {approval}
        </span>}
        <button type="button" class="btn btn-ghost btn-sm" onClick={onClose}>Close thread view</button>
      </header>
      {loadError && <p role="alert" class="alert alert-error">{loadError}</p>}
      {notice && <p role="alert" class="alert alert-warn">{notice}</p>}
      {question && <Markdown class="ask-question" body={question.body_md} />}
      {thread.completion_criteria && <p class="muted">Completion criteria: {thread.completion_criteria}</p>}

      {awaiting && (manager
        ? <ApprovalPanel version={thread.plan_version} previous={approval} busy={busy} act={act} />
        : <p class="mission-panel">Plan v{thread.plan_version} is waiting for the mission owner or an Admin.</p>)}
      {paused && <div class="mission-panel">
        <p>
          Paused during {thread.paused_from_status}.{" "}
          {PAUSE_REASONS[thread.pause_reason ?? ""] ?? thread.pause_reason}
        </p>
        {editing && <PlanEditor thread={thread} tasks={tasks} sending={sending} unsaved={unsaved} act={act}
          drafts={drafts} setDrafts={setDrafts} added={added} setAdded={setAdded} />}
        {manager && <Recovery thread={thread} planning={planning} busy={busy} act={act}
          unsaved={editing && unsaved} discard={discard} />}
      </div>}

      {!editing && <section aria-label="Mission checklist">
        <h3>Checklist · {counted.filter((task) => task.status === "done").length}/{counted.length} done</h3>
        {tasks.length === 0 && <p class="muted">No tasks yet.</p>}
        <ol class="mission-tasks">
          {tasks.map((task) => <li key={task.task_id} class="ask-answer">
            <strong>{task.seq}. {task.title}</strong>{" "}
            <span class="badge badge-muted">{threadStatusLabel(task.status)}</span>{" "}
            <span class="muted">{task.assignee_worker_id ? `@${task.assignee_worker_id}` : "Unassigned"}</span>
            {task.description && <p>{task.description}</p>}
            <TaskEvidence task={task} />
          </li>)}
        </ol>
      </section>}

      {thread.status === "summarizing" && <p role="status">Waiting for the conclusion.</p>}
      {pin && <article class="ask-answer mission-conclusion" id={`thread-msg-${pin.message_id}`}>
        <strong>{thread.conclusion_fallback ? "Hub fallback" : "Conclusion"}</strong>
        <Markdown class="msg-body" body={pin.body_md} />
      </article>}
      <section class="mission-log" aria-label="Execution log">
        <h3>Execution log</h3>
        {messages.filter((message) => message !== pin).map((message) => <LogEntry key={message.message_id} message={message} />)}
        {live.map((run) => <div class="ask-answer" key={run.run_id}>
          <strong>@{run.worker_id}</strong>
          <Markdown class="msg-body" body={run.delta} />
        </div>)}
      </section>
    </section>
  );
}

/** Who completed a task and where its result is. */
function TaskEvidence({ task }: { task: MissionTaskDto }) {
  return <>
    {task.status === "done" && <p class="muted">
      {task.completed_by_worker_id
        ? `Completed by @${task.completed_by_worker_id} · ${task.completed_adapter_kind} · ${task.completed_model_id}`
        : "Completed manually"}
    </p>}
    {task.result_message_id && <button type="button" class="btn btn-ghost btn-xs" onClick={() =>
      document.getElementById(`thread-msg-${task.result_message_id}`)
        ?.scrollIntoView?.({ behavior: "smooth", block: "center" })}>
      Show result
    </button>}
  </>;
}

function Markdown({ body, class: className }: { body: string; class: string }) {
  return <div class={className} dangerouslySetInnerHTML={{ __html: renderSafeMarkdown(body) }} />;
}

function LogEntry({ message }: { message: MessageDto }) {
  return (
    <article class="ask-answer" id={`thread-msg-${message.message_id}`}>
      <strong>{message.sender_display_name}</strong>
      <Markdown class="msg-body" body={message.body_md} />
    </article>
  );
}

function ApprovalPanel({ version, previous, busy, act }: {
  version: number;
  previous: string | null;
  busy: boolean;
  act: Act;
}) {
  const [note, setNote] = useState("");
  const decide = (action: "approve" | "revise" | "cancel") => void act({
    kind: "decide",
    expected_plan_version: version,
    action,
    ...(action === "revise" && note.trim() ? { note } : {}),
  });
  return (
    <div class="mission-panel" aria-label="Plan approval">
      <p><strong>Review plan v{version}</strong></p>
      {previous && <p class="muted">Previous approval: {previous}</p>}
      <div class="debate-controls">
        <label>Revision note
          <textarea placeholder="Optional, sent with Request changes" value={note}
            onInput={(event) => setNote(event.currentTarget.value)} />
        </label>
      </div>
      <div class="ask-targets">
        <button type="button" class="btn btn-primary btn-sm" disabled={busy} onClick={() => decide("approve")}>
          Approve plan v{version} and start
        </button>
        <button type="button" class="btn btn-ghost btn-sm" disabled={busy} onClick={() => decide("revise")}>
          Request changes
        </button>
        <button type="button" class="btn btn-danger btn-sm" disabled={busy} onClick={() => {
          if (window.confirm("Cancel this mission? It cannot be restarted.")) decide("cancel");
        }}>
          Cancel mission
        </button>
      </div>
    </div>
  );
}

interface TaskDraft {
  title?: string;
  description?: string;
  assignee?: string;
}

type Drafts = Record<string, TaskDraft>;

const EMPTY_TASK = { title: "", description: "", assignee: "" };

/** Drops the submitted values, keeping anything typed while the request was in flight. */
function withoutSent<T extends TaskDraft>(draft: T, sent: TaskDraft): TaskDraft {
  return Object.fromEntries(
    Object.entries(draft).filter(([key, value]) => sent[key as keyof TaskDraft] !== value),
  );
}

function savedFields(task: MissionTaskDto): Required<TaskDraft> {
  return { title: task.title, description: task.description, assignee: task.assignee_worker_id ?? "" };
}

/** The fields a user typed that still differ from the saved task. Completed tasks are locked. */
function taskChanges(task: MissionTaskDto, drafts: Drafts): TaskDraft {
  return task.status === "done" ? {} : withoutSent(drafts[task.task_id] ?? {}, savedFields(task));
}

/**
 * Forgets draft fields that match the saved task, so a later change to the task shows through.
 * The task being saved is left alone because what is typed meanwhile is newer than the request.
 */
function settleDrafts(drafts: Drafts, tasks: MissionTaskDto[], saving: string | undefined): Drafts {
  let next = drafts;
  for (const task of tasks) {
    const draft = drafts[task.task_id];
    if (!draft || task.task_id === saving) continue;
    const kept = withoutSent(draft, savedFields(task));
    if (Object.keys(kept).length < Object.keys(draft).length) next = { ...next, [task.task_id]: kept };
  }
  return next;
}

/** Commands that take the plan out of the editor. */
const LEAVES_PLAN: MissionCommand["kind"][] = ["ready", "resume", "moderator"];

/**
 * Manual correction of a plan paused in planning. Drafts hold only what the user typed, so a
 * reload updates every other field underneath them.
 */
function PlanEditor({ thread, tasks, sending, unsaved, act, drafts, setDrafts, added, setAdded }: {
  thread: ThreadDto;
  tasks: MissionTaskDto[];
  sending: MissionCommand | undefined;
  unsaved: boolean;
  act: Act;
  drafts: Drafts;
  setDrafts: Dispatch<StateUpdater<Drafts>>;
  added: typeof EMPTY_TASK;
  setAdded: Dispatch<StateUpdater<typeof EMPTY_TASK>>;
}) {
  const busy = sending !== undefined;
  const leaving = sending !== undefined && LEAVES_PLAN.includes(sending.kind);
  const saving = sending?.kind === "update_task" ? sending.task_id : undefined;
  // Settled here, against the task on screen, so typing the saved text again is no longer an edit.
  const edit = (id: string, patch: TaskDraft) => setDrafts((current) =>
    settleDrafts({ ...current, [id]: { ...current[id], ...patch } }, tasks, saving));

  const save = async (task: MissionTaskDto) => {
    const sent = taskChanges(task, drafts);
    const outcome = await act({
      kind: "update_task",
      task_id: task.task_id,
      title: sent.title,
      description: sent.description,
      assignee_worker_id: sent.assignee === undefined ? undefined : sent.assignee || null,
    });
    if (outcome === "synced") {
      setDrafts((current) => ({ ...current, [task.task_id]: withoutSent(current[task.task_id] ?? {}, sent) }));
    }
  };
  const add = async () => {
    const sent = added;
    const outcome = await act({
      kind: "add_task",
      title: sent.title,
      description: sent.description,
      assignee_worker_id: sent.assignee || null,
    });
    if (outcome !== "failed") setAdded((current) => ({ ...EMPTY_TASK, ...withoutSent(current, sent) }));
  };

  const assignees = (value: string) => <>
    <option value="">Unassigned</option>
    {thread.participants.map((worker) => <option key={worker.worker_id} value={worker.worker_id}>
      {worker.display_name} (@{worker.worker_id})
    </option>)}
    {value && !thread.participants.some((worker) => worker.worker_id === value) &&
      <option value={value}>@{value}</option>}
  </>;

  return (
    <fieldset class="mission-editor" disabled={leaving}>
      <h3>Plan v{thread.plan_version}</h3>
      <ol class="mission-tasks">
        {tasks.map((task) => {
          const draft = drafts[task.task_id];
          const locked = task.status === "done";
          const title = locked ? task.title : draft?.title ?? task.title;
          const assignee = locked ? task.assignee_worker_id ?? "" : draft?.assignee ?? task.assignee_worker_id ?? "";
          const dirty = Object.keys(taskChanges(task, drafts)).length > 0;
          // Typing into a row that is being deleted would be lost with it.
          const frozen = locked || (sending?.kind === "delete_task" && sending.task_id === task.task_id);
          return (
            <li key={task.task_id} class="ask-answer" data-task-id={task.task_id}>
              <span class="badge badge-muted">{threadStatusLabel(task.status)}</span>
              {locked && <span class="muted"> Completed tasks are locked.</span>}
              <div class="debate-controls">
                <label>Title
                  <input name="title" value={title} disabled={frozen}
                    onInput={(event) => edit(task.task_id, { title: event.currentTarget.value })} />
                </label>
                <label>Instructions
                  <textarea name="description" disabled={frozen}
                    value={locked ? task.description : draft?.description ?? task.description}
                    onInput={(event) => edit(task.task_id, { description: event.currentTarget.value })} />
                </label>
                <label>Assignee
                  <select name="assignee" value={assignee} disabled={frozen}
                    onChange={(event) => edit(task.task_id, { assignee: event.currentTarget.value })}>
                    {assignees(assignee)}
                  </select>
                </label>
              </div>
              {locked && <TaskEvidence task={task} />}
              {!locked && <div class="ask-targets">
                <button type="button" class="btn btn-primary btn-xs" disabled={busy || !dirty || !title.trim()}
                  onClick={() => void save(task)}>Save task</button>
                {dirty && <button type="button" class="btn btn-ghost btn-xs" onClick={() =>
                  setDrafts((current) => ({ ...current, [task.task_id]: {} }))}>Discard edits</button>}
                <button type="button" class="btn btn-ghost btn-xs" disabled={busy}
                  onClick={() => void act({ kind: "delete_task", task_id: task.task_id })}>Delete task</button>
              </div>}
            </li>
          );
        })}
      </ol>
      <fieldset class="ask-options">
        <legend>New task</legend>
        <div class="debate-controls">
          <label>Title
            <input name="new-title" value={added.title}
              onInput={(event) => setAdded({ ...added, title: event.currentTarget.value })} />
          </label>
          <label>Instructions
            <textarea name="new-description" value={added.description}
              onInput={(event) => setAdded({ ...added, description: event.currentTarget.value })} />
          </label>
          <label>Assignee
            <select name="new-assignee" value={added.assignee}
              onChange={(event) => setAdded({ ...added, assignee: event.currentTarget.value })}>
              {assignees(added.assignee)}
            </select>
          </label>
        </div>
        <div class="ask-targets">
          <button type="button" class="btn btn-ghost btn-xs" disabled={busy || !added.title.trim()}
            onClick={() => void add()}>Add task</button>
          {Object.values(added).some((value) => value !== "") &&
            <button type="button" class="btn btn-ghost btn-xs" onClick={() => setAdded(EMPTY_TASK)}>Clear</button>}
        </div>
      </fieldset>
      {unsaved && <p class="muted">Save or discard your edits before submitting the plan.</p>}
      <button type="button" class="btn btn-primary btn-sm" disabled={busy || unsaved || tasks.length === 0}
        onClick={() => void act({ kind: "ready", expected_plan_version: thread.plan_version })}>
        Submit v{thread.plan_version} for approval
      </button>
    </fieldset>
  );
}

function Recovery({ thread, planning, busy, act, unsaved, discard }: {
  thread: ThreadDto;
  planning: boolean;
  busy: boolean;
  act: Act;
  unsaved: boolean;
  discard: () => void;
}) {
  const [replacement, setReplacement] = useState("");
  // Retrying hands the plan back to the chair, so unsaved edits are given up only on request.
  const leave = async (command: MissionCommand) => {
    if (unsaved && !window.confirm("Discard your unsaved plan edits?")) return;
    if ((await act(command)) !== "failed" && unsaved) discard();
  };
  // Execution also accepts MCP workers; planning needs enforced read-only mode.
  const candidates = workers.value.filter((worker) => worker.worker_id !== thread.moderator_id
    && (planning ? isPlanningChair(worker) : worker.status !== "offline"));
  const chosen = candidates.some((worker) => worker.worker_id === replacement) ? replacement : "";
  return (
    <div class="ask-targets mission-recovery">
      <button type="button" class="btn btn-ghost btn-sm" disabled={busy}
        onClick={() => void leave({ kind: "resume" })}>
        {planning ? "Retry chair" : "Resume mission"}
      </button>
      <label>New chair{" "}
        <select name="replacement" value={chosen} onChange={(event) => setReplacement(event.currentTarget.value)}>
          <option value="">{candidates.length ? "Choose a worker" : "No eligible worker"}</option>
          {candidates.map((worker) => <option key={worker.worker_id} value={worker.worker_id}>
            {worker.display_name} (@{worker.worker_id})
          </option>)}
        </select>
      </label>
      <button type="button" class="btn btn-ghost btn-sm" disabled={busy || !chosen}
        onClick={() => void leave({ kind: "moderator", moderator_id: chosen, resume: true })}>
        {planning ? "Replace chair and retry" : "Replace chair and resume"}
      </button>
    </div>
  );
}
