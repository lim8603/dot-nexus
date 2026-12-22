import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { ApiClientError } from "../lib/api";
import { renderSafeMarkdown } from "../lib/markdown";
import { endParallelAsk, loadRoomThreads, loadThread, me, threadRevision, threadStreams, workers } from "../state/store";
import type { DebateConclusion, DebateOptions, ThreadDetail, ThreadDto } from "../types";
import { MissionThread } from "./MissionThread";
import { RemainingTime } from "./RemainingTime";
import { WorkerTargets } from "./WorkerTargets";

export function useRoomThreads(roomId: string, enabled: boolean): ThreadDto[] {
  const [result, setResult] = useState<{ roomId: string; threads: ThreadDto[] }>();
  const revision = threadRevision.value;
  useEffect(() => {
    if (!enabled) {
      setResult(undefined);
      return;
    }
    const request = new AbortController();
    void loadRoomThreads(roomId, request.signal).then((threads) => {
      if (!request.signal.aborted && threads !== null) setResult({ roomId, threads });
    }).catch(() => {
      // A reconnect or subsequent thread update will reload the room.
    });
    return () => request.abort();
  }, [roomId, revision, enabled]);
  return enabled && result?.roomId === roomId ? result.threads : [];
}

interface OptionsProps {
  debate?: DebateOptions;
  setDebate?: (options: DebateOptions) => void;
  selectedWorkers: string[] | undefined;
  setSelectedWorkers: (ids: string[] | undefined) => void;
  blind: boolean;
  setBlind: (blind: boolean) => void;
  disabled: boolean;
  targetCount: number;
}

export function ParallelAskOptions({
  selectedWorkers, setSelectedWorkers, blind, setBlind, disabled, targetCount, debate, setDebate,
}: OptionsProps) {
  return (
    <fieldset class="ask-options" disabled={disabled}>
      <legend>{debate ? "Roundtable debate" : "Parallel Ask"}</legend>
      {debate && setDebate && <div class="debate-controls">
        <label>Moderator
          <select value={debate.moderator_id ?? ""} onChange={(event) => {
            const id = event.currentTarget.value;
            setDebate({ ...debate, moderator_type: id ? "worker" : "human", moderator_id: id || undefined });
          }}>
            <option value="">Me</option>
            {workers.value.map((worker) => <option key={worker.worker_id} value={worker.worker_id}>
              {worker.display_name} (@{worker.worker_id}) · {worker.status}
            </option>)}
          </select>
        </label>
        {debate.moderator_type === "worker" && workers.value.some((worker) =>
          worker.worker_id === debate.moderator_id && worker.status === "offline") &&
          <p role="status">The selected moderator is offline and may be unable to provide a conclusion.</p>}
        <label>Rounds (1–20)
          <input type="number" min={1} max={20} value={Number.isNaN(debate.max_rounds) ? "" : debate.max_rounds}
            aria-invalid={!Number.isInteger(debate.max_rounds) || debate.max_rounds < 1 || debate.max_rounds > 20}
            onInput={(event) => setDebate({ ...debate, max_rounds: event.currentTarget.valueAsNumber })} />
        </label>
        <label>Seconds (30–3600)
          <input type="number" min={30} max={3600} value={Number.isNaN(debate.time_limit_sec) ? "" : debate.time_limit_sec}
            aria-invalid={!Number.isInteger(debate.time_limit_sec) || debate.time_limit_sec < 30 || debate.time_limit_sec > 3600}
            onInput={(event) => setDebate({ ...debate, time_limit_sec: event.currentTarget.valueAsNumber })} />
        </label>
        {(!Number.isInteger(debate.max_rounds) || debate.max_rounds < 1 || debate.max_rounds > 20 ||
          !Number.isInteger(debate.time_limit_sec) || debate.time_limit_sec < 30 || debate.time_limit_sec > 3600) &&
          <p role="alert">Enter whole numbers: rounds 1–20 and seconds 30–3600.</p>}
        <label>Completion criteria
          <input placeholder="Optional" value={debate.completion_criteria ?? ""}
            onInput={(event) => setDebate({ ...debate, completion_criteria: event.currentTarget.value })} />
        </label>
      </div>}
      <WorkerTargets selectedWorkers={selectedWorkers} setSelectedWorkers={setSelectedWorkers}>
        {!debate && <label>
          <input
            type="checkbox"
            checked={blind}
            onChange={(e) => setBlind(e.currentTarget.checked)}
          />
          Keep answers private from other workers until the thread closes
        </label>}
      </WorkerTargets>
      {targetCount < 2 && <p class="muted">Choose at least two workers.</p>}
    </fieldset>
  );
}

interface ThreadPanelProps {
  threadId: string;
  focusMessageId?: string | null;
  focusWorkerId?: string | null;
  onClose: () => void;
}

export function ParallelAskThread({
  threadId,
  focusMessageId,
  focusWorkerId,
  onClose,
}: ThreadPanelProps) {
  const [detail, setDetail] = useState<ThreadDetail>();
  const [error, setError] = useState<string>();
  const [closing, setClosing] = useState(false);
  const closeRequest = useState(() => new AbortController())[0];
  const revision = threadRevision.value;
  useEffect(() => () => closeRequest.abort(), [closeRequest]);
  // Reloads can overlap, so an outcome older than the newest settled one is dropped.
  const order = useRef({ issued: 0, settled: 0, failed: false });
  const load = useCallback(async (signal: AbortSignal): Promise<boolean> => {
    const ticket = ++order.current.issued;
    try {
      const response = await loadThread(threadId, signal);
      if (signal.aborted || response === null) return false;
      if (ticket > order.current.settled) {
        order.current.settled = ticket;
        order.current.failed = false;
        setDetail(response);
        setError(undefined);
      }
    } catch (err) {
      if (signal.aborted) return false;
      if (ticket > order.current.settled) {
        order.current.settled = ticket;
        order.current.failed = true;
        setError(err instanceof ApiClientError ? err.message : "Failed to load the thread.");
      }
    }
    // A superseded reload counts only if what replaced it is the current state.
    return !order.current.failed;
  }, [threadId]);
  useEffect(() => {
    const request = new AbortController();
    void load(request.signal);
    return () => request.abort();
    // A newly requested result also reloads: the first read may have failed or predate it.
  }, [load, revision, focusMessageId, focusWorkerId]);

  const focused = useRef("");
  useEffect(() => {
    if (!focusMessageId && !focusWorkerId) {
      focused.current = "";
      return;
    }
    if (!detail) return;
    // A mission reloads often, so only a new target scrolls and plan editing stays put.
    const wanted = `${focusMessageId}:${focusWorkerId}`;
    if (detail.thread.kind === "mission" && focused.current === wanted) return;
    const raf = window.requestAnimationFrame(() => {
      const target =
        (focusMessageId ? document.getElementById(`thread-msg-${focusMessageId}`) : null) ??
        (focusWorkerId ? document.getElementById(`thread-worker-${focusWorkerId}`) : null);
      if (target) {
        focused.current = wanted;
        const detailsEl = target.closest("details");
        if (detailsEl) detailsEl.open = true;
        target.scrollIntoView?.({ behavior: "smooth", block: "center" });
      }
    });
    return () => window.cancelAnimationFrame(raf);
  }, [detail, focusMessageId, focusWorkerId]);

  const thread = detail?.thread;
  const debate = thread?.kind === "debate";
  const open = thread?.status === "open" || thread?.status === "executing";
  const chair = thread?.moderator_type === "human" && thread.moderator_id === me.value?.human_id;
  const [report, setReport] = useState<DebateConclusion>({ summary_md: "", conclusion_md: "" });
  const roundIds = new Set(detail?.debate_rounds?.flat());
  const renderReply = (m: ThreadDetail["messages"][number]) => (
    <article key={m.message_id} class="ask-answer" id={`thread-msg-${m.message_id}`}>
      <strong>{m.sender_display_name}</strong>
      <div class="msg-body" dangerouslySetInnerHTML={{ __html: renderSafeMarkdown(m.body_md) }} />
    </article>
  );
  const pin = detail?.messages.find((message) => message.message_id === thread?.conclusion_message_id);
  const total = thread?.participants.length ?? 0;
  const settled = thread?.participants.filter((p) => p.response_status !== "pending").length ?? 0;
  const mayEnd = chair || me.value?.role === "admin" || me.value?.human_id === thread?.created_by;
  const live = Object.values(threadStreams.value).filter((run) => run.thread_id === threadId);

  const end = async (conclusion?: DebateConclusion) => {
    setClosing(true);
    setError(undefined);
    try {
      await endParallelAsk(threadId, closeRequest.signal, conclusion);
    } catch (err) {
      if (!closeRequest.signal.aborted) {
        setError(err instanceof ApiClientError ? err.message : "Failed to end the thread.");
      }
    } finally {
      if (!closeRequest.signal.aborted) setClosing(false);
    }
  };

  // The list only carries an ID, so the view is chosen once the detail says what it is.
  if (detail && thread?.kind === "mission") {
    return <MissionThread key={thread.thread_id} detail={detail} loadError={error}
      refresh={() => load(closeRequest.signal)} onClose={onClose} />;
  }

  return (
    <section class="ask-thread" aria-label={debate ? "Roundtable debate" : "Parallel Ask thread"}>
      <header class="ask-thread-header">
        <h2>{debate ? "Roundtable debate" : "Parallel Ask"}</h2>
        {debate && <span role="status">Round {thread.current_round}/{thread.max_rounds} · {thread.status}
          {" "}· Moderator {thread.moderator_id}
          {thread.deadline_at && <RemainingTime deadline={thread.summary_deadline_at ?? thread.deadline_at} />}
        </span>}
        {thread && !debate && <span role="status">{settled}/{total} settled · {
          open ? (thread.blind_mode ? "Blind collection" : "Collecting answers") : thread.status
        }</span>}
        {open && mayEnd && (
          <button class="btn btn-ghost btn-sm" disabled={closing} onClick={() => void end()}>
            {closing ? "Ending…" : debate ? "End rounds" : "End collection"}
          </button>
        )}
        <button class="btn btn-ghost btn-sm" onClick={onClose}>Close thread view</button>
      </header>
      {error && <p role="alert" class="alert alert-error">{error}</p>}
      {!detail && !error && <p role="status">Loading thread…</p>}
      {detail?.root_message && (
        <div class="ask-question" dangerouslySetInnerHTML={{
          __html: renderSafeMarkdown(detail.root_message.body_md),
        }} />
      )}
      {debate && thread.status === "summarizing" && mayEnd && thread.moderator_type === "human" && (
        <form class="debate-controls" onSubmit={(event) => { event.preventDefault(); void end(report); }}>
          <label>Summary<textarea required value={report.summary_md}
            onInput={(e) => setReport({ ...report, summary_md: e.currentTarget.value })} /></label>
          <label>Agreements and differences<textarea value={report.consensus_md ?? ""}
            onInput={(e) => setReport({ ...report, consensus_md: e.currentTarget.value })} /></label>
          <label>Conclusion<textarea required value={report.conclusion_md}
            onInput={(e) => setReport({ ...report, conclusion_md: e.currentTarget.value })} /></label>
          <button class="btn btn-primary" disabled={closing || !report.summary_md.trim() || !report.conclusion_md.trim()}>
            Pin conclusion
          </button>
        </form>
      )}
      {debate ? <div class="debate-log">
        {pin && <article class="ask-answer" id={`thread-msg-${pin.message_id}`}>
          <strong>{thread.conclusion_fallback ? "Hub fallback" : "Pinned conclusion"}</strong>
          <div class="msg-body" dangerouslySetInnerHTML={{ __html: renderSafeMarkdown(pin.body_md) }} />
        </article>}
        {detail?.debate_rounds?.map((ids, index) => (
          <details key={index} open={index + 1 === thread.current_round || ids.includes(focusMessageId ?? "")}>
            <summary>Round {index + 1} · {ids.length} replies</summary>
            {detail.messages.filter((m) => ids.includes(m.message_id)).map(renderReply)}
          </details>
        ))}
        {detail?.messages.filter((m) => {
          if (m.message_id === pin?.message_id || roundIds.has(m.message_id)) return false;
          // Keep the raw moderator response available through a direct history link.
          const raw = pin && thread.moderator_type === "worker" && m.sender_type === "worker"
            && m.sender_id === thread.moderator_id && detail.debate_rounds?.length;
          return !raw || focusMessageId === m.message_id;
        }).map(renderReply)}
        {live.map((run) => <div class="ask-answer" key={run.run_id}>@{run.worker_id} · {run.delta}</div>)}
      </div> : <div class="ask-answers">
        {thread?.participants.map((participant) => {
          const answers = detail?.messages.filter((message) => message.sender_type === "worker"
            && message.sender_id === participant.worker_id) ?? [];
          const stream = live.find((run) => run.worker_id === participant.worker_id);
          const status = participant.response_status === "pending" && stream
            ? "Responding" : participant.response_status;
          const isFocusedCard =
            (focusMessageId != null && answers.some((m) => m.message_id === focusMessageId)) ||
            (focusWorkerId != null && participant.worker_id === focusWorkerId);
          return (
            <details
              open
              id={`thread-worker-${participant.worker_id}`}
              data-worker-id={participant.worker_id}
              class={`ask-answer ${isFocusedCard ? "ask-answer-focused" : ""}`}
              key={participant.worker_id}
            >
              <summary>{participant.display_name} <span class="muted">{status}</span></summary>
              {participant.error_message && <p>{participant.error_message}</p>}
              {answers.map((message) => {
                const isFocusedMsg = focusMessageId === message.message_id;
                return (
                  <div
                    id={`thread-msg-${message.message_id}`}
                    data-message-id={message.message_id}
                    class={`msg-body ${isFocusedMsg ? "ask-answer-msg-focused" : ""}`}
                    key={message.message_id}
                    dangerouslySetInnerHTML={{
                      __html: renderSafeMarkdown(message.body_md),
                    }}
                  />
                );
              })}
              {open && participant.response_status === "pending" && stream && (
                <div class="msg-body" dangerouslySetInnerHTML={{
                  __html: renderSafeMarkdown(stream.delta),
                }} />
              )}
            </details>
          );
        })}
      </div>}
    </section>
  );
}
