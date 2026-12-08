import { useEffect, useState } from "preact/hooks";
import { ApiClientError, concludeThread, listRoomThreads, readThread } from "../lib/api";
import { renderSafeMarkdown } from "../lib/markdown";
import { me, threadRevision, threadStreams, workers } from "../state/store";
import type { ThreadDetail, ThreadDto } from "../types";

export function useRoomThreads(roomId: string, enabled: boolean): ThreadDto[] {
  const [result, setResult] = useState<{ roomId: string; threads: ThreadDto[] }>();
  const revision = threadRevision.value;
  useEffect(() => {
    if (!enabled) {
      setResult(undefined);
      return;
    }
    const request = new AbortController();
    void listRoomThreads(roomId, request.signal).then(({ threads }) => {
      if (!request.signal.aborted) setResult({ roomId, threads });
    }).catch(() => {
      // A reconnect or subsequent thread update will reload the room.
    });
    return () => request.abort();
  }, [roomId, revision, enabled]);
  return enabled && result?.roomId === roomId ? result.threads : [];
}

interface OptionsProps {
  selectedWorkers: string[] | undefined;
  setSelectedWorkers: (ids: string[] | undefined) => void;
  blind: boolean;
  setBlind: (blind: boolean) => void;
  disabled: boolean;
  targetCount: number;
}

export function ParallelAskOptions({
  selectedWorkers, setSelectedWorkers, blind, setBlind, disabled, targetCount,
}: OptionsProps) {
  return (
    <fieldset class="ask-options" disabled={disabled}>
      <legend>Parallel Ask</legend>
      <label>
        <input
          type="checkbox"
          checked={selectedWorkers === undefined}
          onChange={(e) => setSelectedWorkers(e.currentTarget.checked ? undefined : [])}
        />
        All active workers
      </label>
      <label>
        <input
          type="checkbox"
          checked={blind}
          onChange={(e) => setBlind(e.currentTarget.checked)}
        />
        Keep answers private from other workers until the thread closes
      </label>
      {selectedWorkers !== undefined && (
        <div class="ask-targets" aria-label="Workers">
          {workers.value.map((worker) => (
            <label key={worker.worker_id}>
              <input
                type="checkbox"
                checked={selectedWorkers.includes(worker.worker_id)}
                onChange={(e) => setSelectedWorkers(e.currentTarget.checked
                  ? [...selectedWorkers, worker.worker_id]
                  : selectedWorkers.filter((id) => id !== worker.worker_id))}
              />
              {worker.display_name} {worker.status === "offline" && "(offline)"}
            </label>
          ))}
        </div>
      )}
      {targetCount < 2 && <p class="muted">Choose at least two workers.</p>}
    </fieldset>
  );
}

interface ThreadPanelProps {
  threadId: string;
  onClose: () => void;
}

export function ParallelAskThread({ threadId, onClose }: ThreadPanelProps) {
  const [detail, setDetail] = useState<ThreadDetail>();
  const [error, setError] = useState<string>();
  const [closing, setClosing] = useState(false);
  const closeRequest = useState(() => new AbortController())[0];
  const revision = threadRevision.value;
  useEffect(() => () => closeRequest.abort(), [closeRequest]);
  useEffect(() => {
    const request = new AbortController();
    void readThread(threadId, request.signal).then((response) => {
      if (!request.signal.aborted) {
        setDetail(response);
        setError(undefined);
      }
    }).catch((err: unknown) => {
      if (!request.signal.aborted) {
        setError(err instanceof ApiClientError ? err.message : "Failed to load the thread.");
      }
    });
    return () => request.abort();
  }, [threadId, revision]);

  const thread = detail?.thread;
  const open = thread?.status === "open";
  const total = thread?.participants.length ?? 0;
  const settled = thread?.participants.filter((p) => p.response_status !== "pending").length ?? 0;
  const mayEnd = me.value?.role === "admin" || me.value?.human_id === thread?.created_by;
  const live = Object.values(threadStreams.value).filter((run) => run.thread_id === threadId);

  const end = async () => {
    setClosing(true);
    setError(undefined);
    try {
      await concludeThread(threadId, closeRequest.signal);
      if (!closeRequest.signal.aborted) threadRevision.value += 1;
    } catch (err) {
      if (!closeRequest.signal.aborted) {
        setError(err instanceof ApiClientError ? err.message : "Failed to end the thread.");
      }
    } finally {
      if (!closeRequest.signal.aborted) setClosing(false);
    }
  };

  return (
    <section class="ask-thread" aria-label="Parallel Ask thread">
      <header class="ask-thread-header">
        <h2>Parallel Ask</h2>
        {thread && <span role="status">{settled}/{total} settled · {
          open ? (thread.blind_mode ? "Blind collection" : "Collecting answers") : thread.status
        }</span>}
        {open && mayEnd && (
          <button class="btn btn-ghost btn-sm" disabled={closing} onClick={() => void end()}>
            {closing ? "Ending…" : "End collection"}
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
      <div class="ask-answers">
        {thread?.participants.map((participant) => {
          const answers = detail?.messages.filter((message) => message.sender_type === "worker"
            && message.sender_id === participant.worker_id) ?? [];
          const stream = live.find((run) => run.worker_id === participant.worker_id);
          const status = participant.response_status === "pending" && stream
            ? "Responding" : participant.response_status;
          return (
            <details open class="ask-answer" key={participant.worker_id}>
              <summary>{participant.display_name} <span class="muted">{status}</span></summary>
              {participant.error_message && <p>{participant.error_message}</p>}
              {answers.map((message) => (
                <div class="msg-body" key={message.message_id} dangerouslySetInnerHTML={{
                  __html: renderSafeMarkdown(message.body_md),
                }} />
              ))}
              {open && participant.response_status === "pending" && stream && (
                <div class="msg-body" dangerouslySetInnerHTML={{
                  __html: renderSafeMarkdown(stream.delta),
                }} />
              )}
            </details>
          );
        })}
      </div>
    </section>
  );
}
