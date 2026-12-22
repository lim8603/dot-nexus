import { Fragment } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { ApiClientError } from "../lib/api";
import {
  classifyAttachmentRenderKind,
  formatBytes,
  renderSafeMarkdown,
} from "../lib/markdown";
import {
  actionNotice,
  activeComposer,
  activeRoom,
  activeRoomId,
  activeTimeline,
  adminUsersModalOpen,
  authMode,
  cancelRoomUpload,
  clearHighlightedMessage,
  clearRoomJumpFocusWindow,
  closeWorkerHistory,
  createNewRoom,
  globalError,
  highlightedMessageId,
  jumpToRoomMessage,
  killSwitch,
  loadOlderMessages,
  locks,
  me,
  pendingMessageJump,
  removeStagedAttachment,
  resyncRoomAfterLag,
  rooms,
  selectRoom,
  sendComposerMessage,
  sendMission,
  sendParallelAsk,
  setRoomDraft,
  signOut,
  theme,
  toggleTheme,
  uploadFilesForRoom,
  workers,
  wsState,
} from "../state/store";
import type { AttachmentDto, MessageDto } from "../types";
import { AdminUsersModal } from "./AdminUsersModal";
import { GuardrailBanners, GuardrailBar } from "./GuardrailBar";
import { LocksPanel } from "./LocksPanel";
import { MissionOptionsFields, missionOptionsError } from "./MissionOptions";
import { canManageThread, threadStatusLabel } from "./MissionThread";
import { ParallelAskOptions, ParallelAskThread, useRoomThreads } from "./ParallelAsk";
import { WorkerRunsDrawer, type ThreadJumpFocus } from "./WorkerRunsDrawer";
import { WorkersPanel } from "./WorkersPanel";

type MobileTab = "rooms" | "chat" | "workers";

function formatTime(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function AttachmentView({ att }: { att: AttachmentDto }) {
  const href = `/api/v1/files/${encodeURIComponent(att.attachment_id)}`;
  const kind = classifyAttachmentRenderKind(att);

  if (kind === "image") {
    return (
      <figure class="att-media">
        <a href={href} target="_blank" rel="noopener noreferrer">
          <img src={href} alt={att.filename} loading="lazy" class="att-image" />
        </a>
        <figcaption class="att-caption">
          <span>{att.filename}</span>
          <span class="muted">{formatBytes(att.byte_size)}</span>
        </figcaption>
      </figure>
    );
  }

  if (kind === "video") {
    return (
      <figure class="att-media">
        <video controls preload="metadata" class="att-video" src={href} />
        <figcaption class="att-caption">
          <span>{att.filename}</span>
          <span class="muted">{formatBytes(att.byte_size)}</span>
        </figcaption>
      </figure>
    );
  }

  return (
    <a class="att-card" href={href} download={att.filename}>
      <span class="att-card-name">{att.filename}</span>
      <span class="att-card-meta">
        {att.mime_type} · {formatBytes(att.byte_size)}
        {!att.is_inline_safe ? " · sandboxed download" : ""}
      </span>
    </a>
  );
}

function MessageRow({ msg, highlighted }: { msg: MessageDto; highlighted?: boolean }) {
  const html = renderSafeMarkdown(msg.body_md);
  const senderBadgeClass =
    msg.sender_type === "worker"
      ? "sender-worker"
      : msg.sender_type === "system"
        ? "sender-system"
        : "sender-human";

  return (
    <article
      id={`msg-${msg.message_id}`}
      data-message-id={msg.message_id}
      class={`msg-row ${highlighted ? "msg-row-highlighted" : ""}`}
    >
      <header class="msg-meta">
        <span class={`msg-sender ${senderBadgeClass}`}>
          {msg.sender_type === "worker" ? `@${msg.sender_id}` : msg.sender_display_name}
        </span>
        {msg.sender_type === "human" && (
          <span class="muted msg-handle">@{msg.sender_id}</span>
        )}
        {msg.is_interjection && (
          <span class="badge badge-muted" title="Posted without being addressed">🎧 Interjection</span>
        )}
        <span class="muted msg-seq">#{msg.seq_id}</span>
        <time class="muted msg-time" dateTime={msg.created_at}>
          {formatTime(msg.created_at)}
        </time>
      </header>

      {msg.body_md.trim().length > 0 && (
        <div class="msg-body markdown" dangerouslySetInnerHTML={{ __html: html }} />
      )}

      {msg.attachments.length > 0 && (
        <div class="msg-attachments">
          {msg.attachments.map((att) => (
            <AttachmentView key={att.attachment_id} att={att} />
          ))}
        </div>
      )}
    </article>
  );
}

/**
 * `SCR-002`: Main 3-column desktop workspace (`240px | 1fr | 300px`) with `< 1024px` mobile
 * 3-tab navigation (`ui_spec.md` §3).
 */
export function Workspace() {
  const [mobileTab, setMobileTab] = useState<MobileTab>("chat");
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false);
  const [showCreateRoom, setShowCreateRoom] = useState(false);
  const [roomSlug, setRoomSlug] = useState("");
  const [roomDesc, setRoomDesc] = useState("");
  const [creatingRoom, setCreatingRoom] = useState(false);
  const [dragActive, setDragActive] = useState(false);
  const [threadMode, setThreadMode] = useState<"chat" | "parallel" | "debate" | "mission">("chat");
  const parallelAsk = threadMode !== "chat";
  const [debate, setDebate] = useState<import("../types").DebateOptions>({
    moderator_type: "human", max_rounds: 3, time_limit_sec: 300,
  });
  const invalidDebate = threadMode === "debate" && (
    !Number.isInteger(debate.max_rounds) || debate.max_rounds < 1 || debate.max_rounds > 20 ||
    !Number.isInteger(debate.time_limit_sec) || debate.time_limit_sec < 30 || debate.time_limit_sec > 3600
  );
  const [mission, setMission] = useState<import("../types").MissionOptions>({
    max_turns: 20, time_limit_sec: 1800, require_plan_approval: true,
  });
  const [blindAsk, setBlindAsk] = useState(true);
  const [askWorkers, setAskWorkers] = useState<string[]>();
  const [selectedThread, setSelectedThread] = useState<{
    roomId: string;
    threadId: string;
    focusMessageId?: string | null;
    focusWorkerId?: string | null;
  }>();

  const fileInputRef = useRef<HTMLInputElement>(null);
  const composerInputRef = useRef<HTMLTextAreaElement>(null);
  const feedEndRef = useRef<HTMLDivElement>(null);
  const lastRenderedSeqRef = useRef<number>(0);
  const wasViewingArchiveRef = useRef<boolean>(false);

  const currentRoomId = activeRoomId.value;
  const currentMe = me.value;
  const currentRoom = activeRoom.value;
  const timeline = activeTimeline.value;
  const composer = activeComposer.value;
  const mode = authMode.value;
  const ks = killSwitch.value;
  const highlightedId = highlightedMessageId.value;
  const activeLockCount = locks.value.length;
  const onlineWorkerCount = workers.value.filter((w) => w.status !== "offline").length;
  const roomThreads = useRoomThreads(currentRoomId, currentMe !== null);
  const threadByRoot = new Map(roomThreads.map((thread) => [thread.root_message_id, thread]));
  const askTargetCount = askWorkers?.length
    ?? workers.value.filter((worker) => worker.status !== "offline").length;
  const askStopped = ks.global || ks.rooms.includes(currentRoomId) || currentRoom?.kill_switch;
  const threadBlocked = askStopped || composer.stagedAttachments.length > 0 || (threadMode === "mission"
    ? missionOptionsError(mission, askWorkers, workers.value) !== null
    : invalidDebate || askTargetCount < 2);

  const isViewingArchive = timeline.jumpFocusWindow !== null;

  // Auto-scroll to bottom when a newer message arrives in the active room,
  // unless the user is reading a detached archive window or focusing a jumped message (`REQ-084 R2`).
  useEffect(() => {
    const newest = timeline.messages[timeline.messages.length - 1]?.seq_id ?? 0;
    if (isViewingArchive) {
      wasViewingArchiveRef.current = true;
      return;
    }
    const returnedFromArchive = wasViewingArchiveRef.current;
    wasViewingArchiveRef.current = false;

    if (returnedFromArchive) {
      if (!timeline.loaded) {
        // Hold return-to-latest scroll until the unloaded room finishes loading (`REQ-085 R1`).
        wasViewingArchiveRef.current = true;
        return;
      }
      lastRenderedSeqRef.current = newest;
      if (pendingMessageJump.value === null) {
        feedEndRef.current?.scrollIntoView({ behavior: "smooth" });
      }
      return;
    }

    if (newest > lastRenderedSeqRef.current) {
      lastRenderedSeqRef.current = newest;
      if (pendingMessageJump.value === null) {
        feedEndRef.current?.scrollIntoView({ behavior: "smooth" });
      }
    }
  }, [timeline.messages.length, timeline.loaded, currentRoomId, isViewingArchive]);

  // Scroll smoothly to a jumped message (from Worker Run History) and clear highlight after a brief pulse.
  useEffect(() => {
    if (!highlightedId) return;
    const raf = window.requestAnimationFrame(() => {
      const target = document.getElementById(`msg-${highlightedId}`);
      target?.scrollIntoView({ behavior: "smooth", block: "center" });
    });
    const timer = window.setTimeout(() => {
      clearHighlightedMessage();
    }, 2800);
    return () => {
      window.cancelAnimationFrame(raf);
      window.clearTimeout(timer);
    };
  }, [highlightedId, currentRoomId, timeline.messages.length]);

  useEffect(() => {
    lastRenderedSeqRef.current = 0;
    setMobileMenuOpen(false);
  }, [currentRoomId]);

  const handleJumpToMessage = async (
    roomId: string,
    messageId: string,
    seqId: number | null,
  ) => {
    const result = await jumpToRoomMessage(roomId, messageId, seqId);
    closeWorkerHistory();
    setMobileTab("chat");
    if (!result.found && result.reason) {
      actionNotice.value = result.reason;
    }
  };

  const handleOpenThreadFromHistory = async (
    roomId: string,
    threadId: string,
    focus?: ThreadJumpFocus,
  ) => {
    await selectRoom(roomId);
    setSelectedThread({
      roomId,
      threadId,
      focusMessageId: focus?.messageId ?? null,
      focusWorkerId: focus?.workerId ?? null,
    });
    closeWorkerHistory();
    setMobileTab("chat");
  };

  const handleCreateRoom = async (e: Event) => {
    e.preventDefault();
    const slug = roomSlug.trim().toLowerCase();
    if (!slug) return;
    setCreatingRoom(true);
    globalError.value = null;
    try {
      await createNewRoom({
        name: slug,
        description: roomDesc.trim() || undefined,
      });
      setRoomSlug("");
      setRoomDesc("");
      setShowCreateRoom(false);
      setMobileTab("chat");
    } catch (err) {
      globalError.value =
        err instanceof ApiClientError ? err.message : "Failed to create room.";
    } finally {
      setCreatingRoom(false);
    }
  };

  const handleSend = async (e?: Event) => {
    if (e) e.preventDefault();
    if (parallelAsk) {
      if (threadBlocked) return;
      const threadId = threadMode === "mission"
        ? await sendMission(currentRoomId, askWorkers, mission)
        : await sendParallelAsk(currentRoomId, askWorkers, blindAsk, threadMode === "debate" ? debate : undefined);
      if (threadId !== null) setSelectedThread({ roomId: currentRoomId, threadId });
      return;
    }
    await sendComposerMessage(currentRoomId);
  };

  const onKeyDownComposer = (e: KeyboardEvent) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      void handleSend();
    }
  };

  const wsBadgeClass =
    wsState.value === "connected"
      ? "badge-ok"
      : wsState.value === "resyncing"
        ? "badge-warn"
        : "badge-muted";

  return (
    <div class="workspace-shell">
      <header class={`topbar ${mobileMenuOpen ? "topbar-mobile-open" : ""}`}>
        <div class="topbar-left">
          <img src="/icons/icon.svg" alt="dot-nexus" class="topbar-logo" />
          <strong class="topbar-brand">dot-nexus</strong>
          {currentRoom && (
            <>
              <span class="topbar-sep">/</span>
              <span class="topbar-room">#{currentRoom.name}</span>
              <GuardrailBar />
            </>
          )}
          <button
            type="button"
            class="btn btn-ghost btn-sm topbar-mobile-toggle"
            aria-expanded={mobileMenuOpen}
            aria-label={mobileMenuOpen ? "Hide menu" : "Show session menu"}
            onClick={() => setMobileMenuOpen((v) => !v)}
          >
            {mobileMenuOpen ? "Done" : "Menu"}
          </button>
        </div>

        <div class={`topbar-right ${mobileMenuOpen ? "topbar-right-open" : ""}`}>
          {!mode.auth_enabled && <span class="badge badge-warn">--no-auth Mode</span>}
          {mode.is_up_mode && (
            <span
              class="badge badge-warn"
              title="Same OS user local workers — run hub/agent separately for OS isolation"
            >
              Tier 1 (up)
            </span>
          )}
          <span class={`badge ${wsBadgeClass}`}>WS: {wsState.value}</span>
          {currentMe && (
            <span class="badge badge-accent">
              {currentMe.display_name} ({currentMe.role})
            </span>
          )}
          {currentMe?.role === "admin" && (
            <button
              type="button"
              class="btn btn-ghost btn-sm"
              onClick={() => {
                adminUsersModalOpen.value = true;
              }}
            >
              Users
            </button>
          )}
          <button type="button" class="btn btn-ghost btn-sm" onClick={toggleTheme}>
            {theme.value === "dark" ? "Light" : "Dark"}
          </button>
          <button type="button" class="btn btn-ghost btn-sm" onClick={() => void signOut()}>
            Logout
          </button>
        </div>
      </header>

      <GuardrailBanners />

      {timeline.resyncError && (
        <div class="banner banner-warn" role="alert">
          <span>
            Message resync interrupted for #{currentRoom?.name ?? currentRoomId}:{" "}
            {timeline.resyncError}
          </span>
          <button
            type="button"
            class="btn btn-ghost btn-xs"
            disabled={timeline.resyncInProgress}
            onClick={() => void resyncRoomAfterLag(currentRoomId)}
          >
            {timeline.resyncInProgress ? "Retrying..." : "Retry Resync"}
          </button>
        </div>
      )}

      {globalError.value && (
        <div class="banner banner-error" role="alert">
          <span>{globalError.value}</span>
          <button
            type="button"
            class="btn btn-ghost btn-xs"
            onClick={() => {
              globalError.value = null;
            }}
          >
            Dismiss
          </button>
        </div>
      )}

      <main class="workspace-grid">
        {/* Left Sidebar: Rooms & Shared Locks */}
        <aside class={`pane pane-left ${mobileTab === "rooms" ? "mobile-active" : ""}`}>
          <section class="panel-section">
            <div class="panel-head">
              <h3>Rooms</h3>
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                onClick={() => setShowCreateRoom((v) => !v)}
              >
                {showCreateRoom ? "Cancel" : "+ New"}
              </button>
            </div>

            {showCreateRoom && (
              <form class="create-room-form" onSubmit={handleCreateRoom}>
                <input
                  type="text"
                  class="input input-sm"
                  placeholder="room-slug (lowercase)"
                  value={roomSlug}
                  onInput={(e) => setRoomSlug((e.currentTarget as HTMLInputElement).value)}
                  disabled={creatingRoom}
                  autoFocus
                />
                <input
                  type="text"
                  class="input input-sm"
                  placeholder="Description (optional)"
                  value={roomDesc}
                  onInput={(e) => setRoomDesc((e.currentTarget as HTMLInputElement).value)}
                  disabled={creatingRoom}
                />
                <button type="submit" class="btn btn-primary btn-xs" disabled={creatingRoom}>
                  {creatingRoom ? "Creating..." : "Create Room"}
                </button>
              </form>
            )}

            <ul class="room-list">
              {rooms.value.map((room) => {
                const selected = room.room_id === currentRoomId;
                const roomStopped = room.kill_switch || ks.rooms.includes(room.room_id);
                return (
                  <li key={room.room_id}>
                    <button
                      type="button"
                      class={`room-item ${selected ? "room-item-active" : ""}`}
                      onClick={() => {
                        void selectRoom(room.room_id);
                        setMobileTab("chat");
                      }}
                    >
                      <span class="room-item-name">#{room.name}</span>
                      <span class="room-item-badges">
                        {roomStopped && <span class="badge badge-error">Stopped</span>}
                        {room.ambient_worker_count > 0 && (
                          <span
                            class="badge badge-muted"
                            title={`Ambient listeners: ${room.ambient_worker_ids.map((id) => `@${id}`).join(", ")}`}
                          >
                            🎧 {room.ambient_worker_count} ambient
                          </span>
                        )}
                      </span>
                    </button>
                  </li>
                );
              })}
            </ul>
          </section>

          <LocksPanel />
        </aside>

        {/* Center Pane: Timeline & Composer */}
        <section
          class={`pane pane-center ${mobileTab === "chat" ? "mobile-active" : ""} ${
            dragActive ? "drop-active" : ""
          }`}
          onDragOver={(e) => {
            e.preventDefault();
            setDragActive(true);
          }}
          onDragLeave={() => setDragActive(false)}
          onDrop={(e) => {
            e.preventDefault();
            setDragActive(false);
            if (!parallelAsk && e.dataTransfer?.files?.length) {
              void uploadFilesForRoom(currentRoomId, e.dataTransfer.files);
            }
          }}
        >
          <div class="timeline-feed">
            {timeline.jumpFocusWindow ? (
              <div class="banner banner-muted archive-jump-banner" role="status">
                <span>
                  Viewing archived history around #{timeline.jumpFocusWindow.targetSeqId}.
                </span>
                <button
                  type="button"
                  class="btn btn-ghost btn-xs"
                  onClick={() => {
                    clearHighlightedMessage();
                    void clearRoomJumpFocusWindow(currentRoomId);
                  }}
                >
                  Return to latest messages
                </button>
              </div>
            ) : (
              timeline.hasMore && (
                <div class="load-older-wrap">
                  <button
                    type="button"
                    class="btn btn-ghost btn-sm"
                    disabled={timeline.loadingOlder}
                    onClick={() => void loadOlderMessages(currentRoomId)}
                  >
                    {timeline.loadingOlder ? "Loading..." : "Load older messages"}
                  </button>
                </div>
              )
            )}

            {(() => {
              const displayedMessages = timeline.jumpFocusWindow
                ? timeline.jumpFocusWindow.messages
                : timeline.messages;
              if (timeline.loading && displayedMessages.length === 0) {
                return <p class="muted empty-feed">Loading messages...</p>;
              }
              if (displayedMessages.length === 0) {
                return (
                  <p class="muted empty-feed">
                    No messages in #{currentRoom?.name ?? currentRoomId} yet. Start the conversation
                    below.
                  </p>
                );
              }
              return displayedMessages.map((msg) => {
                const thread = threadByRoot.get(msg.message_id);
                return (
                  <Fragment key={msg.message_id}>
                    <MessageRow msg={msg} highlighted={highlightedId === msg.message_id} />
                    {thread && (
                      <button
                        class="btn btn-ghost btn-sm thread-link"
                        onClick={() =>
                          setSelectedThread({ roomId: currentRoomId, threadId: thread.thread_id })
                        }
                      >
                        {thread.kind === "mission" ? `${thread.status === "awaiting_approval" && canManageThread(thread)
                          ? "Review mission plan" : "Open mission"} · ${threadStatusLabel(thread.status)} · Turns ${thread.used_turns}/${thread.max_turns}`
                          : thread.kind === "debate" ? `Open debate · Round ${thread.current_round}/${thread.max_rounds} · ${thread.status}` : <>Open Parallel Ask ·{" "}
                        {thread.participants.filter((p) => p.response_status !== "pending").length}/
                        {thread.participants.length} settled</>}
                      </button>
                    )}
                  </Fragment>
                );
              });
            })()}
            <div ref={feedEndRef} />
          </div>

          {selectedThread?.roomId === currentRoomId && (
            <ParallelAskThread
              key={selectedThread.threadId}
              threadId={selectedThread.threadId}
              focusMessageId={selectedThread.focusMessageId}
              focusWorkerId={selectedThread.focusWorkerId}
              onClose={() => setSelectedThread(undefined)}
            />
          )}

          <div class="composer">
            {composer.error && (
              <div class="alert alert-error" role="alert">
                {composer.error}
              </div>
            )}

            {composer.activeUploads.length > 0 && (
              <div class="upload-progress-list">
                {composer.activeUploads.map((u) => {
                  const pct =
                    u.total > 0 ? Math.min(100, Math.round((u.loaded / u.total) * 100)) : 0;
                  return (
                    <div key={u.id} class="upload-progress-item">
                      <span>
                        Uploading {u.filename} ({pct}%)
                      </span>
                      <button
                        type="button"
                        class="btn btn-ghost btn-xs"
                        onClick={() => cancelRoomUpload(currentRoomId, u.id)}
                      >
                        Cancel
                      </button>
                    </div>
                  );
                })}
              </div>
            )}

            {composer.stagedAttachments.length > 0 && (
              <div class="staged-list">
                {composer.stagedAttachments.map((att) => (
                  <span key={att.attachment_id} class="staged-chip">
                    {att.filename} ({formatBytes(att.byte_size)})
                    <button
                      type="button"
                      class="chip-remove"
                      onClick={() => removeStagedAttachment(currentRoomId, att.attachment_id)}
                      aria-label={`Remove ${att.filename}`}
                    >
                      ×
                    </button>
                  </span>
                ))}
              </div>
            )}

            <div class="composer-mode">
              <label><input type="checkbox" checked={threadMode === "parallel"} disabled={composer.sending}
                onChange={(e) => setThreadMode(e.currentTarget.checked ? "parallel" : "chat")} /> Parallel Ask</label>
              <label><input type="checkbox" checked={threadMode === "debate"} disabled={composer.sending}
                onChange={(e) => setThreadMode(e.currentTarget.checked ? "debate" : "chat")} /> Roundtable debate</label>
              <label><input type="checkbox" checked={threadMode === "mission"} disabled={composer.sending}
                onChange={(e) => setThreadMode(e.currentTarget.checked ? "mission" : "chat")} /> Autonomous mission</label>
            </div>
            {threadMode === "mission" && (
              <MissionOptionsFields
                options={mission}
                setOptions={setMission}
                selectedWorkers={askWorkers}
                setSelectedWorkers={setAskWorkers}
                disabled={composer.sending}
              />
            )}
            {(threadMode === "parallel" || threadMode === "debate") && (
              <ParallelAskOptions
                debate={threadMode === "debate" ? debate : undefined}
                setDebate={setDebate}
                blind={blindAsk}
                setBlind={setBlindAsk}
                selectedWorkers={askWorkers}
                setSelectedWorkers={setAskWorkers}
                disabled={composer.sending}
                targetCount={askTargetCount}
              />
            )}
            <form class="composer-form" onSubmit={handleSend}>
              <input
                ref={fileInputRef}
                type="file"
                multiple
                class="sr-only"
                onChange={(e) => {
                  const input = e.currentTarget as HTMLInputElement;
                  if (input.files && input.files.length > 0) {
                    void uploadFilesForRoom(currentRoomId, input.files);
                    input.value = "";
                  }
                }}
              />
              <button
                type="button"
                class="btn btn-ghost"
                disabled={parallelAsk}
                onClick={() => fileInputRef.current?.click()}
                title="Attach files (streaming upload)"
              >
                Attach
              </button>
              <textarea
                ref={composerInputRef}
                class="composer-input"
                rows={2}
                placeholder={threadMode === "mission" ? "Describe the mission goal…"
                  : threadMode === "debate" ? "Enter a topic for discussion…" : parallelAsk
                  ? "Ask the selected workers a question…"
                  : `Message #${currentRoom?.name ?? "general"} (Markdown supported, Enter to send)...`}
                value={composer.draft}
                onInput={(e) =>
                  setRoomDraft(currentRoomId, (e.currentTarget as HTMLTextAreaElement).value)
                }
                onKeyDown={onKeyDownComposer}
                disabled={composer.sending}
              />
              <button
                type="submit"
                class="btn btn-primary"
                disabled={
                  composer.sending ||
                  composer.activeUploads.length > 0 ||
                  (parallelAsk
                    ? threadBlocked || !composer.draft.trim()
                    : !composer.draft.trim() && composer.stagedAttachments.length === 0)
                }
              >
                {composer.sending ? "Sending..." : threadMode === "mission" ? "Start mission"
                  : threadMode === "debate" ? "Start debate" : parallelAsk ? "Ask workers" : "Send"}
              </button>
            </form>
          </div>
        </section>

        {/* Right Sidebar: Multi-Human Presence & Active Workers */}
        <aside class={`pane pane-right ${mobileTab === "workers" ? "mobile-active" : ""}`}>
          <WorkersPanel
            onMentionInserted={() => {
              setMobileTab("chat");
              composerInputRef.current?.focus();
            }}
          />
        </aside>
      </main>

      {/* Mobile (<1024px) Bottom 3-Tab Navigation (`SCR-005`) */}
      <nav class="mobile-tabs" role="tablist" aria-label="Workspace navigation">
        <button
          type="button"
          role="tab"
          aria-selected={mobileTab === "rooms"}
          class={`mobile-tab ${mobileTab === "rooms" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("rooms")}
        >
          <span>Rooms & Locks</span>
          {activeLockCount > 0 && <span class="badge badge-warn">{activeLockCount}</span>}
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={mobileTab === "chat"}
          class={`mobile-tab ${mobileTab === "chat" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("chat")}
        >
          <span>{currentRoom ? `#${currentRoom.name}` : "Chat"}</span>
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={mobileTab === "workers"}
          class={`mobile-tab ${mobileTab === "workers" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("workers")}
        >
          <span>Workers</span>
          <span class="badge badge-muted">{onlineWorkerCount}</span>
        </button>
      </nav>

      <WorkerRunsDrawer
        onJumpToMessage={handleJumpToMessage}
        onOpenThread={handleOpenThreadFromHistory}
      />
      <AdminUsersModal />
    </div>
  );
}
