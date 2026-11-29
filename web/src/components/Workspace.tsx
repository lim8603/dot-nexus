import { useEffect, useRef, useState } from "preact/hooks";
import { ApiClientError } from "../lib/api";
import {
  classifyAttachmentRenderKind,
  formatBytes,
  renderSafeMarkdown,
} from "../lib/markdown";
import {
  activeComposer,
  activeRoom,
  activeRoomId,
  activeTimeline,
  adminUsersModalOpen,
  authMode,
  cancelRoomUpload,
  createNewRoom,
  globalError,
  humansOnline,
  killSwitch,
  loadOlderMessages,
  locks,
  me,
  removeStagedAttachment,
  resyncRoomAfterLag,
  rooms,
  selectRoom,
  sendComposerMessage,
  setRoomDraft,
  signOut,
  theme,
  toggleTheme,
  uploadFilesForRoom,
  waiters,
  workers,
  wsState,
} from "../state/store";
import type { AttachmentDto, MessageDto } from "../types";
import { AdminUsersModal } from "./AdminUsersModal";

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

function MessageRow({ msg }: { msg: MessageDto }) {
  const html = renderSafeMarkdown(msg.body_md);
  const senderBadgeClass =
    msg.sender_type === "worker"
      ? "sender-worker"
      : msg.sender_type === "system"
        ? "sender-system"
        : "sender-human";

  return (
    <article class="msg-row">
      <header class="msg-meta">
        <span class={`msg-sender ${senderBadgeClass}`}>
          {msg.sender_type === "worker" ? `@${msg.sender_id}` : msg.sender_display_name}
        </span>
        {msg.sender_type === "human" && (
          <span class="muted msg-handle">@{msg.sender_id}</span>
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
  const [showCreateRoom, setShowCreateRoom] = useState(false);
  const [roomSlug, setRoomSlug] = useState("");
  const [roomDesc, setRoomDesc] = useState("");
  const [creatingRoom, setCreatingRoom] = useState(false);
  const [dragActive, setDragActive] = useState(false);

  const fileInputRef = useRef<HTMLInputElement>(null);
  const feedEndRef = useRef<HTMLDivElement>(null);
  const lastRenderedSeqRef = useRef<number>(0);

  const currentRoomId = activeRoomId.value;
  const currentMe = me.value;
  const currentRoom = activeRoom.value;
  const timeline = activeTimeline.value;
  const composer = activeComposer.value;
  const mode = authMode.value;
  const ks = killSwitch.value;
  const isRoomKilled =
    ks.global || (currentRoom !== null && ks.rooms.includes(currentRoom.room_id));
  const isBudgetReached =
    currentRoom !== null &&
    currentRoom.turn_budget > 0 &&
    currentRoom.auto_turn_count >= currentRoom.turn_budget;

  // Auto-scroll to bottom when a newer message arrives in the active room.
  useEffect(() => {
    const newest = timeline.messages[timeline.messages.length - 1]?.seq_id ?? 0;
    if (newest > lastRenderedSeqRef.current) {
      lastRenderedSeqRef.current = newest;
      feedEndRef.current?.scrollIntoView({ behavior: "smooth" });
    }
  }, [timeline.messages.length, currentRoomId]);

  useEffect(() => {
    lastRenderedSeqRef.current = 0;
  }, [currentRoomId]);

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
      <header class="topbar">
        <div class="topbar-left">
          <img src="/icons/icon.svg" alt="dot-nexus" class="topbar-logo" />
          <strong class="topbar-brand">dot-nexus</strong>
          {currentRoom && (
            <>
              <span class="topbar-sep">/</span>
              <span class="topbar-room">#{currentRoom.name}</span>
              <span class="badge badge-muted">
                Leader:{" "}
                {currentRoom.leader_type === "none"
                  ? "Unassigned"
                  : currentRoom.leader_type === "worker"
                    ? `@${currentRoom.leader_id ?? ""}`
                    : (currentRoom.leader_id ?? "Human")}
              </span>
              <span class="badge badge-muted">
                Turns: {currentRoom.auto_turn_count}/{currentRoom.turn_budget}
              </span>
            </>
          )}
        </div>

        <div class="topbar-right">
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

      {isRoomKilled && (
        <div class="banner banner-error" role="alert">
          Kill Switch active ({ks.global ? "Global" : `#${currentRoom?.name ?? ""}`}) — autonomous
          dispatches are paused until an Admin resumes.
        </div>
      )}

      {!isRoomKilled && isBudgetReached && (
        <div class="banner banner-warn" role="status">
          Autonomous turn budget reached ({currentRoom?.auto_turn_count}/{currentRoom?.turn_budget}
          ) — send a Human message to reset the counter.
        </div>
      )}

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
                      {room.ambient_worker_count > 0 && (
                        <span class="badge badge-muted">{room.ambient_worker_count} ambient</span>
                      )}
                    </button>
                  </li>
                );
              })}
            </ul>
          </section>

          <section class="panel-section">
            <div class="panel-head">
              <h3>Shared Locks ({locks.value.length})</h3>
            </div>
            {locks.value.length === 0 ? (
              <p class="muted small-note">No active resource locks.</p>
            ) : (
              <ul class="lock-list">
                {locks.value.map((lk) => {
                  const q = waiters.value.filter((w) => w.resource_name === lk.resource_name);
                  return (
                    <li key={lk.resource_name} class="lock-card">
                      <div class="lock-title">
                        <strong>{lk.resource_name}</strong>
                        <span class="muted">lease #{lk.lease_id}</span>
                      </div>
                      <div class="muted">Owner: @{lk.owner_worker_id}</div>
                      {lk.reason && <div class="lock-reason">{lk.reason}</div>}
                      {q.length > 0 && (
                        <div class="muted">
                          Queue: {q.map((w) => `@${w.worker_id}`).join(", ")}
                        </div>
                      )}
                    </li>
                  );
                })}
              </ul>
            )}
          </section>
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
            if (e.dataTransfer?.files?.length) {
              void uploadFilesForRoom(currentRoomId, e.dataTransfer.files);
            }
          }}
        >
          <div class="timeline-feed">
            {timeline.hasMore && (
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
            )}

            {timeline.loading && timeline.messages.length === 0 ? (
              <p class="muted empty-feed">Loading messages...</p>
            ) : timeline.messages.length === 0 ? (
              <p class="muted empty-feed">
                No messages in #{currentRoom?.name ?? currentRoomId} yet. Start the conversation
                below.
              </p>
            ) : (
              timeline.messages.map((msg) => <MessageRow key={msg.message_id} msg={msg} />)
            )}
            <div ref={feedEndRef} />
          </div>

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
                onClick={() => fileInputRef.current?.click()}
                title="Attach files (streaming upload)"
              >
                Attach
              </button>
              <textarea
                class="composer-input"
                rows={2}
                placeholder={`Message #${currentRoom?.name ?? "general"} (Markdown supported, Enter to send)...`}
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
                  (!composer.draft.trim() && composer.stagedAttachments.length === 0)
                }
              >
                {composer.sending ? "Sending..." : "Send"}
              </button>
            </form>
          </div>
        </section>

        {/* Right Sidebar: Multi-Human Presence & Active Workers */}
        <aside class={`pane pane-right ${mobileTab === "workers" ? "mobile-active" : ""}`}>
          <section class="panel-section">
            <div class="panel-head">
              <h3>Online Humans ({humansOnline.value.length})</h3>
            </div>
            <ul class="presence-list">
              {humansOnline.value.map((h) => (
                <li key={h.human_id} class="presence-item">
                  <span class="status-dot dot-online" />
                  <span class="presence-name">{h.display_name}</span>
                  <span class={`badge ${h.role === "admin" ? "badge-accent" : "badge-muted"}`}>
                    {h.role}
                  </span>
                  {h.active_room_id && (
                    <span class="muted presence-room">
                      #
                      {rooms.value.find((r) => r.room_id === h.active_room_id)?.name ??
                        h.active_room_id}
                    </span>
                  )}
                </li>
              ))}
            </ul>
          </section>

          <section class="panel-section">
            <div class="panel-head">
              <h3>Workers ({workers.value.length})</h3>
            </div>
            {workers.value.length === 0 ? (
              <p class="muted small-note">
                No workers connected yet. Connect a daemon with <code>dot-nexus agent</code>.
              </p>
            ) : (
              <ul class="worker-list">
                {workers.value.map((w) => {
                  const dotClass =
                    w.status === "idle"
                      ? "dot-online"
                      : w.status === "busy"
                        ? "dot-busy"
                        : "dot-offline";
                  const ctxPct =
                    w.context_pct !== null
                      ? Math.min(100, Math.max(0, Math.round(w.context_pct)))
                      : null;
                  return (
                    <li key={w.worker_id} class="worker-card">
                      <div class="worker-head">
                        <span class={`status-dot ${dotClass}`} />
                        <strong>@{w.worker_id}</strong>
                        <span class="badge badge-muted">{w.status}</span>
                      </div>
                      <div class="muted worker-sub">
                        {w.adapter_kind} · {w.model_id} · {w.host_name}
                      </div>
                      {ctxPct !== null && (
                        <div class="ctx-wrap">
                          <div class="ctx-label">
                            <span>Context ({w.context_metric_kind ?? "est"})</span>
                            <span>{ctxPct}%</span>
                          </div>
                          <div class="ctx-bar">
                            <div class="ctx-fill" style={{ width: `${ctxPct}%` }} />
                          </div>
                        </div>
                      )}
                      {w.skills.length > 0 && (
                        <div class="skill-chips">
                          {w.skills.map((s) => (
                            <span key={s} class="badge badge-muted">
                              {s}
                            </span>
                          ))}
                        </div>
                      )}
                    </li>
                  );
                })}
              </ul>
            )}
          </section>
        </aside>
      </main>

      {/* Mobile (<1024px) Bottom 3-Tab Navigation (`SCR-005`) */}
      <nav class="mobile-tabs" aria-label="Workspace navigation">
        <button
          type="button"
          class={`mobile-tab ${mobileTab === "rooms" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("rooms")}
        >
          Rooms & Locks
        </button>
        <button
          type="button"
          class={`mobile-tab ${mobileTab === "chat" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("chat")}
        >
          Chat
        </button>
        <button
          type="button"
          class={`mobile-tab ${mobileTab === "workers" ? "mobile-tab-active" : ""}`}
          onClick={() => setMobileTab("workers")}
        >
          People & Workers
        </button>
      </nav>

      <AdminUsersModal />
    </div>
  );
}
