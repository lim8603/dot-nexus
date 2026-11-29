import { computed, signal } from "@preact/signals";
import {
  ApiClientError,
  createNoAuthSession,
  createRoom,
  getAuthMe,
  getAuthMode,
  listMessages,
  loginWithToken,
  logoutSession,
  postMessage,
} from "../lib/api";
import { UiWsClient, type WsConnectionState } from "../lib/ws";
import type {
  AuthModeResponse,
  CreateRoomRequest,
  HumanIdentity,
  HumanPresenceDto,
  KillSwitchStateDto,
  LockWaiterDto,
  MessageDto,
  ResourceLockDto,
  RoomSummary,
  UiServerFrame,
  WorkerSummary,
} from "../types";

export interface RoomTimelineState {
  messages: MessageDto[];
  loaded: boolean;
  loading: boolean;
  loadingOlder: boolean;
  hasMore: boolean;
  oldestCursor: number | null;
  lastRoomSeq: number;
}

const EMPTY_TIMELINE: RoomTimelineState = {
  messages: [],
  loaded: false,
  loading: false,
  loadingOlder: false,
  hasMore: false,
  oldestCursor: null,
  lastRoomSeq: 0,
};

/**
 * Pure helper that merges incoming messages into an ascending `seq_id` list with strict
 * deduplication by `seq_id` (`REQ-026 R4`, `REQ-027 R2`).
 */
export function mergeMessagesAsc(
  existing: readonly MessageDto[],
  incoming: readonly MessageDto[],
): MessageDto[] {
  if (incoming.length === 0) return existing.slice();
  const bySeq = new Map<number, MessageDto>();
  for (const m of existing) {
    bySeq.set(m.seq_id, m);
  }
  for (const m of incoming) {
    bySeq.set(m.seq_id, m);
  }
  return Array.from(bySeq.values()).sort((a, b) => a.seq_id - b.seq_id);
}

/**
 * Pure helper that computes the highest `seq_id` seen across all timelines of a room so WS lag
 * replay (`after_seq=<lastRoomSeq>&include_threads=true`) never skips messages.
 */
export function computeMaxSeq(currentMax: number, items: readonly MessageDto[]): number {
  let maxSeq = currentMax;
  for (const m of items) {
    if (m.seq_id > maxSeq) maxSeq = m.seq_id;
  }
  return maxSeq;
}

// --- Core reactive signals ---
export const authMode = signal<AuthModeResponse>({
  auth_enabled: true,
  tls_enabled: false,
  is_up_mode: false,
});
export const me = signal<HumanIdentity | null>(null);
export const authReady = signal<boolean>(false);
export const authError = signal<string | null>(null);
export const sessionNotice = signal<string | null>(null);

export const theme = signal<"dark" | "light">(loadInitialTheme());
export const wsState = signal<WsConnectionState>("disconnected");

export const rooms = signal<RoomSummary[]>([]);
export const activeRoomId = signal<string>("general");
export const timelines = signal<Record<string, RoomTimelineState>>({});
export const humansOnline = signal<HumanPresenceDto[]>([]);
export const workers = signal<WorkerSummary[]>([]);
export const locks = signal<ResourceLockDto[]>([]);
export const waiters = signal<LockWaiterDto[]>([]);
export const killSwitch = signal<KillSwitchStateDto>({ global: false, rooms: [] });

export const adminUsersModalOpen = signal<boolean>(false);
export const globalError = signal<string | null>(null);

export const activeRoom = computed<RoomSummary | null>(() => {
  const list = rooms.value;
  const id = activeRoomId.value;
  return list.find((r) => r.room_id === id) ?? list[0] ?? null;
});

export const activeTimeline = computed<RoomTimelineState>(() => {
  const id = activeRoomId.value;
  return timelines.value[id] ?? EMPTY_TIMELINE;
});

function loadInitialTheme(): "dark" | "light" {
  try {
    const saved = window.localStorage.getItem("dot-nexus-theme");
    if (saved === "light" || saved === "dark") {
      document.documentElement.setAttribute("data-theme", saved);
      return saved;
    }
  } catch {
    // Ignore storage access errors in restricted contexts.
  }
  document.documentElement.setAttribute("data-theme", "dark");
  return "dark";
}

export function toggleTheme(): void {
  const next = theme.value === "dark" ? "light" : "dark";
  theme.value = next;
  document.documentElement.setAttribute("data-theme", next);
  try {
    window.localStorage.setItem("dot-nexus-theme", next);
  } catch {
    // Ignore storage write failures.
  }
}

const wsClient = new UiWsClient({
  onStateChange(state) {
    wsState.value = state;
  },
  onFrame(frame, isReconnect) {
    handleWsFrame(frame, isReconnect);
  },
  onSessionRevoked(reason) {
    handleForcedSignOut(reason);
  },
});

function handleForcedSignOut(reason: string): void {
  wsClient.stop();
  me.value = null;
  adminUsersModalOpen.value = false;
  sessionNotice.value = reason;
}

function updateTimeline(
  roomId: string,
  updater: (prev: RoomTimelineState) => RoomTimelineState,
): void {
  const prevMap = timelines.value;
  const prev = prevMap[roomId] ?? EMPTY_TIMELINE;
  timelines.value = {
    ...prevMap,
    [roomId]: updater(prev),
  };
}

function upsertRoom(updated: RoomSummary): void {
  const current = rooms.value;
  const idx = current.findIndex((r) => r.room_id === updated.room_id);
  if (idx === -1) {
    rooms.value = [...current, updated];
  } else {
    const copy = current.slice();
    copy[idx] = updated;
    rooms.value = copy;
  }
}

function handleWsFrame(frame: UiServerFrame, isReconnect: boolean): void {
  switch (frame.type) {
    case "snapshot.init": {
      const snap = frame.payload as {
        me: HumanIdentity;
        humans_online: HumanPresenceDto[];
        rooms: RoomSummary[];
        workers: WorkerSummary[];
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
        kill_switch: KillSwitchStateDto;
      };
      me.value = snap.me;
      humansOnline.value = snap.humans_online;
      rooms.value = snap.rooms;
      workers.value = snap.workers;
      locks.value = snap.locks;
      waiters.value = snap.waiters;
      killSwitch.value = snap.kill_switch;

      const currentId = activeRoomId.value;
      const validId = snap.rooms.some((r) => r.room_id === currentId)
        ? currentId
        : (snap.rooms[0]?.room_id ?? "general");
      activeRoomId.value = validId;
      wsClient.subscribeRoom(validId);

      if (isReconnect) {
        void resyncRoomAfterLag(validId);
      } else {
        void ensureRoomLoaded(validId);
      }
      break;
    }
    case "human.presence_updated": {
      const p = frame.payload as { humans_online: HumanPresenceDto[] };
      humansOnline.value = p.humans_online;
      break;
    }
    case "room.updated": {
      upsertRoom(frame.payload as RoomSummary);
      break;
    }
    case "ambient.updated": {
      const p = frame.payload as { room_id: string; ambient_worker_count: number };
      rooms.value = rooms.value.map((r) =>
        r.room_id === p.room_id
          ? { ...r, ambient_worker_count: p.ambient_worker_count }
          : r,
      );
      break;
    }
    case "message.created": {
      const msg = frame.payload as MessageDto;
      updateTimeline(msg.room_id, (prev) => ({
        ...prev,
        lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, [msg]),
        // Main room feed displays `thread_id === null`; thread messages still advance `lastRoomSeq`.
        messages:
          msg.thread_id === null
            ? mergeMessagesAsc(prev.messages, [msg])
            : prev.messages,
      }));
      break;
    }
    case "worker.updated": {
      const updated = frame.payload as WorkerSummary;
      const list = workers.value;
      const idx = list.findIndex((w) => w.worker_id === updated.worker_id);
      if (idx === -1) {
        workers.value = [...list, updated];
      } else {
        const copy = list.slice();
        copy[idx] = updated;
        workers.value = copy;
      }
      break;
    }
    case "lock.updated": {
      const p = frame.payload as {
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
      };
      locks.value = p.locks;
      waiters.value = p.waiters;
      break;
    }
    case "kill_switch.updated": {
      killSwitch.value = frame.payload as KillSwitchStateDto;
      break;
    }
    case "resync.required": {
      // Server immediately closes with 4002; `UiWsClient` reconnects and triggers `resyncRoomAfterLag`.
      break;
    }
    default:
      break;
  }
}

export async function bootstrapApp(): Promise<void> {
  authReady.value = false;
  authError.value = null;
  try {
    const mode = await getAuthMode();
    authMode.value = mode;

    try {
      const identity = await getAuthMe();
      me.value = identity;
      wsClient.start(activeRoomId.value);
      return;
    } catch (err) {
      if (!(err instanceof ApiClientError && err.status === 401)) {
        throw err;
      }
    }

    // In `--no-auth` mode, automatically bootstrap the local-admin session cookie (`ui_spec.md` SCR-001).
    if (!mode.auth_enabled) {
      const identity = await createNoAuthSession();
      me.value = identity;
      wsClient.start(activeRoomId.value);
    }
  } catch (err) {
    authError.value =
      err instanceof Error ? err.message : "Failed to connect to dot-nexus hub.";
  } finally {
    authReady.value = true;
  }
}

export async function signInWithHumanToken(rawToken: string): Promise<void> {
  const trimmed = rawToken.trim();
  authError.value = null;
  sessionNotice.value = null;

  if (!trimmed) {
    authError.value = "Please enter your individual Human token (dnx_h_...).";
    return;
  }
  if (trimmed.startsWith("dnx_w_") || trimmed.startsWith("dnx_c_")) {
    authError.value =
      "Worker tokens (dnx_w_ / dnx_c_) cannot access the Web UI. Please enter an individual Human token (dnx_h_...).";
    return;
  }

  try {
    const identity = await loginWithToken(trimmed);
    me.value = identity;
    timelines.value = {};
    wsClient.start(activeRoomId.value);
  } catch (err) {
    if (err instanceof ApiClientError) {
      authError.value = err.message;
    } else {
      authError.value = "Sign in failed. Please check your token and try again.";
    }
  }
}

export async function signOut(): Promise<void> {
  wsClient.stop();
  try {
    await logoutSession();
  } catch {
    // Even if session already expired, clear local state cleanly.
  }
  me.value = null;
  rooms.value = [];
  timelines.value = {};
  humansOnline.value = [];
  workers.value = [];
  locks.value = [];
  waiters.value = [];
  adminUsersModalOpen.value = false;
  sessionNotice.value = null;
}

export async function selectRoom(roomId: string): Promise<void> {
  activeRoomId.value = roomId;
  wsClient.subscribeRoom(roomId);
  await ensureRoomLoaded(roomId);
}

export async function ensureRoomLoaded(roomId: string): Promise<void> {
  const existing = timelines.value[roomId];
  if (existing && (existing.loaded || existing.loading)) {
    return;
  }

  updateTimeline(roomId, (prev) => ({ ...prev, loading: true }));
  try {
    const page = await listMessages(roomId, { limit: 50 });
    updateTimeline(roomId, (prev) => {
      const merged = mergeMessagesAsc(prev.messages, page.messages);
      return {
        ...prev,
        messages: merged,
        loaded: true,
        loading: false,
        hasMore: page.has_more,
        oldestCursor: page.next_seq,
        lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
      };
    });
  } catch (err) {
    updateTimeline(roomId, (prev) => ({ ...prev, loading: false }));
    handleApiFailure(err);
  }
}

export async function loadOlderMessages(roomId: string): Promise<void> {
  const current = timelines.value[roomId];
  if (!current || !current.hasMore || current.loadingOlder || current.oldestCursor === null) {
    return;
  }

  updateTimeline(roomId, (prev) => ({ ...prev, loadingOlder: true }));
  try {
    const page = await listMessages(roomId, {
      beforeSeq: current.oldestCursor,
      limit: 50,
    });
    updateTimeline(roomId, (prev) => ({
      ...prev,
      messages: mergeMessagesAsc(prev.messages, page.messages),
      loadingOlder: false,
      hasMore: page.has_more,
      oldestCursor: page.next_seq,
      lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
    }));
  } catch (err) {
    updateTimeline(roomId, (prev) => ({ ...prev, loadingOlder: false }));
    handleApiFailure(err);
  }
}

/**
 * Replays missed messages across both the main timeline and all threads of `roomId` after a WS
 * lag / reconnect (`REQ-026 R4`, `REQ-027 R2`), deduplicating strictly by `seq_id`.
 */
export async function resyncRoomAfterLag(roomId: string): Promise<void> {
  const current = timelines.value[roomId];
  if (!current || !current.loaded) {
    await ensureRoomLoaded(roomId);
    return;
  }

  let cursor = current.lastRoomSeq;
  try {
    // Bounded safety cap (25 pages = 5,000 messages) prevents infinite loops on abnormal states.
    for (let pageIdx = 0; pageIdx < 25; pageIdx += 1) {
      const page = await listMessages(roomId, {
        afterSeq: cursor,
        includeThreads: true,
        limit: 200,
      });
      if (page.messages.length > 0) {
        const mainMsgs = page.messages.filter((m) => m.thread_id === null);
        updateTimeline(roomId, (prev) => ({
          ...prev,
          messages: mergeMessagesAsc(prev.messages, mainMsgs),
          lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
        }));
      }
      if (!page.has_more || page.next_seq === null) {
        break;
      }
      cursor = page.next_seq;
    }
  } catch (err) {
    handleApiFailure(err);
  }
}

export async function createNewRoom(req: CreateRoomRequest): Promise<RoomSummary> {
  const room = await createRoom(req);
  upsertRoom(room);
  await selectRoom(room.room_id);
  return room;
}

export async function sendRoomMessage(
  roomId: string,
  bodyMd: string,
  attachmentIds: string[],
): Promise<MessageDto> {
  const msg = await postMessage(roomId, {
    body_md: bodyMd,
    thread_id: null,
    attachment_ids: attachmentIds,
  });
  updateTimeline(roomId, (prev) => ({
    ...prev,
    messages: mergeMessagesAsc(prev.messages, [msg]),
    lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, [msg]),
  }));
  return msg;
}

function handleApiFailure(err: unknown): void {
  if (err instanceof ApiClientError && err.status === 401) {
    handleForcedSignOut("Session expired or revoked. Please sign in again.");
    return;
  }
  globalError.value =
    err instanceof Error ? err.message : "An unexpected error occurred.";
}
