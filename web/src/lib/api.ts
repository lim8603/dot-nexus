import type {
  AmbientWorkersResponse,
  AttachmentDto,
  AuthModeResponse,
  CancelLockWaitResponse,
  CreateHumanRequest,
  CreateRoomRequest,
  ErrorEnvelope,
  HumanIdentity,
  HumanListResponse,
  HumanWithTokenResponse,
  KillSwitchRequest,
  KillSwitchResponse,
  KillSwitchStateDto,
  LockListResponse,
  LocalLlmProfile,
  LocalLlmSelection,
  MessageDto,
  MessageListResponse,
  MissionCommand,
  ParallelAskRequest,
  ParallelAskResponse,
  PostMessageRequest,
  PutAmbientWorkerRequest,
  ReleaseLockResponse,
  ResumeKillSwitchRequest,
  RevokeHumanResponse,
  RoomListResponse,
  RoomSummary,
  SetRoomBudgetRequest,
  SetRoomLeaderRequest,
  ThreadDetail,
  ThreadDto,
  ThreadSummary,
  TransferLeaderRequest,
  TriggerHandoffRequest,
  TriggerHandoffResponse,
  UpdateHumanRequest,
  WorkerKickResponse,
  WorkerRunListResponse,
  WorkerRunStatus,
} from "../types";

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details?: Record<string, unknown>;

  constructor(
    status: number,
    code: string,
    message: string,
    details?: Record<string, unknown>,
  ) {
    super(message);
    this.name = "ApiClientError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

async function parseErrorResponse(res: Response): Promise<ApiClientError> {
  try {
    const body = (await res.json()) as Partial<ErrorEnvelope>;
    if (body.error && typeof body.error.code === "string") {
      return new ApiClientError(
        res.status,
        body.error.code,
        body.error.message || res.statusText,
        body.error.details && typeof body.error.details === "object"
          ? (body.error.details as Record<string, unknown>)
          : undefined,
      );
    }
  } catch {
    // Fall through to status text.
  }
  return new ApiClientError(
    res.status,
    res.status === 401 ? "ERR_UNAUTHORIZED" : "ERR_HTTP",
    res.statusText || `HTTP ${res.status}`,
  );
}

async function requestJson<T>(
  path: string,
  init: RequestInit = {},
): Promise<T> {
  const headers = new Headers(init.headers);
  if (init.body && !(init.body instanceof FormData) && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  const res = await fetch(path, {
    ...init,
    credentials: "same-origin",
    headers,
  });
  if (!res.ok) {
    throw await parseErrorResponse(res);
  }
  return (await res.json()) as T;
}

export function getAuthMode(): Promise<AuthModeResponse> {
  return requestJson<AuthModeResponse>("/api/v1/auth/mode");
}

const localLlmPath = "/api/v1/admin/llm";

export function listLocalLlmProfiles(signal?: AbortSignal) {
  return requestJson<LocalLlmProfile[]>(localLlmPath, { signal });
}

export function listLocalLlmModels(base_url: string, api_key: string | undefined) {
  return requestJson<{ models: string[] }>(`${localLlmPath}/models`, {
    method: "POST",
    body: JSON.stringify({ base_url, api_key }),
  });
}

export function checkLocalLlm(selection: LocalLlmSelection) {
  return requestJson<{ ok: boolean }>(`${localLlmPath}/check`, {
    method: "POST",
    body: JSON.stringify(selection),
  });
}

export function startLocalLlm(selection: LocalLlmSelection & { worker_id: string; display_name: string }) {
  return requestJson<LocalLlmProfile>(`${localLlmPath}/start`, {
    method: "POST",
    body: JSON.stringify(selection),
  });
}

export function stopLocalLlm(workerId: string) {
  return requestJson<{ ok: boolean }>(`${localLlmPath}/${encodeURIComponent(workerId)}/stop`, {
    method: "POST",
  });
}

export function deleteLocalLlm(workerId: string) {
  return requestJson<{ ok: boolean }>(`${localLlmPath}/${encodeURIComponent(workerId)}`, {
    method: "DELETE",
  });
}

const ambientPath = (roomId: string) =>
  `/api/v1/admin/rooms/${encodeURIComponent(roomId)}/ambient-workers`;

export function listAmbientWorkers(roomId: string, signal?: AbortSignal) {
  return requestJson<AmbientWorkersResponse>(ambientPath(roomId), { signal });
}

/** Adds or changes one binding and returns the room's whole list. */
export function putAmbientWorker(roomId: string, req: PutAmbientWorkerRequest) {
  return requestJson<AmbientWorkersResponse>(ambientPath(roomId), {
    method: "PUT",
    body: JSON.stringify(req),
  });
}

export function deleteAmbientWorker(roomId: string, workerId: string) {
  const query = new URLSearchParams({ worker_id: workerId });
  return requestJson<AmbientWorkersResponse>(`${ambientPath(roomId)}?${query}`, {
    method: "DELETE",
  });
}

export function getAuthMe(): Promise<HumanIdentity> {
  return requestJson<HumanIdentity>("/api/v1/auth/me");
}

export function loginWithToken(token: string): Promise<HumanIdentity> {
  return requestJson<HumanIdentity>("/api/v1/auth/login", {
    method: "POST",
    body: JSON.stringify({ token }),
  });
}

export function createNoAuthSession(displayName?: string): Promise<HumanIdentity> {
  return requestJson<HumanIdentity>("/api/v1/auth/no-auth-session", {
    method: "POST",
    body: JSON.stringify(displayName ? { display_name: displayName } : {}),
  });
}

export function logoutSession(): Promise<{ logged_out: boolean }> {
  return requestJson<{ logged_out: boolean }>("/api/v1/auth/logout", {
    method: "POST",
  });
}

export function listRooms(): Promise<RoomListResponse> {
  return requestJson<RoomListResponse>("/api/v1/rooms");
}

export function createRoom(req: CreateRoomRequest): Promise<RoomSummary> {
  return requestJson<RoomSummary>("/api/v1/rooms", {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export interface ListMessagesOptions {
  afterSeq?: number;
  beforeSeq?: number;
  threadId?: string;
  includeThreads?: boolean;
  limit?: number;
}

export function listMessages(
  roomId: string,
  opts: ListMessagesOptions = {},
): Promise<MessageListResponse> {
  const params = new URLSearchParams();
  if (opts.afterSeq !== undefined) params.set("after_seq", String(opts.afterSeq));
  if (opts.beforeSeq !== undefined) params.set("before_seq", String(opts.beforeSeq));
  if (opts.threadId) params.set("thread_id", opts.threadId);
  if (opts.includeThreads) params.set("include_threads", "true");
  if (opts.limit !== undefined) params.set("limit", String(opts.limit));
  const qs = params.toString();
  const encodedRoom = encodeURIComponent(roomId);
  return requestJson<MessageListResponse>(
    `/api/v1/rooms/${encodedRoom}/messages${qs ? `?${qs}` : ""}`,
  );
}

export function postMessage(
  roomId: string,
  req: PostMessageRequest,
): Promise<MessageDto> {
  return requestJson<MessageDto>(`/api/v1/rooms/${encodeURIComponent(roomId)}/messages`, {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function createParallelAsk(
  roomId: string,
  req: ParallelAskRequest,
): Promise<ParallelAskResponse> {
  return requestJson(`/api/v1/rooms/${encodeURIComponent(roomId)}/threads`, {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function listRoomThreads(roomId: string, signal: AbortSignal): Promise<{ threads: ThreadDto[] }> {
  return requestJson(`/api/v1/rooms/${encodeURIComponent(roomId)}/threads`, { signal });
}

export function readThread(threadId: string, signal: AbortSignal): Promise<ThreadDetail> {
  return requestJson(`/api/v1/threads/${encodeURIComponent(threadId)}`, { signal });
}

export function concludeThread(threadId: string, signal: AbortSignal, conclusion?: import("../types").DebateConclusion): Promise<ThreadSummary> {
  return requestJson(`/api/v1/threads/${encodeURIComponent(threadId)}/conclude`, {
    method: "POST",
    body: conclusion ? JSON.stringify(conclusion) : undefined,
    signal,
  });
}

export function sendMissionCommand(threadId: string, command: MissionCommand, signal: AbortSignal): Promise<unknown> {
  const { kind, ...body } = command;
  const [method, path] = {
    ready: ["POST", "ready-for-approval"],
    decide: ["POST", "approve"],
    resume: ["POST", "resume"],
    moderator: ["PUT", "moderator"],
    add_task: ["POST", "tasks"],
    update_task: ["PATCH", "tasks"],
    delete_task: ["DELETE", "tasks"],
  }[kind] as [string, string];
  return requestJson(`/api/v1/threads/${encodeURIComponent(threadId)}/${path}`, {
    method,
    body: JSON.stringify(body),
    signal,
  });
}

/**
 * Streams a multipart file upload to `POST /api/v1/rooms/{room_id}/files` with real-time
 * progress reporting and `AbortSignal` cancellation (`FR-003`).
 */
export function uploadRoomFile(
  roomId: string,
  file: File,
  onProgress?: (loaded: number, total: number) => void,
  signal?: AbortSignal,
): Promise<AttachmentDto> {
  return new Promise<AttachmentDto>((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", `/api/v1/rooms/${encodeURIComponent(roomId)}/files`, true);
    xhr.withCredentials = true;

    const onAbort = () => {
      xhr.abort();
      reject(new ApiClientError(0, "ERR_CANCELLED", "Upload cancelled."));
    };
    if (signal) {
      if (signal.aborted) {
        onAbort();
        return;
      }
      signal.addEventListener("abort", onAbort, { once: true });
    }

    const cleanup = () => {
      if (signal) {
        signal.removeEventListener("abort", onAbort);
      }
    };

    xhr.upload.onprogress = (ev) => {
      if (onProgress) {
        const total = ev.lengthComputable && ev.total > 0 ? ev.total : file.size;
        onProgress(ev.loaded, total);
      }
    };

    xhr.onerror = () => {
      cleanup();
      reject(new ApiClientError(0, "ERR_NETWORK", "Network error during file upload."));
    };

    xhr.onload = () => {
      cleanup();
      if (xhr.status >= 200 && xhr.status < 300) {
        try {
          resolve(JSON.parse(xhr.responseText) as AttachmentDto);
        } catch {
          reject(new ApiClientError(xhr.status, "ERR_PARSE", "Invalid upload response."));
        }
        return;
      }
      try {
        const body = JSON.parse(xhr.responseText) as Partial<ErrorEnvelope>;
        if (body.error && typeof body.error.code === "string") {
          reject(
            new ApiClientError(
              xhr.status,
              body.error.code,
              body.error.message || xhr.statusText,
            ),
          );
          return;
        }
      } catch {
        // Ignore parse failure.
      }
      reject(
        new ApiClientError(
          xhr.status,
          "ERR_UPLOAD_FAILED",
          xhr.statusText || `Upload failed (HTTP ${xhr.status})`,
        ),
      );
    };

    const form = new FormData();
    form.append("file", file, file.name);
    xhr.send(form);
  });
}

export function adminListHumans(): Promise<HumanListResponse> {
  return requestJson<HumanListResponse>("/api/v1/admin/humans");
}

export function adminCreateHuman(
  req: CreateHumanRequest,
): Promise<HumanWithTokenResponse> {
  return requestJson<HumanWithTokenResponse>("/api/v1/admin/humans", {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function adminUpdateHuman(
  humanId: string,
  req: UpdateHumanRequest,
): Promise<{ human_id: string }> {
  return requestJson<{ human_id: string }>(
    `/api/v1/admin/humans/${encodeURIComponent(humanId)}`,
    {
      method: "PATCH",
      body: JSON.stringify(req),
    },
  );
}

export function adminRotateHumanToken(
  humanId: string,
): Promise<HumanWithTokenResponse> {
  return requestJson<HumanWithTokenResponse>(
    `/api/v1/admin/humans/${encodeURIComponent(humanId)}/rotate-token`,
    { method: "POST" },
  );
}

export function adminRevokeHuman(humanId: string): Promise<RevokeHumanResponse> {
  return requestJson<RevokeHumanResponse>(
    `/api/v1/admin/humans/${encodeURIComponent(humanId)}/revoke`,
    { method: "POST" },
  );
}

// --- Shared resource locks & FIFO (`TASK-006`, `TASK-008`, `interface_contract.md` §2.4/§2.6) ---

export function listLocks(): Promise<LockListResponse> {
  return requestJson<LockListResponse>("/api/v1/locks");
}

export function adminForceReleaseLock(resourceName: string): Promise<ReleaseLockResponse> {
  return requestJson<ReleaseLockResponse>(
    `/api/v1/admin/locks/${encodeURIComponent(resourceName)}/force-release`,
    { method: "POST" },
  );
}

export function adminRemoveLockWaiter(
  resourceName: string,
  workerId: string,
): Promise<CancelLockWaitResponse> {
  return requestJson<CancelLockWaitResponse>(
    `/api/v1/admin/locks/${encodeURIComponent(resourceName)}/waiters/${encodeURIComponent(workerId)}`,
    { method: "DELETE" },
  );
}

// --- Dynamic leader, room turn budget, Kill Switch & Resume (`TASK-007`, `TASK-008`) ---

export function adminSetRoomLeader(
  roomId: string,
  req: SetRoomLeaderRequest,
): Promise<RoomSummary> {
  return requestJson<RoomSummary>(
    `/api/v1/admin/rooms/${encodeURIComponent(roomId)}/leader`,
    {
      method: "PUT",
      body: JSON.stringify(req),
    },
  );
}

export function transferRoomLeader(
  roomId: string,
  req: TransferLeaderRequest,
): Promise<RoomSummary> {
  return requestJson<RoomSummary>(
    `/api/v1/rooms/${encodeURIComponent(roomId)}/leader/transfer`,
    {
      method: "POST",
      body: JSON.stringify(req),
    },
  );
}

export function adminSetRoomBudget(
  roomId: string,
  req: SetRoomBudgetRequest,
): Promise<RoomSummary> {
  return requestJson<RoomSummary>(
    `/api/v1/admin/rooms/${encodeURIComponent(roomId)}/budget`,
    {
      method: "PUT",
      body: JSON.stringify(req),
    },
  );
}

export function adminTriggerKillSwitch(
  req: KillSwitchRequest,
): Promise<KillSwitchResponse> {
  return requestJson<KillSwitchResponse>("/api/v1/admin/kill-switch", {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function adminResumeKillSwitch(
  req: ResumeKillSwitchRequest,
): Promise<KillSwitchStateDto> {
  return requestJson<KillSwitchStateDto>("/api/v1/admin/resume", {
    method: "POST",
    body: JSON.stringify(req),
  });
}

export function adminKickWorker(workerId: string): Promise<WorkerKickResponse> {
  return requestJson<WorkerKickResponse>(
    `/api/v1/admin/workers/${encodeURIComponent(workerId)}/kick`,
    { method: "POST" },
  );
}

export function triggerWorkerHandoff(
  workerId: string,
  req: TriggerHandoffRequest = {},
): Promise<TriggerHandoffResponse> {
  return requestJson<TriggerHandoffResponse>(
    `/api/v1/workers/${encodeURIComponent(workerId)}/handoff`,
    {
      method: "POST",
      body: JSON.stringify(req),
    },
  );
}

export interface ListWorkerRunsOptions {
  status?: WorkerRunStatus;
  roomId?: string;
  hideNoReply?: boolean;
  beforeRunId?: string;
  limit?: number;
  signal?: AbortSignal;
}

/**
 * Fetches newest-first worker run history (`GET /api/v1/workers/{worker_id}/runs`, `FR-016`).
 */
export function listWorkerRuns(
  workerId: string,
  opts: ListWorkerRunsOptions = {},
): Promise<WorkerRunListResponse> {
  const params = new URLSearchParams();
  if (opts.status) params.set("status", opts.status);
  if (opts.roomId) params.set("room_id", opts.roomId);
  if (opts.hideNoReply) params.set("hide_no_reply", "true");
  if (opts.beforeRunId) params.set("before_run_id", opts.beforeRunId);
  if (opts.limit !== undefined) params.set("limit", String(opts.limit));
  const qs = params.toString();
  return requestJson<WorkerRunListResponse>(
    `/api/v1/workers/${encodeURIComponent(workerId)}/runs${qs ? `?${qs}` : ""}`,
    opts.signal ? { signal: opts.signal } : {},
  );
}
