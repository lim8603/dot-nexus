import type { UiClientFrame, UiServerFrame } from "../types";

export type WsConnectionState =
  | "disconnected"
  | "connecting"
  | "connected"
  | "resyncing";

export interface WsClientCallbacks {
  onStateChange: (state: WsConnectionState) => void;
  onFrame: (frame: UiServerFrame, isReconnect: boolean) => void;
  onSessionRevoked: (reason: string) => void;
}

/**
 * Resilient `WS /ws/ui` transport client (`interface_contract.md` §3.1, `REQ-026 R4`, `REQ-027 R2`):
 * - Uses same-origin `HttpOnly` session cookie (never passes credentials in URL query strings).
 * - Immediately halts reconnect on application close code `4001` (session revoked/expired).
 * - Reconnects with capped exponential backoff (`500ms..=5s`) on `resync.required` / close `4002`
 *   or transient network drops and flags `isReconnect = true` on `snapshot.init` so the store
 *   replays missed room+thread messages via REST `after_seq&include_threads=true`.
 */
export class UiWsClient {
  private ws: WebSocket | null = null;
  private reconnectTimer: number | null = null;
  private backoffMs = 500;
  private stopped = true;
  private hasConnectedOnce = false;
  private pendingReconnectResync = false;
  private subscribedRoomId: string | null = null;
  private readonly callbacks: WsClientCallbacks;

  constructor(callbacks: WsClientCallbacks) {
    this.callbacks = callbacks;
  }

  start(initialRoomId: string | null): void {
    this.stopped = false;
    this.subscribedRoomId = initialRoomId;
    this.backoffMs = 500;
    this.connect();
  }

  stop(): void {
    this.stopped = true;
    this.clearReconnectTimer();
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      try {
        sock.close(1000, "client logout");
      } catch {
        // Ignore close errors on already-closed sockets.
      }
    }
    this.callbacks.onStateChange("disconnected");
  }

  subscribeRoom(roomId: string): void {
    this.subscribedRoomId = roomId;
    this.sendFrame({
      type: "room.subscribe",
      payload: { room_id: roomId },
    });
  }

  private sendFrame(frame: UiClientFrame): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(frame));
    }
  }

  private connect(): void {
    if (this.stopped) return;
    this.clearReconnectTimer();

    const wsProto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${wsProto}//${window.location.host}/ws/ui`;
    this.callbacks.onStateChange(
      this.pendingReconnectResync ? "resyncing" : "connecting",
    );

    const sock = new WebSocket(url);
    this.ws = sock;

    sock.onopen = () => {
      if (this.ws !== sock) return;
      this.backoffMs = 500;
      this.callbacks.onStateChange(
        this.pendingReconnectResync ? "resyncing" : "connected",
      );
      if (this.subscribedRoomId) {
        this.sendFrame({
          type: "room.subscribe",
          payload: { room_id: this.subscribedRoomId },
        });
      }
    };

    sock.onmessage = (event) => {
      if (this.ws !== sock || typeof event.data !== "string") return;
      let frame: UiServerFrame;
      try {
        frame = JSON.parse(event.data) as UiServerFrame;
      } catch {
        return;
      }

      if (frame.type === "resync.required") {
        this.pendingReconnectResync = true;
        this.callbacks.onStateChange("resyncing");
      }

      const isReconnectSnapshot =
        frame.type === "snapshot.init" &&
        (this.hasConnectedOnce || this.pendingReconnectResync);

      if (frame.type === "snapshot.init") {
        this.hasConnectedOnce = true;
        this.pendingReconnectResync = false;
        this.callbacks.onStateChange("connected");
      }

      this.callbacks.onFrame(frame, isReconnectSnapshot);
    };

    sock.onclose = (ev) => {
      if (this.ws !== sock) return;
      this.ws = null;

      if (this.stopped) {
        this.callbacks.onStateChange("disconnected");
        return;
      }

      // 4001: server explicitly revoked/rotated/expired this Human session.
      if (ev.code === 4001) {
        this.stopped = true;
        this.callbacks.onStateChange("disconnected");
        this.callbacks.onSessionRevoked(
          ev.reason || "Session was revoked or expired. Please sign in again.",
        );
        return;
      }

      // 4002 or unexpected disconnect: reconnect and resync missed messages via REST.
      this.pendingReconnectResync = true;
      this.callbacks.onStateChange("resyncing");
      this.scheduleReconnect();
    };

    sock.onerror = () => {
      // Browser fires `onclose` immediately after `onerror`; let `onclose` handle backoff.
    };
  }

  private scheduleReconnect(): void {
    if (this.stopped) return;
    this.clearReconnectTimer();
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 5000);
    this.reconnectTimer = window.setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, delay);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}
