import type { AmbientWorkerDto, PutAmbientWorkerRequest } from "../types";

export const AMBIENT_MAX_ENABLED = 3;
export const AMBIENT_POLICY_MAX_BYTES = 8192;
export const AMBIENT_DEBOUNCE_MS = { min: 500, max: 10_000, fallback: 1500 };
export const AMBIENT_COOLDOWN_SEC = { min: 5, max: 300, fallback: 15 };

/** What the ambient binding form shows; numbers stay text so an empty field is representable. */
export interface AmbientFormValues {
  enabled: boolean;
  listen_worker_messages: boolean;
  debounce_ms: string;
  cooldown_sec: string;
  interjection_policy_md: string;
}

/** Only the fields the admin has changed. */
export type AmbientDraft = Partial<AmbientFormValues>;

/** Overlays the admin's edits on the stored binding, or on the defaults of a new one. */
export function ambientFormValues(draft: AmbientDraft, stored?: AmbientWorkerDto): AmbientFormValues {
  return {
    enabled: stored?.enabled ?? true,
    listen_worker_messages: stored?.listen_worker_messages ?? false,
    debounce_ms: String(stored?.debounce_ms ?? AMBIENT_DEBOUNCE_MS.fallback),
    cooldown_sec: String(stored?.cooldown_sec ?? AMBIENT_COOLDOWN_SEC.fallback),
    interjection_policy_md: stored?.interjection_policy_md ?? "",
    ...draft,
  };
}

export function utf8ByteLength(text: string): number {
  return new TextEncoder().encode(text).length;
}

function inRange(text: string, range: { min: number; max: number }): boolean {
  const value = Number(text);
  return text.trim() !== "" && Number.isInteger(value) && value >= range.min && value <= range.max;
}

/** Returns the first problem that would make the hub reject the binding, or `null`. */
export function validateAmbientForm(
  workerId: string,
  values: AmbientFormValues,
  bindings: readonly AmbientWorkerDto[],
): string | null {
  if (!workerId) return "Choose a worker.";
  const others = bindings.filter((b) => b.enabled && b.worker_id !== workerId).length;
  if (values.enabled && others >= AMBIENT_MAX_ENABLED) {
    return `At most ${AMBIENT_MAX_ENABLED} listeners can be enabled in a room.`;
  }
  if (!inRange(values.debounce_ms, AMBIENT_DEBOUNCE_MS)) {
    return `Debounce must be a whole number from ${AMBIENT_DEBOUNCE_MS.min} to ${AMBIENT_DEBOUNCE_MS.max} ms.`;
  }
  if (!inRange(values.cooldown_sec, AMBIENT_COOLDOWN_SEC)) {
    return `Cooldown must be a whole number from ${AMBIENT_COOLDOWN_SEC.min} to ${AMBIENT_COOLDOWN_SEC.max} seconds.`;
  }
  if (utf8ByteLength(values.interjection_policy_md) > AMBIENT_POLICY_MAX_BYTES) {
    return `The interjection policy is longer than ${AMBIENT_POLICY_MAX_BYTES} bytes.`;
  }
  return null;
}

/**
 * Builds the `PUT` body. A stored binding gets only the edited fields, so that a change another
 * admin made to an untouched field survives; a binding that is not stored gets every shown value.
 */
export function buildAmbientRequest(
  workerId: string,
  draft: AmbientDraft,
  values: AmbientFormValues,
  stored: boolean,
): PutAmbientWorkerRequest {
  const { debounce_ms, cooldown_sec, ...rest } = stored ? draft : values;
  return {
    worker_id: workerId,
    ...rest,
    ...(debounce_ms === undefined ? {} : { debounce_ms: Number(debounce_ms) }),
    ...(cooldown_sec === undefined ? {} : { cooldown_sec: Number(cooldown_sec) }),
  };
}
