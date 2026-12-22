import { workers } from "../state/store";
import type { MissionOptions, WorkerSummary } from "../types";
import { WorkerTargets } from "./WorkerTargets";

/** Planning is read-only, so the chair needs a connected daemon that can enforce it. */
export function isPlanningChair(worker: WorkerSummary): boolean {
  return worker.mode === "daemon" && worker.supports_readonly_plan && worker.status !== "offline";
}

/** Mirrors the hub's mission bounds so the composer can explain why it cannot start. */
export function missionOptionsError(
  options: MissionOptions,
  selectedWorkers: string[] | undefined,
  known: WorkerSummary[],
): string | null {
  if (!inRange(options.max_turns, 3, 100)) {
    return "Enter at least 3 turns (3–100) so the mission can plan, execute and conclude.";
  }
  if (!inRange(options.time_limit_sec, 60, 14400)) {
    return "Enter a whole number of seconds from 60 to 14400.";
  }
  const chairs = known.filter(isPlanningChair);
  if (options.moderator_id) {
    return chairs.some((worker) => worker.worker_id === options.moderator_id)
      ? null
      : "The selected chair is not available. Choose a connected daemon that supports read-only planning.";
  }
  return chairs.some((worker) => selectedWorkers?.includes(worker.worker_id) ?? true)
    ? null
    : "A mission needs a chair: a connected daemon that supports read-only planning.";
}

function inRange(value: number, min: number, max: number): boolean {
  return Number.isInteger(value) && value >= min && value <= max;
}

interface Props {
  options: MissionOptions;
  setOptions: (options: MissionOptions) => void;
  selectedWorkers: string[] | undefined;
  setSelectedWorkers: (ids: string[] | undefined) => void;
  disabled: boolean;
}

export function MissionOptionsFields({
  options, setOptions, selectedWorkers, setSelectedWorkers, disabled,
}: Props) {
  const chairs = workers.value.filter(isPlanningChair);
  const error = missionOptionsError(options, selectedWorkers, workers.value);
  const chairGone = options.moderator_id && !chairs.some((w) => w.worker_id === options.moderator_id);
  const number = (key: "max_turns" | "time_limit_sec", label: string, min: number, max: number) => (
    <label>{label}
      <input type="number" name={key} min={min} max={max}
        value={Number.isNaN(options[key]) ? "" : options[key]}
        aria-invalid={!inRange(options[key], min, max)}
        onInput={(event) => setOptions({ ...options, [key]: event.currentTarget.valueAsNumber })} />
    </label>
  );
  return (
    <fieldset class="ask-options" disabled={disabled}>
      <legend>Autonomous mission</legend>
      <div class="debate-controls">
        <label>Chair
          <select value={options.moderator_id ?? ""}
            onChange={(event) => setOptions({ ...options, moderator_id: event.currentTarget.value || undefined })}>
            <option value="">Automatic</option>
            {chairGone && <option value={options.moderator_id}>@{options.moderator_id} (unavailable)</option>}
            {chairs.map((worker) => <option key={worker.worker_id} value={worker.worker_id}>
              {worker.display_name} (@{worker.worker_id}) · {worker.status}
            </option>)}
          </select>
        </label>
        {number("max_turns", "Turns (3–100)", 3, 100)}
        {number("time_limit_sec", "Seconds (60–14400)", 60, 14400)}
        <label>Completion criteria
          <input placeholder="Recommended" value={options.completion_criteria ?? ""}
            onInput={(event) => setOptions({ ...options, completion_criteria: event.currentTarget.value })} />
        </label>
      </div>
      <label>
        <input type="checkbox" checked={options.require_plan_approval}
          onChange={(event) => setOptions({ ...options, require_plan_approval: event.currentTarget.checked })} />
        Require plan approval before execution
      </label>
      <WorkerTargets selectedWorkers={selectedWorkers} setSelectedWorkers={setSelectedWorkers} />
      {error && <p role="alert">{error}</p>}
    </fieldset>
  );
}
