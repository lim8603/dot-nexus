import type { ComponentChildren } from "preact";
import { workers } from "../state/store";

/** Target picker shared by every thread mode; `undefined` selects all active workers. */
export function WorkerTargets({ selectedWorkers, setSelectedWorkers, children }: {
  selectedWorkers: string[] | undefined;
  setSelectedWorkers: (ids: string[] | undefined) => void;
  children?: ComponentChildren;
}) {
  return (
    <>
      <label>
        <input
          type="checkbox"
          checked={selectedWorkers === undefined}
          onChange={(e) => setSelectedWorkers(e.currentTarget.checked ? undefined : [])}
        />
        All active workers
      </label>
      {children}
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
    </>
  );
}
