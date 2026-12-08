-- Keep participant progress consistent for every terminal run path, including boot recovery.
CREATE TRIGGER IF NOT EXISTS trg_parallel_ask_run_progress
AFTER UPDATE OF status ON worker_runs
WHEN NEW.trigger_kind = 'parallel_ask'
  AND NEW.thread_id IS NOT NULL
  AND OLD.status IN ('queued', 'running')
  AND NEW.status IN ('succeeded', 'failed', 'cancelled', 'blocked_budget')
BEGIN
    UPDATE thread_participants
    SET response_status = CASE NEW.status
        WHEN 'succeeded' THEN 'responded'
        WHEN 'cancelled' THEN 'cancelled'
        ELSE 'failed'
    END
    WHERE thread_id = NEW.thread_id AND worker_id = NEW.worker_id
      AND response_status = 'pending';

    UPDATE threads
    SET status = 'completed',
        updated_at = COALESCE(NEW.finished_at, NEW.created_at)
    WHERE thread_id = NEW.thread_id AND kind = 'parallel_ask' AND status = 'open'
      AND NEW.error_message IS NOT 'kill_switch'
      AND NOT EXISTS (
          SELECT 1 FROM thread_participants
          WHERE thread_id = NEW.thread_id AND response_status = 'pending'
      );
END;

-- An offline participant can no longer answer the current question.
CREATE TRIGGER IF NOT EXISTS trg_parallel_ask_worker_offline
AFTER UPDATE OF status ON workers
WHEN OLD.status != 'offline' AND NEW.status = 'offline'
BEGIN
    UPDATE worker_runs
    SET status = 'failed', finished_at = NEW.updated_at, error_message = 'Worker disconnected.'
    WHERE worker_id = NEW.worker_id AND trigger_kind = 'parallel_ask'
      AND status IN ('queued', 'running');
END;
