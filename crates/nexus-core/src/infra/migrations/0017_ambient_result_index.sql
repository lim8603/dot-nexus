-- Marks interjections in a message page by looking up each message, not the room's run history.
CREATE INDEX IF NOT EXISTS idx_worker_runs_ambient_result
    ON worker_runs(result_message_id)
    WHERE trigger_kind = 'ambient' AND result_message_id IS NOT NULL;
