ALTER TABLE schedules ADD COLUMN IF NOT EXISTS session_overrides_by text
    CHECK (session_overrides_by IN ('user', 'agent'));
