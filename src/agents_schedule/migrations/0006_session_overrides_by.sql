ALTER TABLE schedules ADD COLUMN IF NOT EXISTS session_overrides_by text
    CHECK (session_overrides_by IN ('user', 'agent'));
UPDATE schedules SET session_overrides_by = 'user'
    WHERE session_overrides IS NOT NULL AND session_overrides_by IS NULL;
ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_overrides_writer_check;
ALTER TABLE schedules ADD CONSTRAINT schedules_overrides_writer_check
    CHECK ((session_overrides IS NULL) = (session_overrides_by IS NULL));
