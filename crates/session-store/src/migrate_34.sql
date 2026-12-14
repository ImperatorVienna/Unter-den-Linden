-- Version 33 to 34: a run can fail because the account's relay refused the
-- request (sign-in, relaying off, provider address, too many requests). The
-- failure code list is a CHECK constraint, so the table is rebuilt.
BEGIN IMMEDIATE;
ALTER TABLE linden_run RENAME TO linden_run_33;
CREATE TABLE linden_run (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   owner_id TEXT NOT NULL,
                   status TEXT NOT NULL CHECK(status IN
                     ('accepted','completed','awaiting_request','awaiting_control','step_limit','interrupted','failed')),
                   failure_code TEXT CHECK(failure_code IN
                     ('internal','provider.auth','provider.rate-limit','provider.invalid-request',
                      'provider.transport','provider.timeout','provider.quota','provider.content-filter',
                      'provider.unsupported-operation','provider.no-route',
                      'provider.relay-signin','provider.relay-off','provider.relay-address',
                      'provider.relay-busy')),
                   accepted_at_ms INTEGER NOT NULL,
                   finished_at_ms INTEGER,
                   CHECK ((status = 'failed' AND failure_code IS NOT NULL AND finished_at_ms IS NOT NULL)
                     OR (status = 'accepted' AND failure_code IS NULL AND finished_at_ms IS NULL)
                     OR (status NOT IN ('accepted','failed') AND failure_code IS NULL AND finished_at_ms IS NOT NULL))
                 );
INSERT INTO linden_run(id,session_id,owner_id,status,failure_code,accepted_at_ms,finished_at_ms)
  SELECT id,session_id,owner_id,status,failure_code,accepted_at_ms,finished_at_ms FROM linden_run_33 ORDER BY rowid;
DROP TABLE linden_run_33;
CREATE INDEX linden_run_session ON linden_run(session_id, accepted_at_ms);
CREATE TRIGGER linden_run_insert_event AFTER INSERT ON linden_run BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('run',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_run_update_event AFTER UPDATE OF status ON linden_run
                   WHEN OLD.status IS NOT NEW.status BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('run',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_run_delete_event AFTER DELETE ON linden_run BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('run',OLD.session_id,OLD.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;
PRAGMA user_version = 34;
COMMIT;
