-- Version 31 to 32: background shell commands become background tasks of
-- any kind (docs/background-tasks-design.zh-CN.md). IDs move from job_ to
-- task_; exited commands split into completed (exit code 0) and failed.
BEGIN IMMEDIATE;
CREATE TABLE linden_session_task (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   kind TEXT NOT NULL CHECK(kind IN ('shell')),
                   label TEXT NOT NULL,
                   timeout_ms INTEGER NOT NULL,
                   state TEXT NOT NULL
                     CHECK(state IN ('running','completed','failed','cancelled','timeout','interrupted')),
                   exit_code INTEGER,
                   signal INTEGER,
                   started_at_ms INTEGER NOT NULL,
                   finished_at_ms INTEGER,
                   CHECK((state='running') = (finished_at_ms IS NULL))
                 );
INSERT INTO linden_session_task(id,session_id,kind,label,timeout_ms,state,exit_code,signal,started_at_ms,finished_at_ms)
  SELECT 'task_' || substr(id,5), session_id, 'shell', command, timeout_ms,
         CASE state
           WHEN 'exited' THEN CASE WHEN exit_code = 0 THEN 'completed' ELSE 'failed' END
           WHEN 'killed' THEN 'cancelled'
           ELSE state
         END,
         exit_code, signal, started_at_ms, finished_at_ms
  FROM linden_session_job ORDER BY rowid;
DROP TABLE linden_session_job;
CREATE INDEX linden_session_task_session
                   ON linden_session_task(session_id, started_at_ms);
PRAGMA user_version = 32;
COMMIT;
