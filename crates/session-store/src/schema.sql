-- Fresh Linden session store schema. Existing pre-native data files are intentionally unsupported.
BEGIN IMMEDIATE;
CREATE TABLE linden_session (
                   id TEXT PRIMARY KEY,
                   parent_id TEXT REFERENCES linden_session(id),
                   directory TEXT NOT NULL,
                   title TEXT,
                   permissions_json TEXT,
                   metadata_json TEXT,
                   created_at_ms INTEGER NOT NULL,
                   updated_at_ms INTEGER NOT NULL,
                   staged_revert INTEGER NOT NULL DEFAULT 0,
                   claimed_at_ms INTEGER,
                   resume_attempts INTEGER NOT NULL DEFAULT 0
                 , selected_model_id TEXT, core_archived_at_ms INTEGER, mode TEXT CHECK(mode IN ('chat','work')), agent TEXT, idle_outcome TEXT
                   CHECK(idle_outcome IN ('succeeded','interrupted','failed')), idle_at_ms INTEGER, viewed_at_ms INTEGER);

CREATE TABLE linden_message (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   kind TEXT NOT NULL,
                   body_json TEXT NOT NULL,
                   seq INTEGER NOT NULL,
                   created_at_ms INTEGER NOT NULL,
                   UNIQUE(session_id, seq)
                 );

CREATE TABLE linden_inbox (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   kind TEXT NOT NULL CHECK(kind IN ('user','synthetic','compaction','move')),
                   payload_json TEXT NOT NULL,
                   delivery TEXT NOT NULL CHECK(delivery IN ('steer','queue')),
                   enqueued_seq INTEGER NOT NULL,
                   created_at_ms INTEGER NOT NULL, sent_now_at_ms INTEGER,
                   UNIQUE(session_id, enqueued_seq)
                 );

CREATE TABLE linden_request (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   kind TEXT NOT NULL CHECK(kind IN ('permission','question')),
                   payload_json TEXT NOT NULL,
                   status TEXT NOT NULL CHECK(status IN ('pending','resolved')),
                   response_json TEXT,
                   created_at_ms INTEGER NOT NULL,
                   resolved_at_ms INTEGER
                 );

CREATE TABLE linden_tool_attempt (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   state TEXT NOT NULL CHECK(state IN ('started','awaiting')),
                   pause_count INTEGER NOT NULL DEFAULT 0,
                   request_id TEXT REFERENCES linden_request(id)
                 );

CREATE TABLE linden_form (
                   id TEXT PRIMARY KEY,
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   form_json TEXT NOT NULL,
                   state_json TEXT NOT NULL,
                   created_at_ms INTEGER NOT NULL,
                   resolved_at_ms INTEGER
                 );

CREATE TABLE linden_session_revert (
                   session_id TEXT PRIMARY KEY REFERENCES linden_session(id) ON DELETE CASCADE,
                   message_id TEXT NOT NULL,
                   staged_at_ms INTEGER NOT NULL
                 , files_json TEXT, clear_json TEXT, target_json TEXT);

CREATE TABLE linden_session_git_snapshot (
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   message_id TEXT NOT NULL,
                   directory TEXT NOT NULL,
                   before_json TEXT NOT NULL,
                   after_json TEXT,
                   PRIMARY KEY(session_id,message_id)
                 );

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

CREATE TABLE linden_subagent_job (
                   attempt_id TEXT PRIMARY KEY REFERENCES linden_tool_attempt(id) ON DELETE CASCADE,
                   parent_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   child_id TEXT NOT NULL UNIQUE REFERENCES linden_session(id) ON DELETE CASCADE,
                   input_json TEXT NOT NULL,
                   background INTEGER NOT NULL CHECK(background IN (0,1)),
                   prompt_id TEXT NOT NULL UNIQUE,
                   notification_id TEXT NOT NULL UNIQUE,
                   created_at_ms INTEGER NOT NULL
                 );

CREATE TABLE linden_event_journal_meta (
                   id INTEGER PRIMARY KEY CHECK(id=1),
                   database_id TEXT NOT NULL
                 );
INSERT INTO linden_event_journal_meta(id,database_id)
  VALUES (1,lower(hex(randomblob(16))));

CREATE TABLE linden_event_journal (
                   sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                   kind TEXT NOT NULL CHECK(kind IN ('run','request','inbox','model','session')),
                   session_id TEXT NOT NULL,
                   record_id TEXT NOT NULL
                 );

CREATE TABLE linden_session_core_fork (
                   session_id TEXT PRIMARY KEY REFERENCES linden_session(id) ON DELETE CASCADE,
                   source_session_id TEXT NOT NULL,
                   boundary_type TEXT NOT NULL CHECK(boundary_type IN ('before','through')),
                   boundary_message_id TEXT NOT NULL
                 );

CREATE TABLE linden_exclusive_run_owner (
                   owner_id TEXT PRIMARY KEY,
                   lock_device TEXT,
                   lock_inode TEXT,
                   database_device TEXT,
                   database_inode TEXT
                 );

CREATE TABLE linden_instruction_blob (
                   hash TEXT PRIMARY KEY,
                   value_json TEXT NOT NULL
                 );

CREATE TABLE linden_session_instruction_state (
                   session_id TEXT PRIMARY KEY REFERENCES linden_session(id) ON DELETE CASCADE,
                   epoch_start INTEGER NOT NULL CHECK(epoch_start>=0),
                   through_seq INTEGER NOT NULL CHECK(through_seq>=epoch_start),
                   initial_values_json TEXT NOT NULL,
                   current_values_json TEXT NOT NULL
                 );

CREATE TABLE linden_instruction_entry (
                   session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
                   key TEXT NOT NULL,
                   value_json TEXT,
                   removed INTEGER NOT NULL DEFAULT 0 CHECK(removed IN (0,1)),
                   created_at_ms INTEGER NOT NULL,
                   updated_at_ms INTEGER NOT NULL,
                   PRIMARY KEY(session_id,key),
                   CHECK((removed=0 AND value_json IS NOT NULL)
                      OR (removed=1 AND value_json IS NULL))
                 );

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

CREATE TABLE linden_session_goal (
                   session_id TEXT PRIMARY KEY REFERENCES linden_session(id) ON DELETE CASCADE,
                   goal_id TEXT NOT NULL,
                   objective TEXT NOT NULL,
                   status TEXT NOT NULL
                     CHECK(status IN ('active','paused','budget_limited','complete')),
                   token_budget INTEGER,
                   time_budget_ms INTEGER,
                   tokens_baseline INTEGER,
                   tokens_used INTEGER NOT NULL DEFAULT 0,
                   time_used_ms INTEGER NOT NULL DEFAULT 0,
                   active_since_ms INTEGER,
                   continuations INTEGER NOT NULL DEFAULT 0,
                   last_continued_at_ms INTEGER,
                   reason TEXT,
                   evidence TEXT,
                   created_at_ms INTEGER NOT NULL,
                   updated_at_ms INTEGER NOT NULL,
                   CHECK((status='active') = (active_since_ms IS NOT NULL))
                 );

CREATE TABLE linden_session_workspace (
                   session_id TEXT PRIMARY KEY REFERENCES linden_session(id) ON DELETE CASCADE,
                   approval_mode TEXT NOT NULL CHECK(approval_mode IN ('ask','auto','always')),
                   folders_json TEXT NOT NULL,
                   removed_json TEXT NOT NULL,
                   grants_json TEXT NOT NULL,
                   worktree_json TEXT,
                   updated_at_ms INTEGER NOT NULL
                 );

CREATE INDEX linden_session_parent ON linden_session(parent_id);

CREATE INDEX linden_session_claim ON linden_session(claimed_at_ms);

CREATE INDEX linden_inbox_order ON linden_inbox(session_id, delivery, enqueued_seq);

CREATE UNIQUE INDEX linden_inbox_compaction ON linden_inbox(session_id) WHERE kind = 'compaction';

CREATE INDEX linden_request_pending ON linden_request(session_id, status, created_at_ms);

CREATE INDEX linden_form_pending ON linden_form(session_id,created_at_ms);

CREATE INDEX linden_run_session ON linden_run(session_id, accepted_at_ms);

CREATE INDEX linden_subagent_parent ON linden_subagent_job(parent_id);

CREATE INDEX linden_core_fork_source
                   ON linden_session_core_fork(source_session_id);

CREATE INDEX linden_session_task_session
                   ON linden_session_task(session_id, started_at_ms);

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

CREATE TRIGGER linden_request_insert_event AFTER INSERT ON linden_request BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('request',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_request_update_event AFTER UPDATE OF status ON linden_request
                   WHEN OLD.status IS NOT NEW.status BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('request',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_request_delete_event AFTER DELETE ON linden_request BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('request',OLD.session_id,OLD.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_inbox_insert_event AFTER INSERT ON linden_inbox BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('inbox',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_inbox_update_event AFTER UPDATE ON linden_inbox BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('inbox',NEW.session_id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_inbox_delete_event AFTER DELETE ON linden_inbox BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('inbox',OLD.session_id,OLD.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_core_model_update_event
                   AFTER UPDATE OF selected_model_id ON linden_session
                   WHEN OLD.selected_model_id IS NOT NEW.selected_model_id BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('model',NEW.id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_core_session_update_event
                   AFTER UPDATE OF title,metadata_json,core_archived_at_ms ON linden_session
                   WHEN (OLD.title IS NOT NEW.title
                     OR OLD.metadata_json IS NOT NEW.metadata_json
                     OR OLD.core_archived_at_ms IS NOT NEW.core_archived_at_ms) BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('session',NEW.id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_core_session_delete_event
                   AFTER DELETE ON linden_session BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('session',OLD.id,OLD.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;

CREATE TRIGGER linden_core_session_state_event
                   AFTER UPDATE OF agent,idle_outcome,viewed_at_ms ON linden_session
                   WHEN (OLD.agent IS NOT NEW.agent
                     OR OLD.idle_outcome IS NOT NEW.idle_outcome
                     OR OLD.viewed_at_ms IS NOT NEW.viewed_at_ms) BEGIN
                   INSERT INTO linden_event_journal(kind,session_id,record_id)
                     VALUES ('session',NEW.id,NEW.id);
                   DELETE FROM linden_event_journal WHERE sequence <=
                     (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal);
                 END;
PRAGMA user_version = 34;
COMMIT;
