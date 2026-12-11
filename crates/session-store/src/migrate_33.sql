-- Version 32 to 33: Plan mode merged into Office mode (docs/conversation-files-design.zh-CN.md
-- §2.2 in the core); conversations that had selected it continue in Office mode.
BEGIN IMMEDIATE;
UPDATE linden_session SET agent = 'office' WHERE agent = 'plan';
PRAGMA user_version = 33;
COMMIT;
