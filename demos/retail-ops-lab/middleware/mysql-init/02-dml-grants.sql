-- Least-privilege runtime grants: DML-only on ent_* tables, zero DDL privileges.
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_session TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_session_event TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_turn TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_approval TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_ops_memory TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_tool_idempotency TO 'ent_runtime'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON ent_runtime.ent_patrol_run TO 'ent_runtime'@'%';
FLUSH PRIVILEGES;
