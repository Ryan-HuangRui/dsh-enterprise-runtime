-- Phase 1 patrol fencing epoch and exact case-sensitive scope isolation on ent_patrol_run.
-- Safe to apply sequentially on top of an existing 005_phase1_patrol_idempotency.sql table (DML-only at runtime).

-- 1. Idempotently add monotonic claim_epoch fencing column onto ent_patrol_run.
SET @has_claim_epoch := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_patrol_run' AND COLUMN_NAME = 'claim_epoch'
);
SET @sql_claim_epoch := IF(
  @has_claim_epoch = 0,
  'ALTER TABLE ent_patrol_run ADD COLUMN claim_epoch bigint unsigned NOT NULL DEFAULT 1 COMMENT ''Monotonic ownership fencing epoch incremented on every expired pre-turn takeover'' AFTER owner_replica_id',
  'SELECT 1'
);
PREPARE stmt_ce FROM @sql_claim_epoch;
EXECUTE stmt_ce;
DEALLOCATE PREPARE stmt_ce;

-- 2. Enforce exact case-sensitive binary collation on all scope isolation columns in uq_ent_patrol_run_scope.
ALTER TABLE ent_patrol_run
  MODIFY COLUMN tenant_id varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Owning tenant identifier from verified TenantContext (exact case-sensitive)',
  MODIFY COLUMN workspace_id varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Owning workspace identifier inside tenant (exact case-sensitive)',
  MODIFY COLUMN actor_subject varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Authorized caller subject (JWT sub, exact case-sensitive)',
  MODIFY COLUMN actor_principal_type varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Authorized caller principal kind: human or service',
  MODIFY COLUMN logical_task_key varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Logical patrol task scope isolating independent jobs (exact case-sensitive)',
  MODIFY COLUMN idempotency_key varchar(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT 'Caller-supplied Idempotency-Key header value (exact case-sensitive)';
