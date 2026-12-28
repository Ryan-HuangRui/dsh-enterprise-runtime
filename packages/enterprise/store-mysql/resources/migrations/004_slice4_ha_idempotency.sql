-- Slice 4 high-availability turn recovery and side-effect tool idempotency ledger (DML-only at runtime).

CREATE TABLE IF NOT EXISTS ent_tool_idempotency (
  idempotency_id varchar(64) NOT NULL COMMENT 'Opaque idempotency ledger record identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier',
  session_id varchar(64) NOT NULL COMMENT 'Owning session identifier',
  turn_id varchar(64) NOT NULL COMMENT 'Owning turn identifier',
  tool_name varchar(128) NOT NULL COMMENT 'Qualified side-effect tool name (NOTIFY or WRITE)',
  args_hash char(64) NOT NULL COMMENT 'SHA-256 digest of canonical sorted-key tool arguments',
  status varchar(32) NOT NULL COMMENT 'Ledger state: IN_PROGRESS, SUCCEEDED, or FAILED',
  result_json longtext NULL COMMENT 'Cached sanitized tool result JSON when SUCCEEDED',
  owner_replica_id varchar(128) NOT NULL COMMENT 'Replica identifier that first claimed execution',
  created_at datetime(3) NOT NULL COMMENT 'Claim timestamp (UTC)',
  updated_at datetime(3) NOT NULL COMMENT 'Last state transition timestamp (UTC)',
  PRIMARY KEY (idempotency_id),
  CONSTRAINT chk_ent_tool_idempotency_status CHECK (status IN ('IN_PROGRESS', 'SUCCEEDED', 'FAILED')),
  UNIQUE KEY uq_ent_tool_idempotency (tenant_id, session_id, turn_id, tool_name, args_hash),
  KEY idx_ent_tool_idempotency_turn (turn_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Unique-key side-effect idempotency ledger guaranteeing 0 duplicate executions across kill-9 failover';

-- Idempotently add HA ownership and recovery tracking columns onto ent_turn.
SET @has_owner_replica := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_turn' AND COLUMN_NAME = 'owner_replica_id'
);
SET @sql_owner_replica := IF(
  @has_owner_replica = 0,
  'ALTER TABLE ent_turn ADD COLUMN owner_replica_id varchar(128) NULL COMMENT ''Current or last replica owning execution of this turn'' AFTER pending_approval_id',
  'SELECT 1'
);
PREPARE stmt_or FROM @sql_owner_replica;
EXECUTE stmt_or;
DEALLOCATE PREPARE stmt_or;

SET @has_rec_attempts := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_turn' AND COLUMN_NAME = 'recovery_attempts'
);
SET @sql_rec_attempts := IF(
  @has_rec_attempts = 0,
  'ALTER TABLE ent_turn ADD COLUMN recovery_attempts int unsigned NOT NULL DEFAULT 0 COMMENT ''Count of cross-replica HA crash recoveries for this turn'' AFTER owner_replica_id',
  'SELECT 1'
);
PREPARE stmt_ra FROM @sql_rec_attempts;
EXECUTE stmt_ra;
DEALLOCATE PREPARE stmt_ra;

SET @has_last_rec := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_turn' AND COLUMN_NAME = 'last_recovered_at'
);
SET @sql_last_rec := IF(
  @has_last_rec = 0,
  'ALTER TABLE ent_turn ADD COLUMN last_recovered_at datetime(3) NULL COMMENT ''UTC timestamp of most recent HA takeover recovery'' AFTER recovery_attempts',
  'SELECT 1'
);
PREPARE stmt_lr FROM @sql_last_rec;
EXECUTE stmt_lr;
DEALLOCATE PREPARE stmt_lr;
