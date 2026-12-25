-- Slice 3 operations memory and session takeover schema (DML-only at runtime).

CREATE TABLE IF NOT EXISTS ent_ops_memory (
  memory_id varchar(64) NOT NULL COMMENT 'Opaque operations memory identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier',
  workspace_id varchar(128) NOT NULL COMMENT 'Owning workspace identifier',
  memory_type varchar(32) NOT NULL COMMENT 'Structured memory type: KNOWN_NOISE, RUNBOOK_HINT, or INCIDENT_PATTERN',
  fingerprint char(64) NOT NULL COMMENT 'Deterministic SHA-256 dedup key over (memory_type, service_name, error_code)',
  service_name varchar(128) NOT NULL COMMENT 'Target service or subsystem name',
  error_code varchar(128) NOT NULL COMMENT 'Normalized error code or anomaly signature',
  app_version varchar(64) NOT NULL COMMENT 'Application version bound for version-change break-glass invalidation',
  summary varchar(1024) NOT NULL COMMENT 'Sanitized structured operational conclusion',
  evidence_session_id varchar(64) NOT NULL COMMENT 'Verified source session identifier (anti-poisoning Write Gate)',
  evidence_event_seq bigint unsigned NOT NULL COMMENT 'Verified source event sequence in ent_session_event',
  confidence decimal(4,3) NOT NULL DEFAULT 0.800 COMMENT 'Confidence score in [0, 1]',
  burst_threshold int unsigned NOT NULL DEFAULT 20 COMMENT 'Observed count threshold that triggers break-glass alert escalation',
  burst_window_seconds int unsigned NOT NULL DEFAULT 300 COMMENT 'Observation window in seconds for burst detection',
  status varchar(32) NOT NULL COMMENT 'Lifecycle state: ACTIVE, EXPIRED, BROKEN_GLASS, or REVOKED',
  break_glass_reason varchar(256) NULL COMMENT 'Reason when memory was invalidated by break-glass check',
  expires_at datetime(3) NOT NULL COMMENT 'Hard TTL expiration timestamp (UTC)',
  created_by varchar(128) NOT NULL COMMENT 'Author subject (JWT sub)',
  created_at datetime(3) NOT NULL COMMENT 'Creation timestamp (UTC)',
  updated_at datetime(3) NOT NULL COMMENT 'Last mutation timestamp (UTC)',
  PRIMARY KEY (memory_id),
  CONSTRAINT chk_ent_ops_memory_type CHECK (memory_type IN ('KNOWN_NOISE', 'RUNBOOK_HINT', 'INCIDENT_PATTERN')),
  CONSTRAINT chk_ent_ops_memory_status CHECK (status IN ('ACTIVE', 'EXPIRED', 'BROKEN_GLASS', 'REVOKED')),
  UNIQUE KEY uq_ent_ops_memory_fingerprint (tenant_id, workspace_id, fingerprint),
  KEY idx_ent_ops_memory_lookup (tenant_id, workspace_id, service_name, error_code, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Anti-poisoning structured ops memory with evidence anchor and TTL/version/burst break-glass';

-- Idempotently add service->human takeover columns onto ent_session.
SET @has_takeover_by := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_session' AND COLUMN_NAME = 'taken_over_by'
);
SET @sql_takeover_by := IF(
  @has_takeover_by = 0,
  'ALTER TABLE ent_session ADD COLUMN taken_over_by varchar(128) NULL COMMENT ''Human SRE subject who attached/took over a service session'' AFTER snapshot_hash',
  'SELECT 1'
);
PREPARE stmt_tb FROM @sql_takeover_by;
EXECUTE stmt_tb;
DEALLOCATE PREPARE stmt_tb;

SET @has_takeover_at := (
  SELECT COUNT(*) FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ent_session' AND COLUMN_NAME = 'taken_over_at'
);
SET @sql_takeover_at := IF(
  @has_takeover_at = 0,
  'ALTER TABLE ent_session ADD COLUMN taken_over_at datetime(3) NULL COMMENT ''UTC timestamp when human SRE attached to this session'' AFTER taken_over_by',
  'SELECT 1'
);
PREPARE stmt_ta FROM @sql_takeover_at;
EXECUTE stmt_ta;
DEALLOCATE PREPARE stmt_ta;
