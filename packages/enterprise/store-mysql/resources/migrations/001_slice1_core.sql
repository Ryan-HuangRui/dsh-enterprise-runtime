-- Slice 1 core schema for @dsh-enterprise/store-mysql.
-- Provisioned externally before application startup; runtime runs with DML-only privileges.

CREATE TABLE IF NOT EXISTS ent_session (
  session_id varchar(64) NOT NULL COMMENT 'Opaque session identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier from verified TenantContext',
  workspace_id varchar(128) NOT NULL COMMENT 'Owning workspace identifier inside tenant',
  owner_subject varchar(128) NOT NULL COMMENT 'Creator subject (JWT sub)',
  principal_type varchar(16) NOT NULL COMMENT 'Creator principal kind: human or service',
  profile_id varchar(64) NOT NULL COMMENT 'Declarative Profile identifier',
  profile_version varchar(64) NOT NULL COMMENT 'Frozen Profile version at session creation',
  status varchar(32) NOT NULL COMMENT 'Runtime session lifecycle status',
  active_turn_id varchar(64) NULL COMMENT 'Currently running turn identifier',
  next_sequence bigint unsigned NOT NULL DEFAULT 0 COMMENT 'Next contiguous SessionEvent sequence number',
  correlation_context json NULL COMMENT 'Open correlation metadata (runId, incidentId, scheduleId, etc.)',
  frozen_snapshot json NOT NULL COMMENT 'Sanitized immutable snapshot of model, MCP hashes, and profile settings',
  snapshot_hash char(64) NOT NULL COMMENT 'SHA-256 digest of frozen_snapshot',
  session_format_version int NOT NULL COMMENT 'DSH native SessionHeader format version',
  session_created_at_ms bigint unsigned NOT NULL COMMENT 'DSH native SessionHeader createdAt Unix ms',
  is_seeded tinyint(1) NOT NULL DEFAULT 0 COMMENT 'Whether this session was forked with an inherited prefix',
  inherited_event_count bigint unsigned NOT NULL DEFAULT 0 COMMENT 'Fork inherited prefix length',
  cwd text NULL COMMENT 'Optional absolute working directory',
  parent_session varchar(64) NULL COMMENT 'Optional parent session identifier',
  origin varchar(32) NULL COMMENT 'Optional DSH session origin (subagent, side, rewind)',
  delegation_depth int unsigned NULL COMMENT 'Optional subagent delegation depth',
  agent_preset varchar(128) NULL COMMENT 'Optional agent preset identifier',
  persistence_incarnation char(36) NULL COMMENT 'Active single-writer handle incarnation UUID',
  persistence_revision bigint unsigned NOT NULL DEFAULT 0 COMMENT 'Monotonic revision for optimistic concurrency',
  created_at datetime(3) NOT NULL COMMENT 'Session creation timestamp (UTC)',
  updated_at datetime(3) NOT NULL COMMENT 'Last session mutation timestamp (UTC)',
  PRIMARY KEY (session_id),
  CONSTRAINT chk_ent_session_status CHECK (status IN ('PROVISIONING', 'ACTIVE', 'STALE', 'CLOSED')),
  CONSTRAINT chk_ent_session_principal CHECK (principal_type IN ('human', 'service')),
  KEY idx_ent_session_tenant_workspace (tenant_id, workspace_id, created_at),
  KEY idx_ent_session_owner (tenant_id, owner_subject, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Enterprise runtime sessions with tenant ownership and frozen config snapshots';

CREATE TABLE IF NOT EXISTS ent_session_event (
  session_id varchar(64) NOT NULL COMMENT 'Owning session identifier',
  sequence bigint unsigned NOT NULL COMMENT 'Contiguous zero-based event sequence within session',
  turn_id varchar(64) NULL COMMENT 'Associated turn identifier when applicable',
  event_type varchar(128) NOT NULL COMMENT 'DSH native or enterprise SessionEvent type',
  event_time datetime(3) NOT NULL COMMENT 'Event timestamp (UTC)',
  event_json longtext NOT NULL COMMENT 'Lossless serialized SessionEvent JSON',
  ignorable tinyint(1) NULL COMMENT 'Whether unknown consumers may ignore this event',
  PRIMARY KEY (session_id, sequence),
  KEY idx_ent_session_event_turn (turn_id, sequence)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Append-only event-sourced session log';

CREATE TABLE IF NOT EXISTS ent_turn (
  turn_id varchar(64) NOT NULL COMMENT 'Opaque turn identifier',
  session_id varchar(64) NOT NULL COMMENT 'Owning session identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier',
  idempotency_key varchar(128) NOT NULL COMMENT 'Client-supplied per-session idempotency key',
  request_hash char(64) NOT NULL COMMENT 'SHA-256 digest of normalized turn input',
  request_id varchar(128) NOT NULL COMMENT 'Trace / request identifier',
  status varchar(32) NOT NULL COMMENT 'Turn lifecycle status',
  input_message_id varchar(128) NOT NULL COMMENT 'User input message identifier',
  input_payload json NOT NULL COMMENT 'Normalized user input payload',
  final_result json NULL COMMENT 'Terminal turn result payload',
  error_code varchar(64) NULL COMMENT 'Stable domain error code when failed',
  error_detail json NULL COMMENT 'Sanitized error detail when failed',
  started_at datetime(3) NULL COMMENT 'Execution start timestamp (UTC)',
  completed_at datetime(3) NULL COMMENT 'Terminal completion timestamp (UTC)',
  event_start_sequence bigint unsigned NULL COMMENT 'First event sequence belonging to this turn',
  event_end_sequence bigint unsigned NULL COMMENT 'Last event sequence belonging to this turn',
  cancel_requested_at datetime(3) NULL COMMENT 'Cancellation request timestamp (UTC)',
  created_at datetime(3) NOT NULL COMMENT 'Admission timestamp (UTC)',
  PRIMARY KEY (turn_id),
  CONSTRAINT chk_ent_turn_status CHECK (status IN ('ACCEPTED', 'RUNNING', 'WAITING_APPROVAL', 'COMPLETED', 'FAILED', 'CANCELLED')),
  UNIQUE KEY uq_ent_turn_idempotency (session_id, idempotency_key),
  KEY idx_ent_turn_session_created (session_id, created_at),
  KEY idx_ent_turn_tenant_status (tenant_id, status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Idempotent turn execution state and terminal results';
