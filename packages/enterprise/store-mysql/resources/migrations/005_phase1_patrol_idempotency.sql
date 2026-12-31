-- Phase 1 persistent patrol request idempotency ledger (DML-only at runtime).
-- Provisioned externally before application startup; runtime runs with DML-only privileges.

CREATE TABLE IF NOT EXISTS ent_patrol_run (
  patrol_run_id varchar(64) NOT NULL COMMENT 'Opaque patrol run identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier from verified TenantContext',
  workspace_id varchar(128) NOT NULL COMMENT 'Owning workspace identifier inside tenant',
  actor_subject varchar(128) NOT NULL COMMENT 'Authorized caller subject (JWT sub)',
  actor_principal_type varchar(16) NOT NULL COMMENT 'Authorized caller principal kind: human or service',
  logical_task_key varchar(128) NOT NULL COMMENT 'Logical patrol task scope isolating independent jobs',
  idempotency_key varchar(128) NOT NULL COMMENT 'Caller-supplied Idempotency-Key header value',
  request_hash char(64) NOT NULL COMMENT 'SHA-256 digest of canonical effective patrol input (excluding X-Request-Id)',
  request_id varchar(128) NOT NULL COMMENT 'Initial trace X-Request-Id that claimed this patrol run',
  status varchar(32) NOT NULL COMMENT 'Patrol run lifecycle status: IN_PROGRESS, WAITING_APPROVAL, COMPLETED, or FAILED',
  action varchar(32) NULL COMMENT 'Patrol evaluation action: SKIPPED_HEALTHY, SUPPRESSED_KNOWN_NOISE, or ESCALATED_TO_AGENT',
  session_id varchar(64) NULL COMMENT 'Bound ops_patrol session identifier when escalated',
  turn_id varchar(64) NULL COMMENT 'Bound turn identifier when escalated',
  approval_id varchar(64) NULL COMMENT 'Pending HITL approval identifier when status is WAITING_APPROVAL',
  owner_replica_id varchar(128) NULL COMMENT 'Replica identifier currently owning or that last updated this run',
  outcome_json longtext NULL COMMENT 'Persisted sanitized RunPatrolOutcome JSON for idempotent replay',
  error_code varchar(64) NULL COMMENT 'Stable domain error code when FAILED',
  error_detail json NULL COMMENT 'Sanitized EnterpriseErrorDetail JSON when FAILED',
  lease_expires_at datetime(3) NULL COMMENT 'UTC lease expiry guarding pre-turn IN_PROGRESS claims against replica crash',
  created_at datetime(3) NOT NULL COMMENT 'Claim timestamp (UTC)',
  updated_at datetime(3) NOT NULL COMMENT 'Last state transition timestamp (UTC)',
  completed_at datetime(3) NULL COMMENT 'Terminal completion timestamp (UTC)',
  PRIMARY KEY (patrol_run_id),
  CONSTRAINT chk_ent_patrol_run_principal CHECK (actor_principal_type IN ('human', 'service')),
  CONSTRAINT chk_ent_patrol_run_status CHECK (status IN ('IN_PROGRESS', 'WAITING_APPROVAL', 'COMPLETED', 'FAILED')),
  CONSTRAINT chk_ent_patrol_run_action CHECK (action IS NULL OR action IN ('SKIPPED_HEALTHY', 'SUPPRESSED_KNOWN_NOISE', 'ESCALATED_TO_AGENT')),
  UNIQUE KEY uq_ent_patrol_run_scope (tenant_id, workspace_id, actor_subject, actor_principal_type, logical_task_key, idempotency_key),
  KEY idx_ent_patrol_run_session (session_id),
  KEY idx_ent_patrol_run_status (status, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Durable request-level idempotency ledger for POST /v1/patrols/run';
