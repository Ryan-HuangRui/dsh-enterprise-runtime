-- Slice 2 governance schema for @dsh-enterprise/store-mysql and @dsh-enterprise/governance.
-- Provisioned externally before application startup; runtime runs with DML-only privileges.

CREATE TABLE IF NOT EXISTS ent_approval (
  approval_id varchar(64) NOT NULL COMMENT 'Opaque HITL approval ticket identifier',
  tenant_id varchar(128) NOT NULL COMMENT 'Owning tenant identifier',
  workspace_id varchar(128) NOT NULL COMMENT 'Owning workspace identifier',
  session_id varchar(64) NOT NULL COMMENT 'Owning session identifier',
  turn_id varchar(64) NOT NULL COMMENT 'Suspended turn identifier awaiting decision',
  tool_call_id varchar(128) NOT NULL COMMENT 'Original LLM tool call identifier',
  tool_name varchar(128) NOT NULL COMMENT 'Qualified tool name requested by the model',
  risk_level varchar(16) NOT NULL COMMENT 'Risk classification requiring approval: NOTIFY or WRITE',
  arguments_json json NOT NULL COMMENT 'Frozen tool call arguments pending approval',
  args_hash char(64) NOT NULL COMMENT 'SHA-256 digest of canonical frozen arguments',
  status varchar(32) NOT NULL COMMENT 'Approval lifecycle status',
  requested_by varchar(128) NOT NULL COMMENT 'Caller subject (JWT sub) whose turn triggered approval',
  reason varchar(512) NOT NULL COMMENT 'Governance reason why approval is required',
  decided_by varchar(128) NULL COMMENT 'Approver subject (JWT sub)',
  decision_reason varchar(512) NULL COMMENT 'Approver justification or rejection note',
  execution_result_json json NULL COMMENT 'Sanitized summary of executed approved tool call',
  expires_at datetime(3) NOT NULL COMMENT 'Ticket expiration timestamp (UTC)',
  decided_at datetime(3) NULL COMMENT 'Decision timestamp (UTC)',
  executed_at datetime(3) NULL COMMENT 'Approved tool execution timestamp (UTC)',
  created_at datetime(3) NOT NULL COMMENT 'Creation timestamp (UTC)',
  updated_at datetime(3) NOT NULL COMMENT 'Last update timestamp (UTC)',
  PRIMARY KEY (approval_id),
  CONSTRAINT chk_ent_approval_risk CHECK (risk_level IN ('NOTIFY', 'WRITE')),
  CONSTRAINT chk_ent_approval_status CHECK (status IN ('PENDING', 'APPROVED', 'EXECUTED', 'REJECTED', 'EXPIRED')),
  KEY idx_ent_approval_tenant_status (tenant_id, workspace_id, status, created_at),
  KEY idx_ent_approval_session_turn (session_id, turn_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='Durable HITL approval tickets with frozen tool payload and decision audit';

-- Idempotently add pending_approval_id to ent_turn for Slice 1 -> Slice 2 upgrades.
SET @has_pending_col := (
  SELECT COUNT(*)
  FROM information_schema.COLUMNS
  WHERE TABLE_SCHEMA = DATABASE()
    AND TABLE_NAME = 'ent_turn'
    AND COLUMN_NAME = 'pending_approval_id'
);
SET @add_pending_sql := IF(
  @has_pending_col = 0,
  'ALTER TABLE ent_turn ADD COLUMN pending_approval_id varchar(64) NULL COMMENT ''Pending HITL approval ticket identifier when status is WAITING_APPROVAL'' AFTER event_end_sequence',
  'SELECT 1'
);
PREPARE stmt_add_pending FROM @add_pending_sql;
EXECUTE stmt_add_pending;
DEALLOCATE PREPARE stmt_add_pending;
