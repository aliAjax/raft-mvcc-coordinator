CREATE TABLE IF NOT EXISTS cluster_metadata_mirror (
  node_id text PRIMARY KEY, raft_term bigint NOT NULL, commit_index bigint NOT NULL,
  leader_id text, configuration jsonb NOT NULL, observed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS idempotency_records (
  idempotency_key text PRIMARY KEY, request_digest text NOT NULL, raft_index bigint NOT NULL,
  revision bigint NOT NULL, response jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS operational_audit (
  id bigserial PRIMARY KEY, node_id text NOT NULL, actor text NOT NULL,
  action text NOT NULL, details jsonb NOT NULL, request_id text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS operational_audit_created_idx ON operational_audit(created_at DESC);
