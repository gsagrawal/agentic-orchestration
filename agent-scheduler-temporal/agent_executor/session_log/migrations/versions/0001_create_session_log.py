"""create the session log tables, roles' privileges and row-level security

Revision ID: 0001
Revises:
"""
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

STATEMENTS = [
    # The roles normally exist already (docker/postgres/session-log-init.sql gives them logins); create them
    # without a login if not, so the grants below never fail.
    """DO $$ BEGIN
         IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'session_log_app') THEN CREATE ROLE session_log_app NOLOGIN; END IF;
         IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'session_log_retention') THEN CREATE ROLE session_log_retention NOLOGIN; END IF;
       END $$""",
    """CREATE TABLE session_log_entries (
         tenant_id    text        NOT NULL,
         session_id   text        NOT NULL,
         seq          integer     NOT NULL,
         step         integer     NOT NULL,
         kind         text        NOT NULL CHECK (kind IN ('model_reply', 'tool_request', 'tool_result')),
         attempt      integer     NOT NULL CHECK (attempt >= 1),
         key_id       text        NOT NULL,
         payload      bytea,
         blob_ref     text,
         payload_size integer     NOT NULL,
         created_at   timestamptz NOT NULL DEFAULT now(),
         PRIMARY KEY (tenant_id, session_id, seq),
         CHECK ((payload IS NULL) <> (blob_ref IS NULL))
       )""",
    """CREATE TABLE session_log_sessions (
         tenant_id  text NOT NULL,
         session_id text NOT NULL,
         started_at timestamptz NOT NULL DEFAULT now(),
         ended_at   timestamptz,
         PRIMARY KEY (tenant_id, session_id)
       )""",
    "CREATE INDEX session_log_sessions_ended ON session_log_sessions (tenant_id, ended_at) WHERE ended_at IS NOT NULL",
    "CREATE INDEX session_log_sessions_open ON session_log_sessions (tenant_id, started_at) WHERE ended_at IS NULL",
    "GRANT SELECT, INSERT ON session_log_entries TO session_log_app",
    "GRANT SELECT, INSERT, UPDATE ON session_log_sessions TO session_log_app",
    "GRANT SELECT, DELETE ON session_log_entries, session_log_sessions TO session_log_retention",
    # The purge marks a session ended (and so closed to writes) before it deletes anything: only that column.
    "GRANT UPDATE (ended_at) ON session_log_sessions TO session_log_retention",
    # FORCE: the policies also apply to the table's owner, so nothing but a superuser sees across tenants.
    "ALTER TABLE session_log_entries ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE session_log_entries FORCE ROW LEVEL SECURITY",
    "ALTER TABLE session_log_sessions ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE session_log_sessions FORCE ROW LEVEL SECURITY",
    # No app.tenant_id set (or a different one) means no rows: the check fails closed.
    """CREATE POLICY tenant_isolation ON session_log_entries TO session_log_app
         USING (tenant_id = current_setting('app.tenant_id', true))
         WITH CHECK (tenant_id = current_setting('app.tenant_id', true))""",
    """CREATE POLICY tenant_isolation ON session_log_sessions TO session_log_app
         USING (tenant_id = current_setting('app.tenant_id', true))
         WITH CHECK (tenant_id = current_setting('app.tenant_id', true))""",
    "CREATE POLICY retention ON session_log_entries FOR ALL TO session_log_retention USING (true)",
    "CREATE POLICY retention ON session_log_sessions FOR ALL TO session_log_retention USING (true)",
]


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE session_log_sessions")
    op.execute("DROP TABLE session_log_entries")
