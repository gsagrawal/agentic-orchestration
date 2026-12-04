"""grant the retention role UPDATE on ended_at (for databases that ran 0001 before it had the line) and add the cleanup marker

Revision ID: 0002
Revises: 0001
"""
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 0001 now has this grant for fresh databases; a database that ran the older 0001 never got it. Repeating a grant is harmless.
    op.execute("GRANT UPDATE (ended_at) ON session_log_sessions TO session_log_retention")
    # A purged session keeps its row, marked ended, so late writes are refused; this says its blobs are not yet all deleted, so a failed
    # cleanup is retried on the next run instead of waiting out the whole retention period.
    op.execute("ALTER TABLE session_log_sessions ADD COLUMN blob_cleanup_pending boolean NOT NULL DEFAULT false")
    op.execute("GRANT UPDATE (blob_cleanup_pending) ON session_log_sessions TO session_log_retention")
    op.execute("CREATE INDEX session_log_sessions_cleanup ON session_log_sessions (tenant_id) WHERE blob_cleanup_pending")


def downgrade() -> None:
    op.execute("DROP INDEX session_log_sessions_cleanup")
    op.execute("ALTER TABLE session_log_sessions DROP COLUMN blob_cleanup_pending")
