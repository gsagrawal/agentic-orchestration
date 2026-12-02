"""a summary of the early conversation is stored in the log when the context outgrows its budget

Revision ID: 0003
Revises: 0002
"""
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

KINDS = "'model_reply', 'tool_request', 'tool_result', 'human_reply', 'input'"
NEW_KINDS = KINDS + ", 'summary'"


def upgrade() -> None:
    op.execute("ALTER TABLE session_log_entries DROP CONSTRAINT session_log_entries_kind_check")
    op.execute(f"ALTER TABLE session_log_entries ADD CONSTRAINT session_log_entries_kind_check CHECK (kind IN ({NEW_KINDS}))")


def downgrade() -> None:
    # A summary row would break the old constraint and cannot become an old kind: refuse to lose it quietly.
    op.execute(f"ALTER TABLE session_log_entries ADD CONSTRAINT session_log_entries_kind_check_old CHECK (kind IN ({KINDS})) NOT VALID")
    op.execute("ALTER TABLE session_log_entries VALIDATE CONSTRAINT session_log_entries_kind_check_old")
    op.execute("ALTER TABLE session_log_entries DROP CONSTRAINT session_log_entries_kind_check")
    op.execute("ALTER TABLE session_log_entries RENAME CONSTRAINT session_log_entries_kind_check_old TO session_log_entries_kind_check")
