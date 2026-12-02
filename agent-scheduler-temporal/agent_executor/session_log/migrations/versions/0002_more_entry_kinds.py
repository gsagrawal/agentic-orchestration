"""the context is read back from the log, so the log also holds the user's messages and a human's answers

Revision ID: 0002
Revises: 0001
"""
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

KINDS = "'model_reply', 'tool_request', 'tool_result'"
NEW_KINDS = KINDS + ", 'human_reply', 'input'"


def upgrade() -> None:
    op.execute("ALTER TABLE session_log_entries DROP CONSTRAINT session_log_entries_kind_check")
    op.execute(f"ALTER TABLE session_log_entries ADD CONSTRAINT session_log_entries_kind_check CHECK (kind IN ({NEW_KINDS}))")


def downgrade() -> None:
    # Rows of the new kinds would break the old constraint, and they cannot be turned into old ones: refuse to lose them quietly.
    op.execute(f"ALTER TABLE session_log_entries ADD CONSTRAINT session_log_entries_kind_check_old CHECK (kind IN ({KINDS})) NOT VALID")
    op.execute("ALTER TABLE session_log_entries VALIDATE CONSTRAINT session_log_entries_kind_check_old")
    op.execute("ALTER TABLE session_log_entries DROP CONSTRAINT session_log_entries_kind_check")
    op.execute("ALTER TABLE session_log_entries RENAME CONSTRAINT session_log_entries_kind_check_old TO session_log_entries_kind_check")
