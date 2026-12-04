"""create the audit store: partitioned events, hash chain heads, source offsets, dead letters, roles' privileges, row-level security

Revision ID: 0001
Revises:
"""
from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

STATEMENTS = [
    # The roles normally exist already (docker/postgres/audit-init.sql gives them logins); create them without a login
    # if not, so the grants below never fail.
    """DO $$ BEGIN
         IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'audit_writer') THEN CREATE ROLE audit_writer NOLOGIN; END IF;
         IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'audit_reader') THEN CREATE ROLE audit_reader NOLOGIN; END IF;
       END $$""",
    # Partitioned by day on the event time, which the executor takes from the workflow clock: a retried event is identical, so
    # (ts, tenant_id, event_id) is a real unique key. "body" is the event's canonical JSON, the exact text the chain hash covers; the other
    # columns are for queries (and verify_chain checks they still agree with it).
    """CREATE TABLE audit_events (
         ts            timestamptz NOT NULL,
         event_id      text        NOT NULL,
         tenant_id     text        NOT NULL,
         user_id       text        NOT NULL,
         agent_id      text        NOT NULL,
         agent_version integer     NOT NULL,
         session_id    text        NOT NULL,
         step          integer     NOT NULL,
         log_point     text        NOT NULL,
         tool          text        NOT NULL,
         decision      text        NOT NULL CHECK (decision IN ('allowed', 'denied')),
         reason        text        NOT NULL DEFAULT '',
         args          jsonb       NOT NULL DEFAULT '{}',
         body          text        NOT NULL,
         chain_seq     bigint      NOT NULL,
         prev_hash     bytea       NOT NULL,
         hash          bytea       NOT NULL,
         ingested_at   timestamptz NOT NULL DEFAULT now(),
         PRIMARY KEY (ts, tenant_id, event_id)
       ) PARTITION BY RANGE (ts)""",
    # Events of a day with no partition land here instead of failing (see ensure_partitions).
    "CREATE TABLE audit_events_default PARTITION OF audit_events DEFAULT",
    # A fresh install starts with a month of partitions (from yesterday), so its first events do not land in the default one.
    # `make audit-partitions` (daily) keeps adding days.
    """DO $$ DECLARE d date; BEGIN
         FOR d IN SELECT generate_series((now() AT TIME ZONE 'UTC')::date - 1, (now() AT TIME ZONE 'UTC')::date + 30, interval '1 day')::date LOOP
           EXECUTE format('CREATE TABLE audit_events_%s PARTITION OF audit_events FOR VALUES FROM (%L) TO (%L)',
                          to_char(d, 'YYYYMMDD'), (d::timestamp AT TIME ZONE 'UTC'), ((d + 1)::timestamp AT TIME ZONE 'UTC'));
         END LOOP;
       END $$""",
    "CREATE INDEX audit_events_by_agent ON audit_events (tenant_id, agent_id, ts)",
    "CREATE INDEX audit_events_by_session ON audit_events (tenant_id, session_id, ts)",
    "CREATE INDEX audit_events_by_chain ON audit_events (tenant_id, chain_seq)",
    "CREATE INDEX audit_events_by_id ON audit_events (event_id)",
    "CREATE TABLE audit_chain_heads (tenant_id text PRIMARY KEY, seq bigint NOT NULL, hash bytea NOT NULL)",
    "CREATE TABLE audit_offsets (source_id text PRIMARY KEY, position text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())",
    """CREATE TABLE audit_dead_letters (
         id          bigserial   PRIMARY KEY,
         source_id   text        NOT NULL,
         position    text        NOT NULL,
         raw         text        NOT NULL,
         error       text        NOT NULL,
         received_at timestamptz NOT NULL DEFAULT now()
       )""",
    # The writer can add and read events but never change or delete one. The reader can only read, and only its tenant's.
    "GRANT SELECT, INSERT ON audit_events TO audit_writer",
    "GRANT SELECT, INSERT, UPDATE ON audit_chain_heads TO audit_writer",
    "GRANT SELECT, INSERT, UPDATE ON audit_offsets TO audit_writer",
    "GRANT SELECT, INSERT ON audit_dead_letters TO audit_writer",
    "GRANT USAGE ON SEQUENCE audit_dead_letters_id_seq TO audit_writer",
    "GRANT SELECT ON audit_events TO audit_reader",
    "ALTER TABLE audit_events ENABLE ROW LEVEL SECURITY",
    # No FORCE: the table's owner (the migration and partition-maintenance role) is not subject to the policies, as it could drop the table
    # anyway, and the default-partition repair must be able to move rows. The writer and reader roles are.
    "CREATE POLICY writer_insert ON audit_events FOR INSERT TO audit_writer WITH CHECK (true)",
    "CREATE POLICY writer_read ON audit_events FOR SELECT TO audit_writer USING (true)",
    "CREATE POLICY reader_own_tenant ON audit_events FOR SELECT TO audit_reader USING (tenant_id = current_setting('app.tenant_id', true))",
]


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for table in ("audit_dead_letters", "audit_offsets", "audit_chain_heads", "audit_events"):
        op.execute(f"DROP TABLE {table}")
