"""Create the next days' partitions of the audit table:  python -m audit_writer.partitions [--days 14]
Run it from a schedule (daily), as the schema owner:  AUDIT_MIGRATE_DSN=... make audit-partitions"""
import argparse
import os
from datetime import datetime, timezone

from audit_writer.store import ensure_partitions

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=14)
    args = p.parse_args()
    dsn = os.environ.get("AUDIT_MIGRATE_DSN")
    if not dsn:
        raise SystemExit("AUDIT_MIGRATE_DSN is not set")
    print("created:", ensure_partitions(dsn, datetime.now(timezone.utc), args.days) or "none (all exist)")
