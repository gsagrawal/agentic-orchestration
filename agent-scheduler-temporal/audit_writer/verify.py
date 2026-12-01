"""Check a tenant's hash chain:  AUDIT_VERIFY_DSN=... python -m audit_writer.verify --tenant acme
Prints what is wrong and exits 1, or says the chain is intact."""
import argparse
import os

from audit_writer.store import PostgresAuditStore

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--tenant", required=True)
    args = p.parse_args()
    dsn = os.environ.get("AUDIT_VERIFY_DSN")
    if not dsn:
        raise SystemExit("AUDIT_VERIFY_DSN is not set (a role that can read the tenant's events and the chain heads)")
    store = PostgresAuditStore(dsn)
    try:
        problems = store.verify_chain(args.tenant)
    finally:
        store.close()
    print("\n".join(problems) if problems else f"{args.tenant}: the chain is intact")
    raise SystemExit(1 if problems else 0)
