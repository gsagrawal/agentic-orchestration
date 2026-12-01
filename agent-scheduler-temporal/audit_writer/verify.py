"""Check a tenant's hash chain:  AUDIT_VERIFY_DSN=... python -m audit_writer.verify --tenant acme [--no-head-check]
Prints what is wrong and exits 1, or says the chain is intact. The least-privileged audit_reader role can read the events but not the
chain heads, so it needs --no-head-check (the chain itself is still fully checked; only "does the last event match the head" is not)."""
import argparse
import os

from audit_writer.store import PostgresAuditStore

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--tenant", required=True)
    p.add_argument("--no-head-check", action="store_true", help="for a role that cannot read audit_chain_heads")
    args = p.parse_args()
    dsn = os.environ.get("AUDIT_VERIFY_DSN")
    if not dsn:
        raise SystemExit("AUDIT_VERIFY_DSN is not set (a role that can read the tenant's events; add --no-head-check if it cannot read the chain heads)")
    store = PostgresAuditStore(dsn)
    try:
        problems = store.verify_chain(args.tenant, check_head=not args.no_head_check)
    finally:
        store.close()
    print("\n".join(problems) if problems else f"{args.tenant}: the chain is intact")
    raise SystemExit(1 if problems else 0)
