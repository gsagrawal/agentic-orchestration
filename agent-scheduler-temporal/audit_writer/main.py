"""Run the audit writer:  python -m audit_writer.main

    AUDIT_WRITER_DSN   Postgres connection string of the writer role (required)
    AUDIT_FAKE_FILE    the JSON-lines file the executor's file fake publishes to (the only source so far)
"""
import argparse
import logging
import os
import signal
import threading

from audit_writer.sources import FileSource, SourceFatal
from audit_writer.store import PositionConflict, PostgresAuditStore
from audit_writer.writer import AuditWriter


def build_source():
    path = os.environ.get("AUDIT_FAKE_FILE")
    if path:
        return FileSource(path)
    raise RuntimeError("no audit source: set AUDIT_FAKE_FILE")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--batch-size", type=int, default=500)
    p.add_argument("--poll-interval", type=float, default=0.5, help="seconds to wait when there is nothing to read")
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    dsn = os.environ.get("AUDIT_WRITER_DSN")
    if not dsn:
        raise SystemExit("AUDIT_WRITER_DSN is not set")
    source, store = build_source(), PostgresAuditStore(dsn)
    writer, stop = AuditWriter(source, store, args.batch_size, args.poll_interval), threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    print(f"audit writer: source={source.source_id}", flush=True)
    try:
        writer.run_forever(stop)
    except (SourceFatal, PositionConflict) as e:
        raise SystemExit(f"audit writer stopped: {e}")  # a non-zero exit, so a supervisor notices
    finally:
        source.close()
        store.close()
