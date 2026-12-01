"""Run the retention purge once:  python -m session_log.purge   (schedule it, for example daily)."""
from datetime import datetime, timezone

from session_log.factory import purger_from_env

if __name__ == "__main__":
    purger = purger_from_env()
    try:
        print(f"purged {purger.purge_expired(datetime.now(timezone.utc))} sessions")
    finally:
        purger.close()
