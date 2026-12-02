"""Run the retention purge once:  python -m agent_executor.session_log.purge   (schedule it, for example daily)."""
import asyncio
from datetime import datetime, timezone

from agent_executor.config import ExecutorSettings
from agent_executor.session_log.factory import open_purger


async def main() -> None:
    purger = await open_purger(ExecutorSettings())
    try:
        print(f"purged {await purger.purge_expired(datetime.now(timezone.utc))} sessions")
    finally:
        await purger.close()


if __name__ == "__main__":
    asyncio.run(main())
