"""One rule for the ids that end up in object-store keys, file paths and stream keys (tenant, session)."""
import re

SAFE_ID = re.compile(r"[A-Za-z0-9._:@-]{1,200}")  # no "/" and no spaces; the session manager's own pattern is narrower


def check_id(name: str, value: str) -> str:
    if not isinstance(value, str) or not SAFE_ID.fullmatch(value) or set(value) == {"."}:  # "." and ".." are paths
        raise ValueError(f"{name} {value!r} is empty or has characters that are not allowed")
    return value
