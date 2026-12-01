"""Best-effort removal of secrets before anything is written. Defence in depth only: the proxy keeps
credentials out of API responses, but a command's output can still print one (AUDIT-1), so this is a
backstop and not a guarantee."""
import re

REDACTED = "[REDACTED]"

_TOKEN = r"[A-Za-z0-9._~+/=-]"
# (pattern, replacement). \g<1> keeps the part before the secret, such as the name.
_PATTERNS = [
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(-----END [A-Z ]*PRIVATE KEY-----|$)", re.S), REDACTED),
    # "bearer" or "basic" is also an ordinary word, so require a token-like value: a digit in it, or the header name before it.
    (re.compile(rf"(?i)\bbearer\s+(?={_TOKEN}*\d){_TOKEN}{{12,}}"), REDACTED),
    (re.compile(r"(?i)(\bauthorization[\"']?\s*[:=]\s*[\"']?)(?:basic|bearer|token)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\g<1>" + REDACTED),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), REDACTED),
    (re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"), REDACTED),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{20,}\b"), REDACTED),
    # name = value / name: value, for names that look like secrets: a quoted value (spaces allowed) or one word
    (re.compile(r"(?i)((?:api[_-]?key|secret|token|passw(?:or)?d)[\"']?\s*[:=]\s*)(?:\"[^\"]*\"|'[^']*'|[^\s\"',;]{6,})"), r"\g<1>" + REDACTED),
]
# A dict key that names a secret: its value is redacted whatever it looks like.
# It must END with the word, so "access_token" and "client_secret" match and "token_count" does not.
_SECRET_KEY = re.compile(r"(?i)(api[_-]?key|secret|token|passw(?:or)?d|authorization|credential|private[_-]?key)s?$")


def scrub_text(text: str) -> str:
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def _redact_all(value):
    """Every string beneath this value becomes REDACTED (numbers, booleans and None are kept)."""
    if isinstance(value, str):
        return REDACTED if value else value
    if isinstance(value, dict):
        return {k: _redact_all(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_all(v) for v in value]
    return value


def scrub(value):
    """Scrubs every string in a JSON-like value (dicts, lists, strings); other values pass through. Under a dict key that
    names a secret ("password", "api_key", "access_token", "credentials") every string beneath it is redacted, whatever it
    looks like; numbers under such a key are kept (so "max_tokens": 1024 survives)."""
    if isinstance(value, str):
        return scrub_text(value)
    if isinstance(value, dict):
        return {k: (_redact_all(v) if isinstance(k, str) and _SECRET_KEY.search(k) else scrub(v)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [scrub(v) for v in value]
    return value
