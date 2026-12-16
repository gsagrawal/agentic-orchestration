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
    # name = value / name: value for names that are always secrets: a quoted value (spaces allowed) or one word, of ANY length
    # ("password=admin" is a leaked password however short it is)
    (re.compile(r"(?i)((?:api[_-]?key|secret|passw(?:or)?d)[\"']?\s*[:=]\s*)(?!\"\[REDACTED\]\"|'\[REDACTED\]'|\[REDACTED\](?![^\s\"',;]))(?:\"[^\"]*\"|'[^']*'|[^\s\"',;]+)"), r"\g<1>" + REDACTED),
    # "token" is also a count in "max_tokens: 4096", so a bare number that short is left alone; anything with a letter, or long, is not
    (re.compile(r"(?i)(token[\"']?\s*[:=]\s*)(?!\"\[REDACTED\]\"|'\[REDACTED\]'|\[REDACTED\](?![^\s\"',;]))(?:\"[^\"]*\"|'[^']*'|(?=[^\s\"',;]*[A-Za-z])[^\s\"',;]+|[^\s\"',;]{6,})"), r"\g<1>" + REDACTED),
]
# A dict key that names a secret: its value is redacted whatever it looks like.
# It must END with the word, so "access_token" and "client_secret" match and "token_count" does not.
_SECRET_KEY = re.compile(r"(?i)(api[_-]?key|secret|token|passw(?:or)?d|authorization|credential|private[_-]?key)s?$")
# A number directly under one of these keys is a credential too ({"password": 123456}). "token" is left out on purpose: "max_tokens": 1024 is
# a count. Numbers deeper inside a "credentials" object ({"credentials": {"port": 5432}}) are metadata and stay.
_SECRET_NUMBER_KEY = re.compile(r"(?i)(api[_-]?key|secret|passw(?:or)?d|authorization|credential|private[_-]?key)s?$")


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
    looks like. A number directly under a password, secret or key is redacted too; other numbers are kept (so "max_tokens": 1024 and
    "credentials": {"port": 5432} survive)."""
    if isinstance(value, str):
        return scrub_text(value)
    if isinstance(value, dict):
        return {k: _scrub_value(k, v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [scrub(v) for v in value]
    return value


def _scrub_value(key, value):
    if isinstance(key, str) and _SECRET_KEY.search(key):
        if isinstance(value, (int, float)) and not isinstance(value, bool) and _SECRET_NUMBER_KEY.search(key):
            return REDACTED  # a numeric password or key
        return _redact_all(value)
    return scrub(value)
