"""The session log's building blocks that need no database."""
import os
from pathlib import Path

import pytest

from agent_executor.session_log.blobs import LocalBlobStore
from agent_executor.session_log.config import SessionLogConfig
from agent_executor.session_log.crypto import Cipher, SharedKeyProvider
from agent_executor.session_log.models import Entry, Kind, ModelReplyPayload, ToolRequestPayload, ToolResultPayload, check_id, seq_for
from shared.scrub import REDACTED, scrub, scrub_text


def test_seq_is_deterministic_and_ordered_within_a_step():
    assert seq_for(0, Kind.MODEL_REPLY) < seq_for(0, Kind.TOOL_REQUEST) < seq_for(0, Kind.TOOL_RESULT) < seq_for(1, Kind.MODEL_REPLY)
    assert seq_for(3, Kind.TOOL_RESULT) == seq_for(3, Kind.TOOL_RESULT)


@pytest.mark.parametrize("bad", ["", "a/b", "..", "a b", "x" * 201, "a\nb", "abc\n"])
def test_unsafe_ids_are_refused(bad):
    with pytest.raises(ValueError):
        check_id("tenant", bad)
    with pytest.raises(ValueError):
        Entry(bad, "s", 0, Kind.MODEL_REPLY, 1, REPLY)


REPLY = ModelReplyPayload(action={"do": "finish"})


def test_entry_needs_a_valid_step_and_attempt():
    with pytest.raises(ValueError):
        Entry("t", "s", -1, Kind.MODEL_REPLY, 1, REPLY)
    with pytest.raises(ValueError):
        Entry("t", "s", 0, Kind.MODEL_REPLY, 0, REPLY)


def test_an_entry_must_carry_the_payload_of_its_kind():
    request = ToolRequestPayload(tool="lookup", args={"q": "x"}, key="s:0")
    Entry("t", "s", 0, Kind.TOOL_REQUEST, 1, request)  # fine
    with pytest.raises(ValueError, match="needs a ToolRequestPayload"):
        Entry("t", "s", 0, Kind.TOOL_REQUEST, 1, REPLY)
    with pytest.raises(ValueError):
        Entry("t", "s", 0, Kind.TOOL_RESULT, 1, {"status": "ok"})  # a bare dict is not a payload


def test_payload_models_check_what_is_written_and_read_back():
    assert ToolResultPayload(status="ok", value={"a": 1}).model_dump(mode="json") == {"status": "ok", "value": {"a": 1}, "tool": None}
    with pytest.raises(ValueError):
        ToolRequestPayload(tool="lookup", args="not a dict", key="k")  # wrong type
    with pytest.raises(ValueError):
        ModelReplyPayload(action={}, surprise=1)  # unknown field
    with pytest.raises(ValueError):
        REPLY.action = {}  # frozen


@pytest.mark.parametrize("secret", [
    "Authorization: Bearer abcdef1234567890", "key AKIAABCDEFGHIJKLMNOP end", "token ghp_abcdefghijklmnopqrstuvwx",
    "sk-abcdefghijklmnopqrstuvwxyz", "api_key=hunter22hunter", 'password: "swordfish123"',
    "-----BEGIN RSA PRIVATE KEY-----\nMIIabc\n-----END RSA PRIVATE KEY-----",
    "Authorization: Basic dXNlcjpwYXNzd29yZA==", "bearer eyJhbGciOiJIUzI1NiJ9.abc123", 'password = "my secret pass"', "token: 'two words'",
])
def test_scrub_removes_secrets(secret):
    cleaned = scrub_text(f"output: {secret}")
    assert REDACTED in cleaned
    for part in ("abcdef1234567890", "AKIAABCDEFGHIJKLMNOP", "hunter22hunter", "swordfish123", "MIIabc", "dXNlcjpwYXNzd29yZA", "secret pass", "two words"):
        assert part not in cleaned


def test_scrub_does_not_mangle_ordinary_words_and_catches_secret_keys():
    prose = "Using basic authentication with bearer authentication, the basic configuration is fine"
    assert scrub_text(prose) == prose
    assert scrub_text("login password=admin api_key=k1 secret: x") == f"login password={REDACTED} api_key={REDACTED} secret: {REDACTED}"  # short is still leaked
    assert scrub_text("token=abc") == f"token={REDACTED}" and scrub_text("token: 123456789") == f"token: {REDACTED}"
    assert scrub({"password": 123456, "api_key": 7, "credentials": {"user": "bob", "port": 5432}, "max_tokens": 1024}) == {
        "password": REDACTED, "api_key": REDACTED, "credentials": {"user": REDACTED, "port": 5432}, "max_tokens": 1024}
    assert scrub_text("max_tokens: 4096 total_tokens=88213 tokenizer=gpt token_count=1234") == "max_tokens: 4096 total_tokens=88213 tokenizer=gpt token_count=1234"
    assert scrub({"credentials": {"user": "bob", "pw": "hunter2hunter2", "port": 5432}, "secrets": ["abc123", 7], "tags": ["a"]}) == {
        "credentials": {"user": REDACTED, "pw": REDACTED, "port": 5432}, "secrets": [REDACTED, 7], "tags": ["a"]}
    assert scrub({"api_key": "abc", "headers": {"Authorization": "x y"}, "count": 3, "note": "ok", "token": "",
                  "access_token": "zzz", "token_count": 1234, "tokens_used": 5, "max_tokens": 1024}) == {
        "api_key": REDACTED, "headers": {"Authorization": REDACTED}, "count": 3, "note": "ok", "token": "",
        "access_token": REDACTED, "token_count": 1234, "tokens_used": 5, "max_tokens": 1024}


def test_scrub_keeps_the_name_and_leaves_ordinary_text_alone():
    assert scrub_text("api_key=hunter22hunter") == f"api_key={REDACTED}"
    assert scrub_text("ls -la /tmp and the weather is fine") == "ls -la /tmp and the weather is fine"
    assert scrub({"a": ["x api_key=abcd1234", 5, None], "b": {"c": "ok"}}) == {"a": [f"x api_key={REDACTED}", 5, None], "b": {"c": "ok"}}


def make_cipher() -> Cipher:
    return Cipher(SharedKeyProvider(os.urandom(32)))


def test_cipher_round_trips_and_binds_the_tenant():
    cipher = make_cipher()
    key_id, blob = cipher.encrypt("acme", b"secret text")
    assert b"secret text" not in blob
    assert cipher.decrypt("acme", key_id, blob) == b"secret text"
    with pytest.raises(ValueError):  # the same row under another tenant's id does not decrypt
        cipher.decrypt("globex", key_id, blob)
    with pytest.raises(KeyError):
        cipher.decrypt("acme", "other-key", blob)
    key_id, placed = cipher.encrypt("acme", b"x", "s1/4")
    assert cipher.decrypt("acme", key_id, placed, "s1/4") == b"x"
    with pytest.raises(ValueError):  # the same tenant, but moved to another session or position
        cipher.decrypt("acme", key_id, placed, "s2/4")
    with pytest.raises(ValueError):
        cipher.decrypt("acme", key_id, placed, "s1/8")
    tampered = blob[:-1] + bytes([blob[-1] ^ 1])
    with pytest.raises(ValueError):
        cipher.decrypt("acme", key_id, tampered)


def test_two_encryptions_of_the_same_text_differ():
    cipher = make_cipher()
    assert cipher.encrypt("t", b"x")[1] != cipher.encrypt("t", b"x")[1]


def test_the_shared_key_provider_needs_32_bytes():
    with pytest.raises(ValueError):
        SharedKeyProvider(b"short")
    assert SharedKeyProvider(os.urandom(32)).current("t")[0] == "shared-1"


async def test_blob_store_round_trip_delete_and_traversal(tmp_path):
    store = LocalBlobStore(str(tmp_path / "blobs"))
    await store.put("acme/s1/4-1", b"one")
    await store.put("acme/s1/8-1", b"two")
    await store.put("acme/s2/4-1", b"three")
    await store.put("acme/s1/4-1abc", b"sibling")
    assert await store.get("acme/s1/4-1") == b"one"
    await store.delete("acme/s1/4-1")
    await store.delete("acme/s1/4-1")  # already gone: not an error
    assert await store.delete_prefix("acme/s1/") == 2  # a plain string prefix: both remaining blobs of the session
    assert await store.delete_prefix("acme/s1/") == 0
    await store.put("acme/s3/5-1-ab", b"x")
    await store.put("acme/s3/5-1-abcdef", b"y")
    assert await store.delete_prefix("acme/s3/5-1-ab") == 2 and await store.delete_prefix("acme/s3/5-1-ab") == 0  # true prefix semantics
    assert await store.get("acme/s2/4-1") == b"three"
    for bad in ("../escape", "acme/../../escape"):
        with pytest.raises(ValueError):
            await store.put(bad, b"x")


def test_config_file_is_loaded_and_checked(tmp_path):
    cfg = SessionLogConfig.load()  # the shipped agent_executor/session_log/session_log.toml
    assert Path(cfg.blob_dir).is_absolute()  # the same folder wherever a process is started from
    assert cfg.payload_threshold_bytes == 65536 and cfg.default_retention_days == 30 and cfg.unclosed_grace_days == 14
    custom = tmp_path / "c.toml"
    custom.write_text("[payload]\nthreshold_bytes = 100\n[retention]\ndefault_days = 7\n[retention.tenants]\nacme = 90\n")
    cfg = SessionLogConfig.load(custom)
    assert cfg.payload_threshold_bytes == 100 and cfg.retention_days("acme") == 90 and cfg.retention_days("other") == 7
    custom.write_text("[payload]\nthreshold_bytes = 0\n")
    with pytest.raises(ValueError):
        SessionLogConfig.load(custom)
    custom.write_text("[retention.tenants]\nacme = 0\n")
    with pytest.raises(ValueError):
        SessionLogConfig.load(custom)
    assert SessionLogConfig().retention_days("x") == 30


# ---- the context rebuilt from the log (session_log/context.py) ----

def _e(step, kind, **payload):
    from agent_executor.session_log.models import PAYLOAD_MODELS

    return Entry("acme", "s1", step, kind, 1, PAYLOAD_MODELS[kind].model_validate(payload))


def test_the_context_is_in_step_order_whatever_order_the_entries_come_in():
    from agent_executor.session_log.context import SANDBOX_RECREATED, build_context

    entries = [
        _e(1, Kind.INPUT, messages=[{"message_id": "m1", "content": "also"}]),
        _e(0, Kind.TOOL_RESULT, tool="run_code", status="ok", value={"out": "x"}),
        _e(0, Kind.TOOL_REQUEST, tool="run_code", args={}, key="s1:0", sandbox_recreated=True),
        _e(0, Kind.MODEL_REPLY, action={"do": "tool", "tool": "run_code"}),
        _e(0, Kind.INPUT, messages=[{"content": "go"}]),
        _e(1, Kind.MODEL_REPLY, action={"do": "ask_human", "question": "ok?"}),
        _e(1, Kind.HUMAN_REPLY, content="no", rejected=True),
    ]
    assert build_context(entries) == [
        {"role": "user", "content": "go"},
        {"role": "assistant", "step": 0, "action": {"do": "tool", "tool": "run_code"}},
        {"role": "system", "step": 0, "content": SANDBOX_RECREATED},  # before the result, as it was when the history was in the workflow
        {"role": "tool", "step": 0, "tool": "run_code", "status": "ok", "value": {"out": "x"}},
        {"role": "user", "message_id": "m1", "content": "also"},
        {"role": "assistant", "step": 1, "action": {"do": "ask_human", "question": "ok?"}},
        {"role": "human", "step": 1, "rejected": True, "content": "no"},
    ]


def test_the_context_for_a_step_stops_before_that_steps_own_reply_request_and_result():
    from agent_executor.session_log.context import build_context

    entries = [_e(0, Kind.INPUT, messages=[{"content": "go"}]), _e(0, Kind.MODEL_REPLY, action={"do": "finish"}),
               _e(1, Kind.INPUT, messages=[{"content": "more"}]), _e(1, Kind.MODEL_REPLY, action={"do": "finish"}),
               _e(2, Kind.INPUT, messages=[{"content": "later"}])]
    assert [m.get("content") or m["role"] for m in build_context(entries, for_step=1)] == ["go", "assistant", "more"]


def test_a_human_reply_and_a_tool_result_cannot_both_take_the_same_step():
    assert seq_for(2, Kind.HUMAN_REPLY) == seq_for(2, Kind.TOOL_RESULT)  # a step asks a human or calls a tool, never both
    assert len({seq_for(2, k) for k in (Kind.MODEL_REPLY, Kind.TOOL_REQUEST, Kind.TOOL_RESULT, Kind.INPUT)}) == 4


def test_workers_that_start_together_on_a_fresh_directory_can_all_open_the_sqlite_log(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    from agent_executor.session_log.sqlite import SqliteSessionLog

    path = str(tmp_path / "session_log.db")
    with ThreadPoolExecutor(8) as pool:
        opened = list(pool.map(lambda _: SqliteSessionLog(path), range(8)))  # none of them fails on the switch to WAL
    assert len(opened) == 8


def test_a_page_read_back_with_read_result_is_not_changed_by_scrubbing_it_again():
    from agent_executor.context.stub import read_stored
    from shared.scrub import scrub
    page = read_stored(scrub({"password": "hunter2", "token": "abcdef123456"}), 3, 0, None, 1_000)
    assert scrub(page) == page
    assert scrub('{"password": "[REDACTED]"}') == '{"password": "[REDACTED]"}'
    assert scrub("password=hunter2") == "password=[REDACTED]"  # a real secret is still redacted


def test_only_a_complete_redaction_marker_is_left_alone_text_after_it_is_redacted():
    from shared.scrub import scrub
    assert scrub("password=[REDACTED]s3cr3t") == "password=[REDACTED]"
    assert scrub("token=[REDACTED]s3cr3t") == "token=[REDACTED]"
    assert scrub('{"password": "[REDACTED]"}') == '{"password": "[REDACTED]"}'
