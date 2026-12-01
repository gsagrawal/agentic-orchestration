"""Shared by the demo scripts: narrate a step, record a check, print the PASS/FAIL list."""
CHECKS: list[tuple[str, bool]] = []


def say(msg: str) -> None:
    print(f"\n>>> {msg}", flush=True)


def check(name: str, ok: bool) -> None:
    CHECKS.append((name, ok))


def report() -> int:
    print()
    for name, ok in CHECKS:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    ok = all(ok for _, ok in CHECKS)
    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1
