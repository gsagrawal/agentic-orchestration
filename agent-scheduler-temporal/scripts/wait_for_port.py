"""Wait until a local TCP port accepts connections (used by the Makefile).

    python -m scripts.wait_for_port 7233 [timeout_seconds]
"""
import socket
import sys
import time


def main() -> None:
    port = int(sys.argv[1])
    end = time.time() + (float(sys.argv[2]) if len(sys.argv) > 2 else 180)
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.5)
    sys.exit(f"port {port} did not open in time (see .run/*.log)")


if __name__ == "__main__":
    main()
