#!/usr/bin/env python3
"""Chromium Native Messaging host for Claude Hub OAuth callback capture."""

import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import time


def read_message():
    raw_len = sys.stdin.buffer.read(4)
    if len(raw_len) < 4:
        return None
    msg_len = struct.unpack("<I", raw_len)[0]
    if msg_len <= 0 or msg_len > 65536:
        return None
    payload = sys.stdin.buffer.read(msg_len)
    if len(payload) < msg_len:
        return None
    return json.loads(payload.decode("utf-8"))


def write_message(obj):
    encoded = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    sys.stdout.buffer.write(struct.pack("<I", len(encoded)))
    sys.stdout.buffer.write(encoded)
    sys.stdout.buffer.flush()


def main():
    msg = read_message()
    if not isinstance(msg, dict):
        write_message({"ok": False, "error": "invalid payload"})
        return 0

    code = str(msg.get("code", "")).strip()
    state = str(msg.get("state", "")).strip()
    url = str(msg.get("url", "")).strip()

    if not code or not state or len(code) > 1024 or len(state) > 512:
        write_message({"ok": False, "error": "missing or invalid code/state"})
        return 0

    runtime_dir = Path(os.environ.get("XDG_RUNTIME_DIR") or "/tmp")
    runtime_dir.mkdir(parents=True, exist_ok=True)
    target = runtime_dir / "oauth-callback.json"

    record = {
        "code": code,
        "state": state,
        "url": url[:2048],
        "ts": int(time.time()),
    }

    fd, tmp_name = tempfile.mkstemp(prefix=".oauth-cb-", dir=str(runtime_dir))
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(record, fh, separators=(",", ":"))
        os.replace(tmp_name, target)
    except Exception as exc:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        write_message({"ok": False, "error": str(exc)})
        return 1

    write_message({"ok": True})
    return 0


if __name__ == "__main__":
    sys.exit(main())
