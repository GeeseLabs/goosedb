# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise the TUI REPL and non-interactive progress line on a real PTY."""

import codecs
import errno
import fcntl
import json
import os
import pty
import re
import select
import signal
import struct
import subprocess
import sys
import termios
import time
from pathlib import Path
from urllib.request import urlopen

ANSI_CSI_RE = re.compile(rb"\x1b\[[0-9;?]*[ -/]*[@-~]")
ANSI_OSC_RE = re.compile(rb"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")


def strip_ansi(raw: bytes) -> bytes:
    return ANSI_OSC_RE.sub(b"", ANSI_CSI_RE.sub(b"", raw))


def decode_utf8_prefix(raw: bytes) -> str:
    """Decode complete leading UTF-8 bytes without failing on a trailing partial PTY split."""
    return codecs.getincrementaldecoder("utf-8")().decode(raw, final=False)


def respond_terminal_queries(fd, chunk):
    # Answer OSC 11 background query and DSR cursor-position query like a real terminal,
    # exercising default inline viewport mode and automatic light/dark detection.
    for _ in range(chunk.count(b"\x1b]11;?")):
        os.write(fd, b"\x1b]11;rgb:faf9/f9f8/f6f5\x07")
    for _ in range(chunk.count(b"\x1b[6n")):
        os.write(fd, b"\x1b[1;1R")


def drain(fd, transcript, duration):
    deadline = time.monotonic() + duration
    while time.monotonic() < deadline:
        remaining = max(0.0, deadline - time.monotonic())
        if select.select([fd], [], [], min(0.02, remaining))[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            respond_terminal_queries(fd, chunk)
            transcript.extend(chunk)


def wait_for(fd, marker, transcript, start, plain=False, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        haystack = strip_ansi(bytes(transcript[start:])) if plain else bytes(transcript[start:])
        if marker in haystack:
            return
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            respond_terminal_queries(fd, chunk)
            transcript.extend(chunk)
    tail = strip_ansi(bytes(transcript[start:]))[-800:]
    raise AssertionError(f"Missing {marker!r} in {tail!r}")


def repl(binary, endpoint):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        with urlopen(endpoint + "/api/v1/cluster", timeout=5) as response:
            if json.load(response)["metrics"]["healthy_workers"] == 2:
                break
        time.sleep(0.05)
    else:
        raise AssertionError("two progress workers must be registered")
    fixture = Path("progress-events.jsonl").resolve()
    with fixture.open("w") as out:
        for i in range(32000):
            print(json.dumps({"v": i, "k": i % 2}) + " " * 384, file=out)
    child, fd = pty.fork()
    if child == 0:
        try:
            fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 180, 0, 0))
            os.execv(binary, [binary, "--no-workspace", "--threads", "2"])
        finally:
            os._exit(127)
    data = bytearray()
    remote_label = f"remote:{endpoint.split('://')[1]}/default".encode()
    try:
        # 1. Verify default inline REPL mode renders without entering alternate screen.
        wait_for(fd, b"F1 Help", data, 0, plain=True)
        assert b"\x1b[?1049h" not in data, "default inline mode must not enter alternate screen on startup"
        assert b"\x1b[?1000h" not in data, "inline mode must never enable mouse capture"
        screen = strip_ansi(bytes(data))
        for item in [b"GooseDB", b"local:memory/default", b"catalogs: sample", "local ❯".encode()]:
            assert item in screen, f"Missing {item!r} in initial TUI frame"

        # 2. Open Help panel with F1 and dismiss with Esc, staying inline without entering alt screen.
        start = len(data)
        os.write(fd, b"\x1bOP")
        wait_for(fd, b"CALL sample_query('tpch', 6)", data, start, plain=True)
        os.write(fd, b"\x1b")
        drain(fd, data, 0.1)

        # 2b. Single-line SHOW CATALOGS submits on Enter without a trailing semicolon.
        start = len(data)
        os.write(fd, b"SHOW CATALOGS\r")
        wait_for(fd, b"sample", data, start, plain=True)

        # 3. Multiline REPL Enter: incomplete SQL continues, `;` + Enter runs immediately!
        start = len(data)
        os.write(fd, b"SELECT\r")
        drain(fd, data, 0.1)
        os.write(fd, b"42 AS answer;\r")
        wait_for(fd, b"answer", data, start, plain=True)
        wait_for(fd, b"42", data, start, plain=True)
        wait_for(fd, b"1 row", data, start, plain=True)

        # 3b. Ctrl+O opens read-only Result Inspector and `q` exits immediately.
        start = len(data)
        os.write(fd, b"\x0f")
        wait_for(fd, b"RESULT INSPECTOR", data, start, plain=True)
        os.write(fd, b"q")
        drain(fd, data, 0.1)

        # 4. Switch to remote coordinator via .connect + Enter and verify `flock:<host> ❯` prompt.
        start = len(data)
        os.write(fd, f".connect {endpoint}\r".encode())
        wait_for(fd, remote_label, data, start, plain=True)
        wait_for(fd, f"flock:{endpoint.split('://')[1]}".encode(), data, start, plain=True)

        # 5. Execute distributed join query with `;` + Enter, verify live workers, cancel via Ctrl+C.
        start = len(data)
        query = (
            f"SELECT SUM((a.v + b.v) % 7) AS unfinished "
            f"FROM read_jsonl('{fixture}') a JOIN read_jsonl('{fixture}') b ON a.k = b.k;\r"
        ).encode()
        os.write(fd, query)
        wait_for(fd, b"Ctrl+C to cancel", data, start, plain=True)

        poll_deadline = time.monotonic() + 15
        job = None
        while time.monotonic() < poll_deadline:
            with urlopen(endpoint + "/api/v1/jobs?state=running", timeout=5) as response:
                jobs = json.load(response)["jobs"]
                job = next((j for j in jobs if "AS unfinished" in j["sql"]), None)
                if job is not None and job["progress"].get("active_workers", 0) >= 1:
                    break
            time.sleep(0.05)
        assert job is not None, "expected distributed job to be running"
        assert job["routing_mode"] == "DistributedCluster", job

        cancel_start = len(data)
        os.write(fd, b"\x03")
        wait_for(fd, b"Cancelled", data, cancel_start, plain=True)

        # 6. Reconnect to :memory: and run a query with Enter.
        start = len(data)
        os.write(fd, b".connect :memory:\r")
        wait_for(fd, b"local:memory/default", data, start, plain=True)

        start = len(data)
        os.write(fd, b"SELECT 7 AS restored;\r")
        wait_for(fd, b"restored", data, start, plain=True)
        wait_for(fd, b"7", data, start, plain=True)

        # 7. Exit cleanly with Ctrl+Q, leaving scrollback intact and restoring terminal modes.
        exit_start = len(data)
        os.write(fd, b"\x11")
        deadline = time.monotonic() + 20
        eof = False
        while time.monotonic() < deadline:
            if not eof and select.select([fd], [], [], 0.02)[0]:
                try:
                    chunk = os.read(fd, 65536)
                except OSError as err:
                    if err.errno != errno.EIO:
                        raise
                    chunk = b""
                if chunk:
                    respond_terminal_queries(fd, chunk)
                    data.extend(chunk)
                else:
                    eof = True
            done, status = os.waitpid(child, os.WNOHANG)
            if done:
                child = None
                assert os.waitstatus_to_exitcode(status) == 0
                break
            if eof:
                time.sleep(0.01)
        assert child is None, f"Ctrl+Q must exit cleanly: {strip_ansi(bytes(data[-1000:]))!r}"
        assert b"\x1b[?1049h" not in data, "inline REPL must never enter alternate screen"
        assert b"\x1b[?2004l" in data[exit_start:], "TUI must disable bracketed paste on exit"
        assert b"\x1b[?25h" in data[exit_start:], "TUI must show cursor on exit"
    finally:
        os.close(fd)
        if child is not None:
            try:
                os.kill(child, signal.SIGTERM)
            except ProcessLookupError:
                pass
            deadline = time.monotonic() + 2
            while not os.waitpid(child, os.WNOHANG)[0]:
                if time.monotonic() >= deadline:
                    os.kill(child, signal.SIGKILL)
                    os.waitpid(child, 0)
                    break
                time.sleep(0.02)


def slow_stdin(binary, terminal, no_color=False):
    # Block the reader on stdin until the observer has had time to draw.
    read_fd, write_fd = pty.openpty() if terminal else os.pipe()
    command = [binary, "--no-workspace", "--format", "jsonl", "-c",
               "SELECT COUNT(*) AS n FROM read_csv('-')"]
    environment = os.environ.copy()
    if no_color:
        environment["NO_COLOR"] = "1"
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=write_fd, env=environment) as proc:
        data = bytearray()
        try:
            if terminal:
                wait_for(read_fd, b"rows/s", data, 0)
            else:
                time.sleep(2.2)
            output, _ = proc.communicate(b"n\n1\n2\n", timeout=20)
            assert proc.returncode == 0 and output.strip() == b'{"n":2}', output
            while select.select([read_fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(read_fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                data.extend(chunk)
            if terminal:
                assert b"avg " in data and b"MB/s" in data and data.endswith(b"\n"), data
                assert (b"\x1b[2m" in data) == (not no_color)
                assert (b"\x1b[32m" in data) == (not no_color)
            else:
                assert data == b"", data
        finally:
            os.close(write_fd)
            os.close(read_fd)
            if proc.poll() is None:
                proc.kill()


if __name__ == "__main__":
    binary, endpoint = sys.argv[1:]
    os.environ.update(TERM="xterm-256color", GOOSE_HISTORY="off")
    os.environ.pop("NO_COLOR", None)
    repl(binary, endpoint)
    slow_stdin(binary, True)
    slow_stdin(binary, True, no_color=True)
    slow_stdin(binary, False)
