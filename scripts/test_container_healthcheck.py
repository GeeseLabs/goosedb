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

"""Exercise the image's health probe without Docker or a running coordinator."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


@unittest.skipUnless(os.name == "posix", "requires a POSIX shell")
class ContainerHealthcheckTest(unittest.TestCase):
    def test_serve_address_precedence_and_worker_bypass(self):
        dockerfile = (Path(__file__).resolve().parents[1] / "Dockerfile").read_text()
        probe = dockerfile.split("> /usr/local/bin/goose-healthcheck\n", 1)[1].split("\nEOF", 1)[0]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "server.toml").write_text(
                '[other]\nhttp = "wrong:1234"\n[server] # bind\nhttp = \'[::]:8081\'\n'
            )
            curl = root / "curl"
            curl.write_text('#!/bin/sh\nfor arg do url=$arg; done\nprintf %s "$url" >&2\n')
            curl.chmod(0o755)
            for args, env, address in [
                ("worker", "", None),
                ("serve", "", "127.0.0.1:8080"),
                ("serve --config missing.toml", "", "127.0.0.1:8080"),
                ("serve --config server.toml", "", "[::1]:8081"),
                ("--config=server.toml serve", "", "[::1]:8081"),
                ("--config=server.toml serve", "[::1]:8082", "[::1]:8082"),
                ("serve --http 0.0.0.0:8083", "", "127.0.0.1:8083"),
                ("serve --http=0.0.0.0:8083", "localhost:1234", "127.0.0.1:8083"),
                ("serve --listen [::]:8084", "", "[::1]:8084"),
                ("serve --listen=[::]:8084", "", "[::1]:8084"),
                ("serve --bind [::1]:8085", "", "[::1]:8085"),
                ("serve --bind=[::1]:8085", "", "[::1]:8085"),
            ]:
                with self.subTest(args=args):
                    (root / "cmdline").write_bytes(b"goose\0" + b"\0".join(args.encode().split()) + b"\0")
                    result = subprocess.run(
                        ["sh", "-c", probe.replace("/proc/1/cmdline", "cmdline")],
                        cwd=root, env={"PATH": tmp + os.pathsep + os.defpath, "GOOSE_HTTP_ADDR": env},
                        capture_output=True, text=True, check=True,
                    )
                    self.assertEqual(result.stderr, f"http://{address}/healthz" if address else "")
