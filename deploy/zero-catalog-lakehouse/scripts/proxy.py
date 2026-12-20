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

"""Test-only barrier and lost acknowledgement on the private Compose network."""
import http.client
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

barrier = threading.Barrier(2, timeout=60)
lock = threading.Lock()
submissions = []
faulted = False


class Proxy(BaseHTTPRequestHandler):
    def forward(self):
        global faulted
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        write = self.command == "POST" and self.path == "/api/v1/jobs"
        job = json.loads(body) if write else {}
        target = "clean_orders" in job.get("sql", "").split(" WITH ", 1)[0].lower()
        if target and Path("/race").exists():
            with lock:
                submissions.append(job)
            barrier.wait()
            assert submissions[0]["sql"] == submissions[1]["sql"]
            assert submissions[0]["idempotency_key"] == submissions[1]["idempotency_key"]
            Path("/race-ok").write_text(job["sql"])
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ("host", "connection", "accept-encoding")}
        conn = http.client.HTTPConnection("goose", 8080, timeout=90)
        try:
            conn.request(self.command, self.path, body, headers)
            response = conn.getresponse()
            data = response.read()
            status = response.status
            with lock:
                if target and Path("/lose").exists() and not faulted and 200 <= status < 300:
                    faulted = True
                    Path("/lost").touch()
                    status = 503
                    data = b'{"error":{"code":"DurabilityUncertain","message":"lost acknowledgement"}}'
            self.send_response(status)
            for name in ("Content-Type", "X-Goose-Coordinator-Id"):
                if response.getheader(name):
                    self.send_header(name, response.getheader(name))
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        finally:
            conn.close()

    do_GET = do_POST = do_DELETE = forward


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Proxy).serve_forever()
