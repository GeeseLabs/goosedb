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

"""Local static worker process adapter for Python-managed Flocks."""

import os
from pathlib import Path
import secrets
import subprocess


def node_args(threads=None, memory_limit=None):
    """Build physical resource flags shared by coordinator and local workers."""
    args = []
    if threads is not None:
        args.extend(["--threads", str(threads)])
    if memory_limit is not None:
        args.extend(["--memory-limit", str(memory_limit)])
    return args


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class LocalWorkers:
    """Supervise a fixed set of local worker children launched by this process."""

    def __init__(self, binary, url, directory, cluster_token_file=None, *,
                 quiet=False, threads=None, memory_limit=None):
        self.binary = binary
        self.url = url
        self.directory = directory
        self.cluster_token_file = cluster_token_file
        self.quiet = quiet
        self.threads = threads
        self.memory_limit = memory_limit
        self.children = []

    def start(self, count: int) -> None:
        for _ in range(count):
            worker_id = "local-" + secrets.token_hex(8)
            args = [self.binary, "worker", "--id", worker_id, "--join", self.url,
                    "--direct-bind", "127.0.0.1:0",
                    "--scratch-dir", str(Path(self.directory) / "worker-scratch")]
            limits = node_args(self.threads, self.memory_limit)
            args.extend(limits if limits else ["--threads", "2"])
            if self.cluster_token_file:
                args.extend(["--cluster-token-file", self.cluster_token_file])
            # Do not give workers the controller's client token or host credentials.
            child = subprocess.Popen(args, cwd=self.directory, stdin=subprocess.DEVNULL,
                                     stdout=subprocess.DEVNULL if self.quiet else None,
                                     stderr=subprocess.DEVNULL if self.quiet else None,
                                     start_new_session=os.name != "nt",
                                     env={"HOME": str(self.directory), "PATH": os.defpath, "RUST_LOG": "warn"})
            self.children.append((worker_id, child))

    def check_alive(self) -> None:
        for worker_id, child in self.children:
            if child.poll() is not None:
                raise RuntimeError(f"{worker_id} exited unexpectedly ({child.returncode})")

    def close(self) -> None:
        failed = []
        first_error = None
        for worker_id, child in self.children:
            try:
                stop(child)
            except BaseException as error:
                failed.append((worker_id, child))
                if first_error is None:
                    first_error = error
        self.children = failed
        if first_error is not None:
            raise first_error
