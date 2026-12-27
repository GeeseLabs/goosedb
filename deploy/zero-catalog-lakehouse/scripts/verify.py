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

"""Run from the sample directory. Each backend gets an isolated project."""
import argparse
import concurrent.futures
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import unquote

FLOW = "curated.default.clean_orders"
VIEW = "curated.default.regional_revenue_view"
RAW = "raw.public.orders"
MODEL = "/etc/gooseflow/models.sql"
WORKSPACE = "/etc/goose/Goosefile.toml"
DEFAULT_FLOW_TOKEN = "goose-lakehouse-flow-token"
DEFAULT_CLIENT_TOKEN = "goose-lakehouse-client-token"
EXPECTED = [["eu-central", "growth", 1, 9500], ["us-east", "enterprise", 3, 81000],
            ["us-west", "enterprise", 1, 18900]]
REPORT = f"SELECT region,tier,paid_orders,revenue_cents FROM {VIEW} ORDER BY region,tier"


def sha256_hex(value):
    return hashlib.sha256(value.encode()).hexdigest()


def render_goose_config(flow_token, client_token):
    return (
        "[[auth.tokens]]\n"
        'roles = ["managed-writer:gooseflow"]\n'
        'scopes = ["query:read", "query:write", "query:maintain"]\n'
        f'sha256 = "{sha256_hex(flow_token)}"\n'
        'subject = "gooseflow"\n'
        'tenant = "gooseflow"\n'
        "\n"
        "[[auth.tokens]]\n"
        'scopes = ["query:read", "query:write"]\n'
        f'sha256 = "{sha256_hex(client_token)}"\n'
        'subject = "lakehouse-client"\n'
        'tenant = "default"\n'
    )


def validate_goose_config():
    cfg = tomllib.loads(Path("goose.toml").read_text())
    assert set(cfg).issubset({"client", "connection", "execution", "server", "auth"}), cfg
    tokens = cfg.get("auth", {}).get("tokens", [])
    assert len(tokens) == 2, tokens
    by_subject = {entry["subject"]: entry for entry in tokens}
    assert set(by_subject) == {"gooseflow", "lakehouse-client"}, by_subject

    flow = by_subject["gooseflow"]
    assert "token" not in flow, flow
    assert flow["sha256"] == sha256_hex(DEFAULT_FLOW_TOKEN), flow
    assert set(flow["scopes"]) == {"query:read", "query:write", "query:maintain"}, flow
    assert flow["roles"] == ["managed-writer:gooseflow"], flow
    assert "cluster:admin" not in flow["scopes"], flow

    client = by_subject["lakehouse-client"]
    assert "token" not in client, client
    assert client["sha256"] == sha256_hex(DEFAULT_CLIENT_TOKEN), client
    assert set(client["scopes"]) == {"query:read", "query:write"}, client
    assert "cluster:admin" not in client["scopes"], client
    assert not any(role.startswith("managed-writer:") for role in client.get("roles", [])), client


def validate_compose_config(stack):
    rendered = json.loads(stack.dc("config", "--format", "json"))
    services = rendered["services"]
    goose = services["goose"]
    assert "GOOSE_TOKEN" not in goose.get("environment", {}), goose
    cmd = goose.get("command", [])
    assert "--config" in cmd and "/etc/goose/goose.toml" in cmd, goose
    expected_flow = stack.env.get("GOOSE_FLOW_TOKEN", DEFAULT_FLOW_TOKEN)
    for service in ("gooseflow", "views"):
        env = services[service]["environment"]
        assert env.get("GOOSE_CONNECT") == "http://goose:8080", (service, env)
        assert env.get("GOOSE_ENDPOINT") == "http://goose:8080", (service, env)
        assert env.get("GOOSE_TOKEN") == expected_flow, (service, env)


def wait(check):
    end = time.monotonic() + 180
    while True:
        try:
            if check():
                return
            reason = "unexpected result"
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            reason = str(error)
        if time.monotonic() > end:
            raise TimeoutError(f"{check}: {reason}")
        time.sleep(2)


class Stack:
    def __init__(self, prod, dry_run=False):
        self.prod = prod
        self.config_file = None
        self.env = dict(os.environ)
        self.env.pop("GOOSE_PROFILE", None)
        self.env.pop("GOOSE_SERVER_CONFIG_FILE", None)
        if prod:
            self.env["GOOSE_PROFILE"] = "prod"
        if dry_run:
            self.env.pop("GOOSE_FLOW_TOKEN", None)
            self.env.pop("GOOSE_CLIENT_TOKEN", None)
        else:
            flow_token = secrets.token_hex(24)
            client_token = secrets.token_hex(24)
            self.env["GOOSE_FLOW_TOKEN"] = flow_token
            self.env["GOOSE_CLIENT_TOKEN"] = client_token
            with tempfile.NamedTemporaryFile(
                "w",
                dir=Path.cwd(),
                prefix=".goose-verify-",
                suffix=".toml",
                delete=False,
            ) as handle:
                handle.write(render_goose_config(flow_token, client_token))
                self.config_file = Path(handle.name)
            self.env["GOOSE_SERVER_CONFIG_FILE"] = str(self.config_file)
        self.prefix = ["docker", "compose", "-p", "lake-" + secrets.token_hex(6),
                       "-f", "docker-compose.yml", "-f", "verify.yml"]

    def cleanup(self):
        if self.config_file is not None:
            self.config_file.unlink(missing_ok=True)
            self.config_file = None

    def dc(self, *args, check=True):
        return subprocess.run(self.prefix + list(args), env=self.env, stdout=subprocess.PIPE,
                              text=True, check=check, timeout=240).stdout.strip()

    def pg(self, sql):
        return self.dc("exec", "-T", "postgres", "psql", "-XAt", "-U", "postgres",
                       "-d", "shop", "-v", "ON_ERROR_STOP=1", "-c", sql)

    def query(self, sql, denied=False, write_origin=None, endpoint="/api/v1/query"):
        payload = {"sql": sql, "wait_ms": 30000}
        if write_origin is not None:
            payload["write_origin"] = write_origin
        req = urllib.request.Request(self.base_url + endpoint, json.dumps(payload).encode(),
                                     {"Authorization": "Bearer " + self.env["GOOSE_CLIENT_TOKEN"],
                                      "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=40) as response:
                result = json.load(response)
        except urllib.error.HTTPError as error:
            if denied and error.code == 403:
                return
            raise
        assert not denied, f"expected HTTP 403 for {endpoint} origin={write_origin!r} sql={sql}"
        return result.get("rows", [])

    def read(self, key):
        assert key.startswith(("raw/", "curated/")) and ".." not in key.split("/")
        if self.prod:
            data = self.dc("run", "--rm", "--no-deps", "bucket",
                           "python", "/s3.py", "cat", "http://s3:9000", "lakehouse", key)
        else:
            data = self.dc("exec", "-T", "goose", "cat", "/warehouse/" + key)
        return json.loads(data)

    def metadata(self, name):
        catalog, ns, table = name.split(".")
        pointer = self.read(f"{catalog}/_catalog/tables/{ns}/{table}.json")
        uri = pointer["metadata_location"]
        if self.prod:
            assert uri.startswith("s3://lakehouse/")
            return self.read(uri.removeprefix("s3://lakehouse/"))
        path = unquote(uri.removeprefix("file://"))
        assert path.startswith("/warehouse/")
        return self.read(path.removeprefix("/warehouse/"))

    def snapshot(self, *modes):
        meta = self.metadata(FLOW)
        snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
        summary = snap["summary"]
        assert summary["gooseflow.refresh_mode"] in modes, summary
        assert RAW in summary["gooseflow.upstream_watermarks"]
        return snap["snapshot-id"]

    def tick(self, endpoint="http://goose:8080", check=True):
        self.dc("run", "--rm", "--no-deps", "gooseflow", "up", MODEL, "--watch", "--once",
                "--force", "-w", WORKSPACE, "--endpoint", endpoint, "--token-env", "GOOSE_TOKEN",
                check=check)

    def fault(self, *args):
        return self.dc("exec", "-T", "fault", *args)

    def exact(self, count, total):
        assert self.query(f"SELECT COUNT(*),COUNT(DISTINCT order_id),SUM(amount_cents) FROM {FLOW}") == [
            [count, count, total]]
        assert self.query(f"SELECT SUM(paid_orders),SUM(revenue_cents) FROM {VIEW}") == [[count, total]]

    def run(self):
        self.dc("up", "-d", "--no-build", "fault", "gooseflow", "views")
        self.base_url = "http://" + self.dc("port", "goose", "8080")
        wait(lambda: self.query(REPORT) == EXPECTED)
        for table in (RAW, "raw.public.customers", FLOW, "curated.default.regional_revenue"):
            self.metadata(table)
        assert self.read("curated/_catalog/views/default/regional_revenue_view.json")
        self.exact(5, 109400)
        old = self.metadata(RAW)
        self.pg("ALTER TABLE orders ADD COLUMN discount_cents BIGINT DEFAULT 0; "
                "INSERT INTO orders VALUES (2000,1,'paid',100,11)")
        wait(lambda: self.query(f"SELECT order_id,amount_cents,discount_cents FROM {RAW} "
                                "WHERE order_id=2000") == [[2000, 100, 11]])
        self.pg("ALTER TABLE orders ALTER COLUMN amount_cents TYPE BIGINT; "
                "INSERT INTO orders VALUES (2001,1,'paid',3000000000,71)")
        expected = [[2001, 3000000000, 71]]
        wait(lambda: self.query(f"SELECT order_id,amount_cents,discount_cents FROM {FLOW} "
                                "WHERE order_id=2001") == expected)
        wait(lambda: self.query(f"SELECT SUM(revenue_cents) FROM {VIEW}") == [[3000109500]])
        current = self.metadata(RAW)
        schema = next(s for s in current["schemas"] if s["schema-id"] == current["current-schema-id"])
        fields = {f["name"]: f for f in schema["fields"]}
        assert fields["discount_cents"]["id"] > old["last-column-id"]
        assert fields["amount_cents"]["type"] == "long"
        self.dc("stop", "gooseflow")
        base = self.snapshot("full")
        for table in (RAW, FLOW):
            self.query(f"INSERT INTO {table} SELECT * FROM {table} WHERE order_id=1001", True)
            self.query(f"DROP TABLE {table}", True)
        for endpoint in ("/api/v1/query", "/api/v1/jobs"):
            for spoofed_origin in ({"managed": "gooseflow"}, "override"):
                self.query("SELECT 1", denied=True, write_origin=spoofed_origin, endpoint=endpoint)
                self.query(
                    f"INSERT INTO {FLOW} SELECT * FROM {FLOW} WHERE order_id=1001",
                    denied=True,
                    write_origin=spoofed_origin,
                    endpoint=endpoint,
                )
                self.query(
                    f"DROP TABLE {FLOW}",
                    denied=True,
                    write_origin=spoofed_origin,
                    endpoint=endpoint,
                )
        if self.prod:
            self.query("COPY (SELECT 1 AS n) TO 's3a://lakehouse/raw/probe.parquet'", True)
        self.pg("INSERT INTO orders VALUES (2002,2,'paid',101,5)")
        wait(lambda: self.query(f"SELECT COUNT(*) FROM {RAW} WHERE order_id=2002") == [[1]])
        self.fault("touch", "/race")
        proxy = "http://fault:8090"
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(self.tick, proxy) for _ in range(2)]
        assert any(job.exception() is None for job in jobs)
        sql = self.fault("cat", "/race-ok")
        assert (
            (sql.startswith("INSERT INTO ") or sql.startswith("CREATE OR REPLACE TABLE "))
            and f"'expected_snapshot_id' = '{base}'" in sql
            and "'summary.gooseflow.refresh_mode' = 'incremental" in sql
        ), f"base={base} sql={sql!r}"
        self.fault("rm", "/race")
        self.exact(8, 3000109601)
        after = self.snapshot("incremental", "incremental_snapshot_diff")
        assert after != base
        self.pg("INSERT INTO orders VALUES (2003,3,'paid',202,6)")
        wait(lambda: self.query(f"SELECT COUNT(*) FROM {RAW} WHERE order_id=2003") == [[1]])
        self.fault("touch", "/lose")
        self.tick(proxy, check=False)
        self.fault("test", "-f", "/lost")
        self.tick()
        self.exact(9, 3000109803)
        recovered = self.snapshot("incremental", "incremental_snapshot_diff")
        assert recovered != after
        self.tick()
        assert self.snapshot("incremental", "incremental_snapshot_diff") == recovered
        self.exact(9, 3000109803)
        return self.query(REPORT)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("Run without PYTHONOPTIMIZE")
    spec = tomllib.loads(Path("Goosefile.toml").read_text())
    assert spec["catalogs"]["raw"]["read_only"] and not spec["catalogs"]["curated"]["read_only"]
    assert tomllib.loads(Path("postberg/postberg.toml").read_text())["destination"]["workspace"] == WORKSPACE
    validate_goose_config()
    results = []
    for prod in (False, True):
        stack = Stack(prod, dry_run=args.dry_run)
        try:
            validate_compose_config(stack)
            if args.dry_run:
                continue
            try:
                results.append(stack.run())
            finally:
                stack.dc("down", "-v", "--remove-orphans")
        finally:
            stack.cleanup()
    if args.dry_run:
        print("Both Compose configurations and TOML bindings passed. No containers started.")
    else:
        assert results[0] == results[1]
        print("Local and S3 checks passed", results[0])


if __name__ == "__main__":
    main()
