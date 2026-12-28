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

"""Run from any directory. Each backend gets an isolated Compose project."""
import argparse
import concurrent.futures
import hashlib
import json
import os
import re
import secrets
import subprocess
import tempfile
import time
import tomllib
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parent.parent
FLOW = "curated.default.clean_orders"
REVENUE = "curated.default.regional_revenue"
VIEW = "curated.default.regional_revenue_view"
RAW = "raw.public.orders"
CUSTOMERS = "raw.public.customers"
MODEL = "/etc/gooseflow/models.sql"
WORKSPACE = "/etc/goose/Goosefile.toml"
DEFAULT_FLOW_TOKEN = "goose-lakehouse-flow-token"
DEFAULT_CLIENT_TOKEN = "goose-lakehouse-client-token"
HEALTH_WATERMARK_KEYS = (
    "goose.small_data_files",
    "goose.puffin_dv_files",
    "goose.delete_row_ratio",
    "goose.unclustered_bytes",
)
RATIO_RE = re.compile(r"^[01]\.\d{6}$")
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
    cfg = tomllib.loads((ROOT / "goose.toml").read_text())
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


def validate_models_sql():
    assert not (ROOT / "gooseflow" / "views.sql").exists(), "views.sql must be folded into models.sql"
    models = (ROOT / "gooseflow" / "models.sql").read_text()
    assert f"CREATE FLOW TABLE {FLOW}" in models, models
    assert f"CREATE FLOW TABLE {REVENUE}" in models, models
    assert f"CREATE VIEW {VIEW}" in models, models
    assert f"FROM {RAW} WHERE status = 'paid'" in models, models
    assert f"FROM {REVENUE}" in models, models


def validate_compose_config(stack):
    rendered = json.loads(stack.dc("config", "--format", "json"))
    services = rendered["services"]
    assert "views" not in services, "redundant views service must be removed"

    goose = services["goose"]
    assert "GOOSE_TOKEN" not in goose.get("environment", {}), goose
    cmd = goose.get("command", [])
    assert "--config" in cmd and "/etc/goose/goose.toml" in cmd, goose

    expected_flow = stack.env.get("GOOSE_FLOW_TOKEN", DEFAULT_FLOW_TOKEN)
    gf = services["gooseflow"]
    env = gf["environment"]
    assert env.get("GOOSE_CONNECT") == "http://goose:8080", env
    assert "GOOSE_ENDPOINT" not in env, env
    assert env.get("GOOSE_TOKEN") == expected_flow, env

    gf_cmd = gf.get("command", [])
    assert MODEL in gf_cmd, gf_cmd
    assert "--tenant" in gf_cmd and "gooseflow" in gf_cmd, gf_cmd
    assert "--metrics-addr" in gf_cmd and "0.0.0.0:9108" in gf_cmd, gf_cmd

    hc = gf.get("healthcheck", {})
    hc_text = " ".join(hc.get("test", []))
    assert "/readyz" in hc_text and "9108" in hc_text, hc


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
                dir=ROOT,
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
        return subprocess.run(self.prefix + list(args), cwd=ROOT, env=self.env,
                              stdout=subprocess.PIPE, text=True, check=check,
                              timeout=240).stdout.strip()

    def pg(self, sql):
        return self.dc("exec", "-T", "postgres", "psql", "-XAt", "-U", "postgres",
                       "-d", "shop", "-v", "ON_ERROR_STOP=1", "-c", sql)

    def http_get(self, url, headers=None):
        req = urllib.request.Request(url, headers=headers or {}, method="GET")
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.read().decode("utf-8")

    def api_get(self, path, token):
        status, body = self.http_get(
            self.base_url + path,
            headers={"Authorization": "Bearer " + token},
        )
        assert status == 200, (path, status, body)
        return json.loads(body)

    def query(self, sql, denied=False, write_origin=None, endpoint="/api/v1/query"):
        payload = {"sql": sql}
        if endpoint != "/api/v1/query":
            payload["wait_ms"] = 30000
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

    def current_summary(self, name):
        meta = self.metadata(name)
        snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
        return snap["snapshot-id"], snap["summary"]

    def check_health_watermarks(self, name):
        _, summary = self.current_summary(name)
        for key in HEALTH_WATERMARK_KEYS:
            assert key in summary, (name, key, summary)
        for int_key in ("goose.small_data_files", "goose.puffin_dv_files", "goose.unclustered_bytes"):
            assert int(summary[int_key]) >= 0, (name, int_key, summary[int_key])
        assert RATIO_RE.match(summary["goose.delete_row_ratio"]), (name, summary["goose.delete_row_ratio"])

    def check_gooseflow_observability(self):
        status, body = self.http_get(self.gooseflow_metrics_url + "/healthz")
        assert status == 200 and body.strip() == "ok", (status, body)
        status, body = self.http_get(self.gooseflow_metrics_url + "/readyz")
        assert status == 200 and body.strip() == "ready", (status, body)
        status, metrics = self.http_get(self.gooseflow_metrics_url + "/metrics")
        assert status == 200, (status, metrics)
        for expected in (
            "gooseflow_ticks_total",
            f'gooseflow_model_refresh_total{{model="{FLOW}"',
            f'gooseflow_model_refresh_total{{model="{REVENUE}"',
            f'gooseflow_model_refresh_lag_ms{{model="{FLOW}"}}',
            f'gooseflow_model_error_total{{model="{FLOW}"}} 0',
            f'gooseflow_model_error_total{{model="{REVENUE}"}} 0',
        ):
            assert expected in metrics, (expected, metrics)

    def check_postberg_observability(self):
        status, body = self.http_get(self.postberg_metrics_url + "/readyz")
        assert status == 200, (status, body)
        status, metrics = self.http_get(self.postberg_metrics_url + "/metrics")
        assert status == 200, (status, metrics)
        assert "postberg_gc_runs_total" in metrics, metrics
        assert "postberg_gc_errors_total 0" in metrics, metrics

    def check_job_write_origin(self):
        flow_jobs = self.api_get("/api/v1/jobs?limit=100", self.env["GOOSE_FLOW_TOKEN"])["jobs"]
        assert flow_jobs, "expected managed gooseflow jobs on GET /api/v1/jobs"
        for job in flow_jobs:
            assert job["owner_subject"] == "gooseflow", job
            assert job["write_origin"] == {"managed": "gooseflow"}, job
        succeeded_sql = [job["sql"].lower() for job in flow_jobs if job["state"] == "SUCCEEDED"]
        for needle in ("clean_orders", "regional_revenue", "regional_revenue_view"):
            assert any(needle in sql for sql in succeeded_sql), (needle, succeeded_sql)

        client_jobs = self.api_get("/api/v1/jobs?limit=100", self.env["GOOSE_CLIENT_TOKEN"])["jobs"]
        assert client_jobs, "expected ad-hoc lakehouse-client jobs on GET /api/v1/jobs"
        for job in client_jobs:
            assert job["owner_subject"] == "lakehouse-client", job
            assert job["write_origin"] == "adhoc", job

    def snapshot(self, *modes):
        snap_id, summary = self.current_summary(FLOW)
        assert summary["gooseflow.refresh_mode"] in modes, summary
        assert RAW in summary["gooseflow.upstream_watermarks"]
        return snap_id

    def tick(self, endpoint="http://goose:8080", check=True):
        self.dc("run", "--rm", "--no-deps", "gooseflow", "up", MODEL, "--watch", "--once",
                "--force", "-w", WORKSPACE, "--connect", endpoint, "--tenant", "gooseflow",
                "--token-env", "GOOSE_TOKEN", check=check)

    def fault(self, *args):
        return self.dc("exec", "-T", "fault", *args)

    def exact(self, count, total):
        assert self.query(f"SELECT COUNT(*),COUNT(DISTINCT order_id),SUM(amount_cents) FROM {FLOW}") == [
            [count, count, total]]
        assert self.query(f"SELECT SUM(paid_orders),SUM(revenue_cents) FROM {VIEW}") == [[count, total]]

    def run(self):
        self.dc("up", "-d", "--no-build", "fault", "gooseflow")
        self.base_url = "http://" + self.dc("port", "goose", "8080")
        self.gooseflow_metrics_url = "http://" + self.dc("port", "gooseflow", "9108")
        self.postberg_metrics_url = "http://" + self.dc("port", "postberg", "9108")
        wait(lambda: self.query(REPORT) == EXPECTED)
        self.check_gooseflow_observability()
        self.check_postberg_observability()
        for table in (RAW, CUSTOMERS, FLOW, REVENUE):
            self.check_health_watermarks(table)
        assert self.read("curated/_catalog/views/default/regional_revenue_view.json")
        self.check_job_write_origin()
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
            and (
                f"'expected_version' = '{base}'" in sql
                or f"'expected_snapshot_id' = '{base}'" in sql
            )
            and (
                "'commit.gooseflow.refresh_mode' = 'incremental" in sql
                or "'summary.gooseflow.refresh_mode' = 'incremental" in sql
            )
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
    spec = tomllib.loads((ROOT / "Goosefile.toml").read_text())
    assert spec["defaults"]["catalog"] == "curated", spec
    assert spec["catalogs"]["raw"]["read_only"] and not spec["catalogs"]["curated"]["read_only"]
    pb_cfg = tomllib.loads((ROOT / "postberg" / "postberg.toml").read_text())
    assert pb_cfg["destination"]["workspace"] == WORKSPACE
    retention = pb_cfg["destination"].get("retention", {})
    assert retention.get("retention_owner") == "postberg" and retention.get("list_delete_granted") is True, pb_cfg
    assert pb_cfg["scratch"]["metrics_addr"]
    validate_models_sql()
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
