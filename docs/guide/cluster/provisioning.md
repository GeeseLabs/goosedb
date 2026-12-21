---
title: Connect a compute provider
description: Open a coordinator on the first remote read, reconnect to retained jobs and scale workers independently.
---

# Connect a compute provider

An embedded client needs a coordinator only when it reads a remote catalog. The coordinator can execute a query itself or request workers. These two decisions have separate interfaces and permissions.

| Operation | Who handles it | Credential |
| --- | --- | --- |
| Start a new remote read | The client's `ComputeProvider.acquire()` finds or starts a coordinator. | A query token on the returned session |
| Resume a retained job | `attach(coordinator_id)` locates the original instance. It must never start a replacement or replay SQL. | The original job owner's identity |
| Change worker capacity | An operator runs `WorkerController` with a worker provider. | An admin token for the plan and separate infrastructure credentials |

## Run a local Flock

A [Flock](../../architecture/compute-control-plane.md) is a shared, managed compute pool. Pool operations (starting, sizing, scaling workers, and idle shutdown) are separated from user sessions: any Goose CLI or Python client can join a Flock, run queries or inspect retained jobs, and leave while the pool manages its own lifecycle.

For local development or single-host isolation, manage a shared local Flock with `goose flock`:

```sh
cargo build --locked --bin goose
export GOOSE_BIN="$PWD/target/debug/goose"
export PYTHONPATH="$PWD/python/src"
"$GOOSE_BIN" flock profiles

# Operator side: start a shared local Flock with physical limits (or --profile dev)
"$GOOSE_BIN" flock up analytics --threads 2 --memory-limit 2GiB --idle-exit-secs 300s

# User / Agent side: join, detach, preview, query retained results, and leave
ref=$("$GOOSE_BIN" --connect flock://analytics --detach --format json "SELECT x, x * 2 AS d FROM range(0, 20) t(x) ORDER BY x")
"$GOOSE_BIN" job --connect flock://analytics preview 1 --limit 5 --format json
"$GOOSE_BIN" --connect flock://analytics --input prior=1 "SELECT count(*), sum(d) FROM prior"

# Operator side: inspect or stop early
"$GOOSE_BIN" flock status analytics
"$GOOSE_BIN" flock down analytics
```

Operators configure only two things on a Flock: **physical resource ceiling** (`--threads`, `--memory-limit`, or a recommended `--profile` such as `dev`, `small`, `medium`, `large`, plus `--max-workers`) and **elasticity** (`--min-workers == --max-workers` with `--idle-exit-secs 0` for a fixed resident pool, or `--min-workers < --max-workers` / `--idle-exit-secs > 0` for elastic scale-out and idle shutdown). Clients never pass sizing options. The local provider checks the full request (`1 coordinator + max_workers`) against available CPUs and detected host or container memory. Execution limits do not reserve physical resources.

```python
import pygoose
from pygoose import compute

print(compute.profiles())
with pygoose.Flock("analytics", profile="dev") as pool:
    with pygoose.connect(flock=pool) as db:
        job = db.submit("SELECT sum(x) FROM range(0, 34000000) t(x)")
        print(job.preview(limit=5).fetchall())  # [(577999983000000,)]
        print(pool.describe())
        ref = job.reference
    # Another Goose joins the same Flock, resumes the job, or explicitly pulls a bounded result locally
    with pygoose.connect(flock="analytics") as db, pygoose.connect() as local:
        resumed = db.resume(**ref)
        resumed.to_local(local, "summary", max_bytes=1 << 20, max_rows=1000)
        print(local.sql("SELECT * FROM summary").fetchone())
print(pool.describe().state)  # Closed
```

Closing a borrowed session leaves the Flock alive. The first query starts a read-only coordinator, which suspends after `idle_secs` (default 60s in Python, 300s in `goose flock up`). A new query can wake compute; `resume` only reads results retained by the original coordinator.

For catalog routing, set the server workspace with `pygoose.flock.LocalProvisioner(workspace="Goosefile")`. Pass it to the Flock as `provider`, then use the group in the embedded connection map below.

## Open a coordinator on demand

In Python, bind a provider to the same connection name used in the client Goosefile. This example opens a connection to an existing service on first use. Set `GOOSE_CONNECT` to its HTTPS URL and `GOOSE_TOKEN_FILE` to a file holding a reader token. The server needs a `prod` catalog with a `region` table, for example `[catalogs.prod]\ntype="sample"\ndataset="tpch"`.

```python
import os
from pathlib import Path
import pygoose
from pygoose.compute import OnDemandCompute

def open_reader():
    path = Path(os.environ["GOOSE_TOKEN_FILE"])
    return pygoose.connect(os.environ["GOOSE_CONNECT"], token=lambda: path.read_text().strip())

with OnDemandCompute(open_reader) as pool:
    endpoint = os.environ["GOOSE_CONNECT"]
    options = dict(
        workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{endpoint}"',
        compute={endpoint: pool},
    )
    with pygoose.connect(**options) as db:
        print(db.sql("SELECT 1").fetchone())  # Local, no credential read
        ref = db.submit("SELECT count(*) FROM prod.region").reference
    with pygoose.connect(**options) as db:
        print(db.resume(endpoint, **ref).result().fetchone())  # (5,) with the sample
```

To run a temporary coordinator, replace `open_reader` with a context manager that starts the process, waits for readiness, yields a query session and stops the process on exit. Concurrent first reads share one startup. Closing an embedded database leaves the provider open. Keep its context alive until you finish reading results.

The provider owns one instance in this process. For discovery across processes, implement the [two provider methods](../../reference/clients/python.md#catalog-placement) against your service. A reference contains only the job and coordinator IDs. It expires when the original coordinator restarts or evicts the result.

Use a [scoped token](./security-and-deployment.md) with `query:read` for fully qualified reads of server catalogs. Workspace overrides such as `use prod` require `workspace:override`. The token callback runs before each HTTP request so you can rotate credentials for the same identity. Keep infrastructure credentials and worker registration secrets out of client sessions.

## Try a local controller

Use Rust 1.98+ and Python 3.10+ with the same checkout. Open three terminals at the repository root. For an automated cold start, warm reuse and drain test, build the CLI and run `python3 scripts/verify-provisioning.py`.

**Terminal one** starts a loopback coordinator. A 4 MiB local scan estimate limit forces the example query to wait for workers.

```sh
cargo build --locked --bin goose
target/debug/goose serve --http 127.0.0.1:8080 --threads 1 \
  --max-workers 2 --idle-ttl-secs 5 --max-local-scan 4MiB
```

**Terminal two** runs the external controller. It polls the default `manual` provisioner every half second and limits itself to two child processes.

```sh
python3 scripts/local_provisioner.py --max-workers 2
```

**Terminal three** runs a query over 34 million generated integers. At the default target of 256 MiB per worker the scan needs two workers. Expect `577999983000000`.

```sh
target/debug/goose sql --connect http://127.0.0.1:8080 \
  "SELECT SUM(x) FROM range(0, 34000000) t(x)"
curl -fsS http://127.0.0.1:8080/api/v1/cluster/autoscaler
```

Watch the process count and healthy count in terminal two. Processes start before workers register. After five idle seconds and release of the leases, the process count should return to zero. Submit the query again to scale out. Stop the controller first and then the coordinator.

This single-host example manages only its own child processes and cleans them up on exit. For an authenticated server, set `GOOSE_TOKEN` and `GOOSE_CLUSTER_TOKEN_FILE` in the controller environment. Only the internal cluster credential goes to the workers.

## Test on local Kubernetes

Run the same query with real worker Pods. The test uses Python 3.10+, `kubectl` and a local cluster with a loopback API server. The manifests request 4 CPUs and 4 GiB per worker, plus 250 millicores and 256 MiB for the coordinator.

From the repository root on OrbStack, build the image and name the local context explicitly. For another local cluster, load the image into its nodes and pass its context. The test disables image pulls.

```sh
docker --context orbstack build -t goose:local .
python3 scripts/verify-k8s-provisioning.py --context orbstack
```

Look for `pool_lease`, then `warm_lease`, then `worker_pods=0` twice. Both workers must complete fragments of both queries. The second cycle reuses the slot names with new Pod UIDs. The test sets the local scan limit to 4 MiB and the idle period to three seconds.

The script generates credentials and forwards the coordinator port to loopback. It needs permission to create a temporary namespace and delete it on exit. The controller runs on your machine and creates individual Pods from the worker template without KEDA.

The controller waits for the coordinator to confirm that a worker has drained, then deletes the Pod with a UID precondition. These Pods skip the Deployment's five-second shutdown delay and keep its termination grace period. A terminating Pod still occupies a slot until Kubernetes removes it.

## Choose an integration

| Backend operation | Integration |
| --- | --- |
| Set a replica count | Use `desired_workers` from the [provisioning plan](../../reference/api/protocols-and-console.md) as the absolute target. Verify that the platform can drain workers before terminating them. |
| Start and stop individual instances | Read `GET /api/v1/cluster/autoscaler`. Run one worker per instance and implement the three operations below. |
| Receive webhooks | Treat a notification as a wake-up and fetch a fresh plan. Keep polling because leases can end or launches can fail without changing the target. |

Use one writer per pool. The plan requires `cluster:admin`. Polling it leaves the idle timer unchanged. Pin requests to the same coordinator. On HTTP 409 or a failed read of either the plan or inventory, skip mutations, retain existing resources and read again after recovery. A coordinator restart changes its ID. Decide explicitly how to recover resources owned by the previous instance.

## Implement an instance adapter

The HTTP contract works with any language. The current checkout includes `pygoose.provisioning`, a standard-library Python implementation. Pass an admin connection, a `WorkerProvider` implementation and a stop event to this example. It caps the pool at eight instances and checks every two seconds.

```python
from pygoose.provisioning import WorkerController

def run_controller(admin, provider, stopping):
    controller = WorkerController(admin, provider, max_workers=8)
    while not stopping.is_set():
        controller.reconcile()
        stopping.wait(2)
```

| Operation | Adapter responsibility |
| --- | --- |
| `inventory(coordinator_id)` | Return only this pool's `Allocation` records. Track each resource from accepted creation to confirmed termination, including pending starts, unregistered workers and asynchronous stops. |
| `ensure_worker(coordinator_id, slot)` | Idempotently fill a slot scoped to the pool and coordinator. Pass a unique `goose worker --id` and a configured `--join` address. Give each replacement a fresh ID. |
| `release_worker(coordinator_id, allocation, generation)` | Verify ownership and immutable resource identity before stopping that incarnation. Treat repeated stops and missing instances as success. |

The controller counts starting resources and registrations once by worker ID. Workers supplied by other operators contribute capacity but stay outside its release authority. Terminating resources still occupy capacity. Only `releasable=true` confirms that a draining registration has no tasks, query leases or maintenance leases.

A production adapter must track accepted requests until the backend lists them, handle failed or stalled boots and recover inventory across restarts. Retry ambiguous requests with the same key. Start each pass with a fresh plan and a complete inventory. See the [Python contract](../../reference/clients/python.md) and [routing decisions](./coordinator-and-workers.md).
