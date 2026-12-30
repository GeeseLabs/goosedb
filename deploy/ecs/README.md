# AWS ECS Fargate Reference Deployment

Reference JSON and TOML manifests for running a GooseDB coordinator and stateless worker pool on AWS ECS Fargate using the published multi-architecture GHCR image (`ghcr.io/geeselabs/goosedb:<tag>`).

## Included Files

- `coordinator-task-definition.json`: 2 vCPU / 4 GiB Fargate task running `goose serve` with JSON logs (`--log-format json`), 30 GiB ephemeral `/scratch`, `/readyz` health check, and graceful shutdown (`--drain-timeout 30s` / `stopTimeout: 45`).
- `worker-task-definition.json`: 4 vCPU / 16 GiB Fargate task running `goose worker` with JSON logs, 50 GiB ephemeral `/scratch`, direct-TCP RPC on port `9001`, and aligned drain timeout (`--drain-timeout 30s` / `stopTimeout: 45`).
- `Goosefile.toml`: Reference workspace using the ECS Task Role (`type = "aws_chain"`) without static AWS access keys, marking `[auth.aws_state]` with `internal = true` so coordinator state credentials stay inaccessible to client queries.

## Prerequisites

1. **Pin the image tag**: Substitute `${GOOSE_VERSION}` in `ghcr.io/geeselabs/goosedb:${GOOSE_VERSION}` across both task definitions with your target published release tag (for example `v1.0.0-rc1`). Both `ARM64` (Graviton) and `X86_64` are supported.
2. **IAM roles**:
   - **Task Execution Role** (`executionRoleArn`): `AmazonECSTaskExecutionRolePolicy` plus `secretsmanager:GetSecretValue` on `goose/client-token` and `goose/cluster-token`, and `ssm:GetParameters` on `/goose/Goosefile.toml`.
   - **Task Role** (`taskRoleArn`): S3/Glue/object-store permissions needed by your `Goosefile.toml` buckets. Because `Goosefile.toml` uses `type = "aws_chain"`, GooseDB authenticates directly through the ECS task credentials chain with no static `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
3. **Secrets & Workspace**:

   ```sh
   aws secretsmanager create-secret --name goose/client-token --secret-string "$(openssl rand -hex 32)"
   aws secretsmanager create-secret --name goose/cluster-token --secret-string "$(openssl rand -hex 32)"
   aws ssm put-parameter \
     --name /goose/Goosefile.toml \
     --type String \
     --overwrite \
     --value file://deploy/ecs/Goosefile.toml
   ```

   Only the coordinator receives `goose/client-token`; workers receive only `goose/cluster-token`. The container entrypoint writes tokens into `/scratch/.run` (`umask 077`) and unsets the environment variables before `exec /usr/local/bin/goose`.
4. **CloudWatch Logs & Service Discovery**: Create log groups `/ecs/goose-coordinator` and `/ecs/goose-worker`, and register the coordinator ECS service with AWS Cloud Map (for example `goose-coordinator.goose.local`) or ECS Service Connect so workers resolve `GOOSE_COORDINATOR_URL`.

## Networking: Direct TCP vs Outbound Tunnel

- **Direct callbacks** require `GOOSE_ADVERTISE_HOST` to resolve to the active coordinator task's private IP. Use its Cloud Map A record (the example uses `goose-coordinator.goose.local`) or the task IP, without a scheme or port. Allow TCP `1024–65535` from the worker security group to the coordinator security group for scan credits and work leases. An HTTP load balancer cannot route these callbacks.
- **Direct TCP (default, lowest shuffle latency)**: Keep `--direct-bind 0.0.0.0:9001` and `portMappings` (`9001/tcp`) on the worker task definition. Allow TCP `8080` from the worker security group (and your internal ALB) to the coordinator security group, and allow TCP `9001` between the coordinator and worker security groups (including worker-to-worker self-ingress for direct shuffle). Worker IDs default to the unique per-task hostname.
- **Outbound Tunnel (no inbound worker ports)**: When workers cannot accept inbound TCP `9001` connections (for example across restricted VPCs or subnets):
  1. In `worker-task-definition.json`, replace `"--direct-bind", "0.0.0.0:9001"` with `"--transport", "tunnel"` and remove the `9001` `portMappings` entry.
  2. In `coordinator-task-definition.json`, add `"--shuffle-mode", "object_store"` (or keep default `auto`) and `"--shuffle-uri", "s3://your-lakehouse-bucket/goose-shuffle"`, with an `[auth.*]` `type = "aws_chain"` entry covering that prefix in `Goosefile.toml`.

## Ephemeral Scratch & Graceful Drain

- **Scratch storage**: Fargate mounts an encrypted ephemeral volume (`ephemeralStorage.sizeInGiB`: 30 GiB on coordinator, 50 GiB on workers; Fargate supports 21–200 GiB) at `/scratch` while keeping `readonlyRootFilesystem: true`. Because Fargate 1.4 mounts empty task volumes owned by `root:root`, both task definitions include an `init-scratch` init container (`essential: false`) that sets `/scratch` ownership to `10001:10001` (`0700`) before the non-root `goose` container starts. Increase `sizeInGiB` for spill-heavy or large L2 cache workloads.
- **Drain alignment**: Both task definitions set `--drain-timeout 30s` and ECS `stopTimeout: 45` (15 seconds of headroom before `SIGKILL`; Fargate allows up to `120` seconds). If you raise `--drain-timeout` (for example to `90s`), raise `stopTimeout` to at least `--drain-timeout + 15s` (for example `105`).
- **State lease (`--state-uri`)**: If you enable `"--job-store-tier", "object-store"` and `"--state-uri", "s3://your-lakehouse-bucket/goose-state"` on the coordinator, configure the coordinator ECS service with `deploymentConfiguration.maximumPercent = 100` and `minimumHealthyPercent = 0` so a replacement task never starts and preempts the state lease while the old coordinator is still draining.

## Register & Deploy

Replace account IDs, region, subnet IDs, and security groups before running:

```sh
export GOOSE_VERSION=v1.0.0-rc1
aws ecs register-task-definition --cli-input-json "$(envsubst '${GOOSE_VERSION}' < deploy/ecs/coordinator-task-definition.json)"
aws ecs register-task-definition --cli-input-json "$(envsubst '${GOOSE_VERSION}' < deploy/ecs/worker-task-definition.json)"

# Coordinator service (1 task; use maximumPercent=100,minimumHealthyPercent=0 when --state-uri is enabled)
aws ecs create-service \
  --cluster goose \
  --service-name goose-coordinator \
  --task-definition goose-coordinator \
  --desired-count 1 \
  --launch-type FARGATE \
  --deployment-configuration maximumPercent=100,minimumHealthyPercent=0 \
  --network-configuration "awsvpcConfiguration={subnets=[subnet-aaa,subnet-bbb],securityGroups=[sg-coordinator],assignPublicIp=DISABLED}"

# Stateless worker pool (scale desired-count up or down as needed)
aws ecs create-service \
  --cluster goose \
  --service-name goose-worker \
  --task-definition goose-worker \
  --desired-count 2 \
  --launch-type FARGATE \
  --network-configuration "awsvpcConfiguration={subnets=[subnet-aaa,subnet-bbb],securityGroups=[sg-worker],assignPublicIp=DISABLED}"
```
