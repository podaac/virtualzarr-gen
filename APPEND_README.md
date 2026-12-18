# Granule Append Architecture

## Overview

Append new granules to existing Icechunk v2 virtual Zarr stores on S3, driven by an SQS FIFO queue. Supports 100+ collections concurrently while ensuring only one writer per collection at a time.

## Architecture

```
Cumulus Ingest
      │
      ▼
  CNM-R SNS Topic
      │
      ▼
  cnm-inbox (standard SQS, DLQ + alarm)
      │
      ▼
  Transform Lambda (cnm_transform_lambda)
  ├── Filters: SUCCESS status only, collection allowlist
  ├── Extracts data file URIs (skips .md5, .cmr.json)
  ├── Converts HTTPS → S3 URIs
  └── Sends formatted message to SQS FIFO
      │
      ▼
  SQS FIFO Queue
  (MessageGroupId = collection short_name)
      │
      ▼
  Append Lambda (append_lambda_handler)
  ├── Parallel across collections
  ├── Sequential within a collection
  └── Batch size up to 10 messages
      │
      ▼
  Icechunk Stores on S3 (S3 + HTTPS store per collection)
```

See [docs/APPEND_ARCHITECTURE.md](docs/APPEND_ARCHITECTURE.md) for the full
design (write planner, reprocessing, failure handling).

## How It Works

### Single FIFO Queue, Partitioned by Collection

All collections share one SQS FIFO queue. Each message uses the collection short name as the `MessageGroupId`. This gives us:

- **Parallel across collections** — messages for different collections dispatch to separate Lambda invocations concurrently
- **Sequential within a collection** — messages for the same collection are delivered in order, one batch at a time, preventing concurrent writes to the same Icechunk store

### Batching

SQS batches messages before triggering Lambda using two settings:

| Setting | Value | Description |
|---------|-------|-------------|
| `BatchSize` | 10 | Max messages per Lambda invocation |

FIFO queues do not support batching windows. Messages are delivered immediately as they arrive (up to batch size). If 50 granules arrive for MUR25, they process as 5 sequential batches of 10.

### CNM-R Input Format (from Cumulus via SNS)

The transform Lambda receives CNM-R messages like this and extracts the data file URIs:

```json
{
  "collection": "MUR25-JPL-L4-GLOB-v04.2",
  "response": {"status": "SUCCESS"},
  "product": {
    "files": [
      {"type": "data", "uri": "s3://podaac-ops-cumulus-protected/MUR25.../file.nc"},
      {"type": "metadata", "uri": "...file.nc.md5"}
    ]
  }
}
```

It filters for `status == "SUCCESS"`, keeps only `type == "data"` files, converts HTTPS URIs to S3, and forwards to the SQS FIFO queue.

### SQS Message Format (internal)

```json
{
  "collection": "MUR25-JPL-L4-GLOB-v04.2",
  "granules": [
    "s3://podaac-ops-cumulus-protected/MUR25-JPL-L4-GLOB-v04.2/file1.nc",
    "s3://podaac-ops-cumulus-protected/MUR25-JPL-L4-GLOB-v04.2/file2.nc"
  ]
}
```

The `MessageGroupId` must be set to the `collection` value. The queue has
`content_based_deduplication = true`, so a `MessageDeduplicationId` is derived
from the message body automatically (dedup window is 5 minutes) — the transform
Lambda does not set one explicitly. Idempotency against re-delivery beyond the
dedup window is still enforced downstream by the append handler (a granule whose
concat-dim value is already in the store is rewritten in place, never duplicated).

### Lambda Processing

Each Lambda invocation:

1. Loads Earthdata credentials from SSM and logs in
2. Receives a batch of SQS messages (up to 10). A single FIFO poll can contain
   messages from **more than one** collection, so the handler **groups records
   by collection** and processes each group.
3. For each collection, drops repeated URLs and (for versioned collections such
   as SWOT) keeps only the newest version of each granule, ignoring any older
   than the stored version
4. Builds a virtual dataset with `virtualizarr`
5. For **each** of the S3 store and the HTTPS store:
   1. Retires any step whose granule was re-delivered at a different time
   2. Plans the write against the store's current axis: **append** (after the
      end), **insert** (before the end or into a gap, sorted, metadata only), or
      **in-place** overwrite (already present). The store never holds duplicate
      coordinates and stays sorted.
   3. Updates the derived per-step coordinates (such
      as SWOT `orbit`/`cycle`/`ppass`/`filename`)
   4. Commits with a message like `append 3 new, 0 in-place granule(s) at <ts>`
      and logs the verified shape. If there is nothing to write, no commit is made.

**Failures.** If a collection's batch fails, its messages are re-run one at a
time so a single bad granule cannot block good ones. Errors that can never
succeed on retry (`ValueError`: duplicate coordinates, a chunk grid that cannot
be shifted, a malformed message) go straight to the DLQ. Anything else is
retried after 30 s and reaches the DLQ after 3 receives. Only failed messages
are reported in `batchItemFailures`. Retries are safe because writes are
idempotent, including when the S3 store committed but the HTTPS store did not.

**Earthdata credentials**: the Lambda reads `SSM_EDL_USERNAME`/`SSM_EDL_PASSWORD`
(or `SSM_EDL_TOKEN`), each holding the *name* of an SSM parameter, resolves them
at runtime, and injects `EARTHDATA_*` into the environment, the same convention
as the ECS `wrapper.sh`. If SSM is unavailable it falls back to `EARTHDATA_*`
set directly on the Lambda.

## Example Flow

```
100 collections, each receiving granules throughout the day:

  MUR25 (50 granules queued)
  ├── Batch 1: 10 granules → Lambda → commit → done
  ├── Batch 2: 10 granules → Lambda → commit → done   (starts after batch 1)
  ├── Batch 3: 10 granules → Lambda → commit → done
  ├── Batch 4: 10 granules → Lambda → commit → done
  └── Batch 5: 10 granules → Lambda → commit → done

  SMAP (20 granules queued)              ← runs concurrently with MUR25
  ├── Batch 1: 10 granules → Lambda → commit → done
  └── Batch 2: 10 granules → Lambda → commit → done

  OSTIA (5 granules queued)              ← runs concurrently with both
  └── Batch 1: 5 granules → Lambda → commit → done
```

## Key Files

| File | Purpose |
|------|---------|
| `terraform/cnm_transform_lambda.py` | Transform Lambda: parses CNM-R, sends formatted messages to the SQS FIFO queue. |
| `terraform/cnm_transform_lambda.tf` | Terraform: owned SNS topic, inbox queue + DLQ, transform Lambda, IAM. |
| `icechunk_pipeline/append_lambda_handler.py` | Append Lambda: SQS event handling, per-collection orchestration, failure handling. |
| `icechunk_pipeline/icechunk_append.py` | Write planner: append / insert / in-place writes and coordinate deletion. |
| `icechunk_pipeline/source_url_coord.py` | Time-to-URL map read from the Icechunk manifest, moved-granule retirement, derived per-step coordinates. |
| `podaac/collection_config.py` | Per-collection settings, store paths, granule identity and coordinate specs. |
| `terraform/append_lambda.tf` | Terraform: SQS FIFO queue, DLQ, container Lambda, IAM, event source mapping. |
| `tests/` | Offline unit tests (`pytest`). |

Maintenance and operator scripts (append/compact/audit/delete CLIs, e2e tests,
DLQ redrive) are not part of the deployed code; they are kept in the git-ignored
`archive/` folder.

## Docker images

Both images are built on the AWS-provided Python base (`public.ecr.aws/lambda/python:3.12`, Amazon Linux 2023) and run `dnf upgrade` at build time. AWS patches the packages in this base, so a scan reports no open vulnerabilities, where Debian-based Python images leave many unpatched. `pip` is removed from the final images.

```bash
# Generation (ECS): wrapper.sh -> generate-vds-icechunk
docker build --platform linux/amd64 -f Dockerfile.ecs-al2023 -t virtualzarr-gen:ecs .

# Append handler (Lambda)
docker build --platform linux/amd64 --provenance=false --sbom=false -f Dockerfile.lambda -t virtualzarr-gen:lambda .
```

The Lambda image uses the base image's built-in runtime client (no `awslambdaric` install) and sets the handler to `icechunk_pipeline.append_lambda_handler.handler`. The ECS image replaces the Lambda entrypoint with `wrapper.sh`. The original Debian-based `Dockerfile` is kept as a fallback; it is no longer used by CI or Terraform.

## Collection Configuration

Settings live in `podaac/collection_config.py` (`COLLECTION_CONFIG`, merged over `DEFAULT_CONFIG`). Each collection can specify:

- `concat_dim`: dimension to append along (default: `time`)
- `data_vars`: xarray data_vars strategy (`minimal` or explicit list)
- `coords`: xarray coords strategy (`minimal` or `all`)
- `preprocess`: optional preprocessing function (e.g. expanding time dims, extracting time from the filename, SWOT L2 granule handling)
- parser options, via `virtual_open_kwargs` (parser, loadable variables, attribute combining), shared with generation
- `granule_coords`: optional per-step coordinates derived from each source URL (SWOT L2: `orbit`, `cycle`, `ppass`, `filename`)
- `granule_identity`: optional rule for which files are versions of the same granule (SWOT L2: cycle and pass; the highest product counter wins)

## Constraints

- **Lambda timeout**: 15 minutes max. If appending 10 granules exceeds this, reduce `BatchSize` or switch to ECS. When under 150 s remain during per-message retries, the handler stops and leaves the rest for redelivery.
- **Icechunk single-writer**: Only one writer per branch per store at a time. The FIFO MessageGroupId enforces this.
- **Out-of-order granules** are inserted in sorted position, which requires a chunk size of 1 along the concat dimension. Stores written differently raise an error and the message is dead-lettered.
- **The store must already exist**: generation is a separate ECS pipeline.
- **FIFO throughput**: 300 messages/sec per MessageGroupId, 3000 messages/sec per queue with high throughput mode. More than sufficient for granule ingestion rates.

## Infrastructure (Terraform)

### CNM Transform (`terraform/cnm_transform_lambda.tf`)

| Resource | Description |
|----------|-------------|
| SNS topic | `...-cnm-response`, owned by this stack; publisher and subscriber principals come from SSM |
| Inbox queue + DLQ | Standard SQS queue between SNS and the Lambda, so a failed transform is retried and then dead-lettered (3 receives); CloudWatch alarm on the DLQ |
| External topic | Optional subscription to another CNM-R topic (`ssm_external_cnm_topic_arn_name`) |
| Lambda function | `service-virtualzarr-gen-{stage}-cnm-transform` — zip-based, Python 3.12, 60s timeout, batch size 10 with `ReportBatchItemFailures` |
| IAM role | Inbox consume + append-queue send permissions |

### Append Pipeline (`terraform/append_lambda.tf`)

| Resource | Description |
|----------|-------------|
| SQS FIFO queue | `service-virtualzarr-gen-{stage}-append-granule.fifo` — main queue |
| SQS DLQ | `service-virtualzarr-gen-{stage}-append-granule-dlq.fifo` — messages that failed 3 times, plus messages dead-lettered at once for permanent errors |
| CloudWatch alarm | `service-virtualzarr-gen-{stage}-append-granule-dlq-not-empty` — fires when the DLQ is non-empty (a poison granule can otherwise stall a collection's FIFO group) |
| ECR repository | Hosts the append Lambda container image |
| Lambda function | `service-virtualzarr-gen-{stage}-append-granule` — container-based, 15 min timeout, 3 GB memory, VPC-attached |
| Event source mapping | SQS → Lambda, batch size 10, `ReportBatchItemFailures`, max concurrency from `append_lambda_max_concurrency` |
| IAM role | S3 read/write, SQS consume + change visibility, send to the DLQ, CloudWatch logs, SSM parameter access |

### Terraform Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `append_lambda_max_concurrency` | 10 | Max concurrent append Lambda invocations (increase for more collections) |
| `cnm_publisher_principal_arns` | account root | IAM ARNs allowed to publish to the owned CNM-R topic. |
| `ssm_cnm_publisher_principals_name` / `ssm_cnm_subscriber_principals_name` | `""` | SSM parameters holding publisher / subscriber principal ARNs. |
| `ssm_external_cnm_topic_arn_name` | `""` | SSM parameter holding an external CNM-R topic ARN to subscribe the inbox queue to. |
| `cnm_collection_allowlist` | `""` | Comma-separated collection short names to process. Empty = all. |
| `ssm_edl_username_name` | `""` | Name of the SSM parameter holding the Earthdata username. |
| `ssm_edl_password_name` | `""` | Name of the SSM parameter holding the Earthdata password. |
| `ssm_edl_token_name` | `""` | Name of the SSM parameter holding an Earthdata token (takes precedence if set). |

### Deploying the Lambda Image

```bash
# Build the Lambda image
docker build --platform linux/amd64 --provenance=false --sbom=false -f Dockerfile.lambda -t append-lambda:latest .

# Tag and push to ECR
aws ecr get-login-password --region us-west-2 | docker login --username AWS --password-stdin <account>.dkr.ecr.us-west-2.amazonaws.com
docker tag append-lambda:latest <ecr-repo-url>:<version>
docker push <ecr-repo-url>:<version>

# Deploy with Terraform
cd terraform
terraform apply -var-file=tfvars/sit.tfvars
```

### Sending a Test Message

```bash
aws sqs send-message \
  --queue-url <queue-url> \
  --message-body '{"collection":"MUR25-JPL-L4-GLOB-v04.2","granules":["s3://podaac-ops-cumulus-protected/MUR25-JPL-L4-GLOB-v04.2/20020601090000-JPL-L4_GHRSST-SSTfnd-MUR25-GLOB-v02.0-fv04.2.nc"]}' \
  --message-group-id "MUR25-JPL-L4-GLOB-v04.2"
```
