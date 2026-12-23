# Append Pipeline Architecture

How a published granule becomes a step in an Icechunk v2 virtual Zarr store.
Covers the AWS wiring, the per-invocation handler logic, and the correctness
properties the design relies on.

**Audience:** engineers maintaining the append + generation pipeline.

Related code:
- `terraform/cnm_transform_lambda.py` / `.tf`: owned SNS topic, inbox queue, transform Lambda
- `terraform/append_lambda.tf`: SQS FIFO, DLQ, append Lambda, ECR image
- `terraform/locals.tf`, `terraform/tfvars/{sit,uat,ops}.tfvars`: stage settings, including the store bucket
- `terraform/scripts/connect_sit_to_ops.sh`: subscribes the SIT inbox queue to the OPS CNM-R topic
- `icechunk_pipeline/append_lambda_handler.py`: the append Lambda (orchestration, failure handling)
- `icechunk_pipeline/icechunk_append.py`: write planner (append / insert / in-place) and delete
- `icechunk_pipeline/source_url_coord.py`: time → URL map read from the manifest, moved-granule retirement, derived per-step coords
- `podaac/collection_config.py`: defaults and merge logic, store paths, bucket/host and URL helpers, spec lookups
- `podaac/collections/`: per-collection settings (`standard.py`, `smap.py`, `neurost.py`, `swot_l2.py`) and version selection (`versioning.py`)
- `podaac/generate_vds_icechunk.py`: the ECS generation pipeline that creates the stores append writes to
- `tests/`: offline unit tests (`pytest`)

---

## 1. High-level AWS flow

```
  Cumulus (publishes CNM-R)
        │ SNS:Publish
        ▼
  SNS topic (owned)  service-virtualzarr-gen-{stage}-cnm-response
        │  (an external CNM-R topic can also subscribe, see ssm_external_cnm_topic_arn_name)
        ▼
  cnm-inbox  (standard SQS)  ──3 failed receives──▶  cnm-inbox-dlq  + CloudWatch alarm
        │  batch 10, ReportBatchItemFailures
        ▼
  cnm-transform Lambda (zip)
   • drop non-SUCCESS CNM-R
   • collection allowlist filter
   • keep type == "data" files, https://… → s3://…
   • send {collection, granules}, MessageGroupId = collection
        │ sqs.send_message
        ▼
  append-granule.fifo   (content-based dedup, visibility timeout 900 s)
        │ event source mapping: batch 10, ReportBatchItemFailures,
        │ maximum_concurrency = append_lambda_max_concurrency
        ▼
  append Lambda (container image from ECR, 15 min, 3 GB)
   append_lambda_handler.handler           ◀── SSM → EARTHDATA_* credentials
        │                                  ◀── STORE_BUCKET env
        ├── success ──▶ SQS deletes message
        ├── permanent error (ValueError) ──▶ sent straight to append-granule-dlq.fifo
        └── other error ──▶ retried after 30 s; after 3 receives ──▶ DLQ + alarm
        │
        ▼
  Icechunk stores on S3, two per collection
   virtual_collections/{coll}/{coll}.icechunk_v2.s3/
   virtual_collections/{coll}/{coll}.icechunk_v2.https/
```

Tests and manual tools can skip SNS and the transform Lambda by sending
`{collection, granules}` directly to the FIFO queue.

---

## 2. Inside the append Lambda (per invocation)

```
handler(event, context)
  │
  ├─ login_earthdata()                 SSM params (token, or user+password) → env; fallback to EARTHDATA_* env
  │
  ├─ parse records, group by collection        (one poll can carry several MessageGroupIds)
  │     unparseable body → dead-lettered immediately
  │
  └─ for each collection group:
        append_to_collection(collection, granules, store_bucket, auth, store_prefix_override?)
          │
          ├─ dedupe_urls                       same URL twice in a batch → keep first
          ├─ get_collection_config             concat_dim / data_vars / coords / preprocess /
          │                                    parser kwargs / granule_coords / granule_identity
          ├─ [versioned collections] select_granule_versions
          │     keep newest version per granule in the batch; drop any older than the stored version
          ├─ build_vds                         vz.open_virtual_mfdataset(decode_times=False), EDL credentials
          ├─ url_map_from_vds                  {encoded concat value → source URL}, from the VDS manifest
          │
          ├─ _append_to_store  (S3 store,    s3:// URLs)
          └─ _append_to_store  (HTTPS store, URLs rewritten with s3_to_http_url)

_append_to_store:
   open_repo → writable_session("main")
   1. retire_moved_urls      same granule re-delivered at a different time → delete the old step
   2. read_store_coordinate  existing concat values (decode_times=False)
   3. build_write_plan       classify incoming values: present / new tail / new in the middle
   4. apply_write_plan       in-place write, append, or insert (see §3)
   5. reconcile_granule_coords   derived per-step coords (SWOT orbit/cycle/ppass/filename)
   6. session.commit("<mode> N new, M in-place[, K moved] granule(s) at <ts>")
   7. open a read-only session and log the verified shape
   (nothing to write and nothing retired → no commit)
```

### Failure handling

When a collection's batch raises, the handler does not fail every message
blindly:

1. **Isolate.** `_retry_messages_individually` re-runs the group one message at
   a time, so one bad granule cannot take down good messages. It stops early
   when under 150 s remain, leaving the rest for redelivery rather than timing
   out and failing the whole batch.
2. **Classify.** Errors in `PERMANENT_ERRORS` (`ValueError`, which includes
   duplicate coordinates and `NonRegularGridError`) can never succeed on retry.
   Those messages are sent to the DLQ immediately with a `FailureReason`
   attribute, and SQS then deletes them from the source queue.
3. **Retry.** Any other error shortens the message's visibility timeout to 30 s
   (`RETRY_VISIBILITY_SECONDS`) and is reported in `batchItemFailures`. After
   `maxReceiveCount = 3` receives SQS moves it to the DLQ.

Because writes are idempotent, repeating work is safe, including when the S3
store committed and the HTTPS store did not.

---

## 3. The write planner

`build_write_plan` compares incoming concat-dim values with the store's current
axis. Both sides are in encoded (raw) form, because the VDS and the store are
both opened with `decode_times=False`.

| Plan mode | Condition | What happens |
|---|---|---|
| `append` | every new value is after the store's maximum (or the store is empty) | `to_icechunk(append_dim=…)` of the sorted new block; the first write to a freshly created, empty repo creates the arrays |
| `insert` | a new value falls before the maximum or into a gap | arrays are resized to the final length, existing chunks are relabelled to their new positions with `Session.reindex_array` (metadata only), the full sorted coordinate is written, then each granule is region-written into its slot |
| `region-only` | every value is already present | each granule is rewritten in place by explicit integer index (idempotent overwrite) |

Properties:
- The axis is kept **sorted and monotonic** without pre-declaring the store's extent.
- An insert moves no chunk payload. Cost is a manifest update, independent of store size.
- Inserts need Icechunk ≥ 2.2 (the repo pins `icechunk==2.4.1` in `pyproject.toml`) and a regular chunk grid with **chunk size 1 along the concat dimension**. Otherwise `NonRegularGridError` is raised before anything is mutated, and the message is dead-lettered.
- Duplicate coordinates within one incoming batch raise `ValueError`.
- Present granules are placed by looking the value up in the axis, not with `region="auto"`, to avoid index-matching differences with floating-point time encodings.

`delete_coordinates` is the inverse: it shifts later chunks down with
`reindex_array`, resizes, and rewrites the coordinate (also metadata only). The
handler uses it only through `retire_moved_urls`.

---

## 4. Granule identity, reprocessing and the manifest URL map

The `time → source URL` link is not stored separately. It is read from the
Icechunk manifest (`IcechunkStore.array_chunk_iterator`): each granule is one
chunk along the concat dimension, and the chunk reference holds its URL. There
is nothing to keep in sync, and it is correct for append, insert and delete
alike. Incoming granules get the same map from the VDS manifest
(`url_map_from_vds`). This needs one chunk per step, so a collection that packs
several steps into one chunk cannot use retirement or `granule_coords`.

| Situation | Behavior |
|---|---|
| Same granule re-sent, same time | in-place overwrite of that step (idempotent) |
| Same URL re-delivered at a **different** time | `retire_moved_urls` deletes the old step, then the new one is written in its sorted position |
| New **version** of a granule (e.g. SWOT product counter `_01` → `_02`), same or shifted time | with `granule_identity` configured, identity (SWOT: cycle, pass) widens "same granule" beyond identical URLs, so the old version's step is retired |
| **Older** version arriving after a newer one is stored | dropped before writing (`drop_older_versions`) so it cannot overwrite or retire the newer step |
| Several versions of one granule in one batch | only the newest is written (`latest_versions`) |

Collections can also declare `granule_coords` (SWOT L2: `orbit`, `cycle`,
`ppass`, `filename`). These are derived from each step's manifest URL and written
chunk-size-1 along the concat dimension, so inserts and deletes shift them with
the data. If any step has no known URL, `reconcile_granule_coords` raises
`ValueError` and the session is not committed, so a coordinate is never left
misaligned with the axis.

---

## 5. Correctness properties

| Concern | Where handled |
|---|---|
| Per-collection ordering and single writer | FIFO `MessageGroupId = collection`; one in-flight batch per group |
| Idempotency (at-least-once delivery) | write planner: values already present are rewritten in place, not duplicated |
| Out-of-order / back-fill | planner `insert` mode keeps the axis sorted |
| Two stores, non-atomic | S3 and HTTPS committed separately; idempotent re-run repairs a half-applied pair |
| Partial failure isolation | grouping by collection, per-message retry, `batchItemFailures` |
| Poison messages | `ValueError` → DLQ at once; others retried then DLQ; DLQ-not-empty alarm |
| Reprocessing with shifted time or new version | manifest URL map + identity spec (§4) |
| Store path | `STORE_BUCKET` env + `store_prefix` message override, else `get_store_prefix_s3/https(collection)` |
| Store must pre-exist | `open_repo` only opens; creation is the ECS generation path |
| Credentials | SSM parameter names in env → resolved at runtime into `EARTHDATA_*`, falling back to env set directly |

Duplicate messages inside the 5-minute window are dropped by the queue's
content-based deduplication. Beyond that window, idempotency is enforced by the
planner.

---

## 6. Store paths

Resolved as `s3://{STORE_BUCKET}/{prefix}`. `STORE_BUCKET` is set from the stage's
`store_bucket` in `terraform/tfvars/*.tfvars` (falling back to the per-stage map in
`terraform/locals.tf`): the Cumulus public bucket for UAT and OPS, the services
cloud-optimizer bucket for SIT.

```
virtual_collections/{collection}/{collection}.icechunk_v2.s3/
virtual_collections/{collection}/{collection}.icechunk_v2.https/
```

- Prefix precedence: `store_prefix` in the SQS message (used to target scratch stores) → else `get_store_prefix_s3/https(collection)`.
- When `store_prefix` is given, the HTTPS prefix is derived by swapping `.s3/` → `.https/`.
- The generator (`podaac/generate_vds_icechunk.py`) uses the same `get_store_prefix_*` helpers, so generation and append agree on paths.
- The virtual chunk container prefix and credentials host follow the source bucket (`BUCKET_TO_HOST`), e.g. SWOT buckets use a different archive host.

---

## 7. Boundaries and known limits

- **Generation** is a separate ECS pipeline. Appending to a collection with no store fails and goes to the DLQ.
- **Time-only identity by default.** A collection without `granule_identity` identifies a granule by its concat value alone. A reprocessed granule with the same time but new bytes is overwritten in place; with a different time and a different URL it is treated as a new granule.
- **Inserts need a chunk-size-1 concat dimension.** Stores written another way cannot take out-of-order granules.
- **One chunk per step for URL lookups.** The time → URL map is read from the manifest, so retirement and `granule_coords` need each step to be exactly one chunk along the concat dimension; `url_map_from_vds` raises otherwise.
- **Retries are not instant.** A failed message is retried after 30 s, and a collection's FIFO group is blocked until its failing message is retried or dead-lettered.
- **Operator tools** (compaction, audit, delete, redrive) are no longer part of this repo's deployed code; they live in the git-ignored `archive/` folder.

---

## 8. Testing

Offline unit tests live in `tests/` and run with `pytest` (no AWS, Earthdata or
network):

| File | Covers |
|---|---|
| `test_append_planner.py` | write planning (append / insert / in-place classification), URL dedupe |
| `test_append_lambda_internals.py`, `test_append_handler_fallback.py` | handler grouping, failure classification, per-message retry |
| `test_source_url_coord.py` | manifest URL map (real local Icechunk repos), moved-granule retirement (deletion stubbed), derived coords |
| `test_collection_config.py` | collection settings, identity/version specs |
| `test_swot_l2_local.py` | local end-to-end SWOT L2 run on a real Icechunk repo from synthetic files: generate, insert, redeliver, delete, reprocess |
| `test_cnm_transform_lambda.py` | CNM-R parsing, filtering, URI conversion |
| `test_generate_vds_icechunk.py` | generation entrypoint |
