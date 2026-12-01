#!/usr/bin/env python3
"""
AWS Lambda handler for appending granules to Icechunk v2 stores.

Triggered by an SQS FIFO queue. Each invocation receives a batch of messages
for a single collection (enforced by MessageGroupId) and appends all granules
in one Icechunk commit.

Expected SQS message body (JSON):
    {
        "collection": "MUR25-JPL-L4-GLOB-v04.2",
        "granules": ["s3://bucket/path/to/granule.nc"]
    }
"""

import json
import logging
import os
import warnings
from datetime import datetime, timezone
from urllib.parse import urlparse

import boto3
import earthaccess
import icechunk
import xarray as xr
from obstore.auth.earthdata import NasaEarthdataCredentialProvider
from obstore.store import S3Store
from obspec_utils.registry import ObjectStoreRegistry
import virtualizarr as vz

from icechunk_pipeline.icechunk_append import (
    apply_write_plan,
    build_write_plan,
    dedupe_urls,
    read_store_coordinate,
)
from icechunk_pipeline.source_url_coord import (
    url_map_from_granules,
    retire_moved_urls,
    reconcile_granule_coords,
    reconcile_source_urls,
    select_granule_versions,
    stored_source_urls,
)

from podaac.collection_config import (
    BUCKET_TO_HOST,
    DEFAULT_HTTPS_HOST,
    get_collection_config,
    get_granule_coord_spec,
    get_granule_identity_spec,
    get_preprocess_fn,
    get_store_prefix_https,
    get_store_prefix_s3,
    s3_to_http_url,
    virtual_open_kwargs,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# The Lambda runtime installs its own root handler before this module loads, so
# basicConfig() above is a no-op there and the root level stays WARNING (INFO
# lines such as "Committed" / "Verified shape" never reach CloudWatch). Set the
# level explicitly; this keeps the runtime's handler and request-id format.
logging.getLogger().setLevel(logging.INFO)
logger = logging.getLogger(__name__)

STORE_BUCKET = os.environ.get("STORE_BUCKET", "")

# Names of the SSM parameters holding Earthdata credentials. Matches the ECS
# convention (see wrapper.sh): the env var holds the *parameter name*, which we
# resolve at cold start and inject into the environment for earthaccess.
SSM_EDL_USERNAME = os.environ.get("SSM_EDL_USERNAME", "")
SSM_EDL_PASSWORD = os.environ.get("SSM_EDL_PASSWORD", "")
SSM_EDL_TOKEN = os.environ.get("SSM_EDL_TOKEN", "")


_ssm_client = None


def _get_ssm_parameter(name):
    global _ssm_client
    if _ssm_client is None:
        _ssm_client = boto3.client("ssm")
    resp = _ssm_client.get_parameter(Name=name, WithDecryption=True)
    return resp["Parameter"]["Value"]


def login_earthdata():
    """Authenticate to Earthdata.

    Prefers an explicit token from SSM, then username/password from SSM, and
    finally falls back to whatever is already in the environment. Injecting the
    SSM values into the environment lets earthaccess pick them up and also makes
    the token available to Dask/obstore credential providers.

    SSM lookups are best-effort: if a configured parameter is missing (e.g. the
    stage has no SSM params yet), we log and fall back to EARTHDATA_* env vars
    set directly on the Lambda rather than failing the whole invocation.
    """
    if SSM_EDL_TOKEN:
        try:
            os.environ["EARTHDATA_TOKEN"] = _get_ssm_parameter(SSM_EDL_TOKEN)
        except Exception as exc:
            logger.warning("Could not read SSM token param %r: %s; falling back to env creds.", SSM_EDL_TOKEN, exc)
    if SSM_EDL_USERNAME and SSM_EDL_PASSWORD:
        try:
            os.environ["EARTHDATA_USERNAME"] = _get_ssm_parameter(SSM_EDL_USERNAME)
            os.environ["EARTHDATA_PASSWORD"] = _get_ssm_parameter(SSM_EDL_PASSWORD)
        except Exception as exc:
            logger.warning("Could not read SSM EDL user/pass params: %s; falling back to env creds.", exc)

    if not (
        os.environ.get("EARTHDATA_TOKEN")
        or (os.environ.get("EARTHDATA_USERNAME") and os.environ.get("EARTHDATA_PASSWORD"))
    ):
        raise ValueError(
            "No Earthdata credentials available. Set SSM_EDL_TOKEN (or "
            "SSM_EDL_USERNAME/SSM_EDL_PASSWORD) to the SSM parameter name(s), or "
            "provide EARTHDATA_TOKEN / EARTHDATA_USERNAME+EARTHDATA_PASSWORD directly."
        )

    return earthaccess.login(strategy="environment")


def open_repo(bucket, prefix, vcc_url_prefix, vcc_store):
    logger.info("open_repo: bucket=%s prefix=%s vcc_url_prefix=%s", bucket, prefix, vcc_url_prefix)
    storage = icechunk.s3_storage(
        bucket=bucket,
        prefix=prefix,
        region="us-west-2",
    )
    config = icechunk.Repository.fetch_config(storage)
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            url_prefix=vcc_url_prefix,
            store=vcc_store,
        )
    )
    return icechunk.Repository.open(storage, config=config)


def build_vds(data_urls, auth, concat_dim="time", data_vars="minimal",
              coords="minimal", preprocess_fn=None, open_kwargs=None):
    """Build a VDS from S3 granule URLs.

    ``open_kwargs`` (collection_config.virtual_open_kwargs) sets the parser,
    loadable_variables and combine_attrs, so granules parse the same way as at
    generation. Defaults to a plain HDFParser with combine_attrs="override".
    """
    parsed_url = urlparse(data_urls[0])
    bucket = parsed_url.netloc
    # Credentials endpoint follows the archive host of the source bucket
    # (e.g. SWOT buckets use archive.swot.podaac.earthdata.nasa.gov).
    creds_host = BUCKET_TO_HOST.get(bucket, DEFAULT_HTTPS_HOST)
    credentials_endpoint = f"https://{creds_host}/s3credentials"

    s3_store = S3Store(
        bucket=bucket,
        region="us-west-2",
        credential_provider=NasaEarthdataCredentialProvider(
            credentials_endpoint, auth=auth.token["access_token"]
        ),
        virtual_hosted_style_request=False,
        client_options={"allow_http": True},
    )
    registry = ObjectStoreRegistry({f"s3://{bucket}": s3_store})

    mfdataset_kwargs = dict(
        urls=data_urls,
        registry=registry,
        decode_times=False,
        combine="nested",
        concat_dim=concat_dim,
        data_vars=data_vars,
        coords=coords,
        compat="override",
        **(open_kwargs or virtual_open_kwargs({})),
    )
    if preprocess_fn:
        mfdataset_kwargs["preprocess"] = preprocess_fn

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Numcodecs codecs*", category=UserWarning)
        vds = vz.open_virtual_mfdataset(**mfdataset_kwargs)

    return vds, bucket


def _append_to_store(collection, vds, store_bucket, store_prefix, vcc_url_prefix,
                     vcc_store, concat_dim, store_type, url_map=None,
                     granule_coord_spec=None, identity_fn=None):
    """Append a VDS to a single Icechunk store. Returns count appended.

    ``url_map`` maps each incoming concat-dim value to the source URL *as it
    appears in this store's manifest* (s3:// for the S3 store, https:// for the
    HTTPS store). When given, a granule reprocessed with a shifted time (same
    URL, new time) retires its stale step first, and the time->URL link is
    recorded in a ``source_url`` coordinate.
    """
    logger.info("[%s][%s] Opening store: s3://%s/%s", collection, store_type, store_bucket, store_prefix)
    repo = open_repo(store_bucket, store_prefix, vcc_url_prefix, vcc_store)

    session = repo.writable_session("main")

    # Retire stale steps for shifted-time reprocessing before planning, so the
    # plan reflects the removal. No-op unless the store already has source_url.
    retired = {"n_retired": 0, "retired": []}
    if url_map:
        retired = retire_moved_urls(session, url_map, concat_dim=concat_dim,
                                    identity_fn=identity_fn)
        if retired["n_retired"]:
            logger.info("[%s][%s] Retired %d moved granule step(s) at %s=%s",
                        collection, store_type, retired["n_retired"],
                        concat_dim, retired["retired"])

    # read_store_coordinate opens the store with decode_times=False so the raw
    # encoded values compare like-for-like with the incoming vds.
    existing = read_store_coordinate(session.store, concat_dim)
    logger.info(
        "[%s][%s] Existing '%s' extent: %d step(s)",
        collection, store_type, concat_dim,
        0 if existing is None else existing.size,
    )

    plan = build_write_plan(vds, existing, dimension=concat_dim)
    logger.info(
        "[%s][%s] Write plan [%s]: %d new, %d already-present granule(s)",
        collection, store_type, plan.mode, plan.n_new, plan.n_region,
    )

    if plan.is_empty and not retired["n_retired"]:
        logger.info("[%s][%s] Nothing to write.", collection, store_type)
        return 0

    if not plan.is_empty:
        apply_write_plan(session, vds, plan)
    n_new = plan.n_new

    if url_map:
        reconcile_source_urls(session, url_map, concat_dim=concat_dim)
    if granule_coord_spec:
        # Per-step coords derived from source_url (e.g. SWOT orbit/cycle/ppass).
        reconcile_granule_coords(session, granule_coord_spec, concat_dim=concat_dim)

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    retired_note = f", {retired['n_retired']} moved" if retired["n_retired"] else ""
    commit_msg = (
        f"{plan.mode} {plan.n_new} new, {plan.n_region} in-place{retired_note} "
        f"granule(s) at {timestamp}"
    )
    session.commit(commit_msg)
    logger.info("[%s][%s] Committed: %s", collection, store_type, commit_msg)

    verify_session = repo.readonly_session(branch="main")
    verify_ds = xr.open_zarr(verify_session.store, consolidated=False, decode_times=False)
    logger.info("[%s][%s] Verified shape: %s", collection, store_type, dict(verify_ds.sizes))
    verify_ds.close()
    return n_new


def append_to_collection(collection, granule_urls, store_bucket, auth,
                         store_prefix_override=None):
    granule_urls = dedupe_urls(granule_urls)
    config = get_collection_config(collection)
    concat_dim = config["concat_dim"]
    data_vars = config["data_vars"]
    coords = config["coords"]
    preprocess_fn = get_preprocess_fn(config)
    open_kwargs = virtual_open_kwargs(config)
    granule_coord_spec = get_granule_coord_spec(config)
    identity_spec = get_granule_identity_spec(config)
    identity_fn = identity_spec["key"] if identity_spec else None
    s3_prefix = store_prefix_override or get_store_prefix_s3(collection)

    if identity_spec:
        # Several versions of one granule: keep the newest in the batch and
        # never let an older one replace a newer version already stored.
        stored = stored_source_urls(
            icechunk.s3_storage(bucket=store_bucket, prefix=s3_prefix, region="us-west-2"),
            concat_dim,
        )
        granule_urls = select_granule_versions(granule_urls, identity_spec, stored)
        if not granule_urls:
            logger.info("[%s] Nothing to write: every granule is superseded.", collection)
            return

    logger.info("[%s] Building VDS for %d granule(s)...", collection, len(granule_urls))
    vds_s3, source_bucket = build_vds(
        granule_urls, auth,
        concat_dim=concat_dim,
        data_vars=data_vars,
        coords=coords,
        preprocess_fn=preprocess_fn,
        open_kwargs=open_kwargs,
    )
    logger.info("[%s] New VDS shape: %s", collection, dict(vds_s3.sizes))

    # Map each incoming granule URL to its (encoded) concat-dim value, reading
    # the granule with this handler's own build_vds (SWOT-aware credentials
    # endpoint, same preprocess). The URL is the stable identity across
    # reprocessing; the time can change.
    def _build_vds_fn(urls, a, **kw):
        return build_vds(urls, a, preprocess_fn=preprocess_fn, open_kwargs=open_kwargs, **kw)

    url_map_s3 = url_map_from_granules(
        granule_urls, auth, concat_dim=concat_dim,
        build_vds_fn=_build_vds_fn, data_vars=data_vars, coords=coords,
    )

    # S3 store
    vcc_s3_prefix = f"s3://{source_bucket}/"
    _append_to_store(
        collection, vds_s3, store_bucket, s3_prefix,
        vcc_url_prefix=vcc_s3_prefix,
        vcc_store=icechunk.s3_store(region="us-west-2", anonymous=True),
        concat_dim=concat_dim,
        store_type="s3",
        url_map=url_map_s3,
        granule_coord_spec=granule_coord_spec,
        identity_fn=identity_fn,
    )

    # HTTPS store
    https_prefix = store_prefix_override.replace(".s3/", ".https/") if store_prefix_override else get_store_prefix_https(collection)
    https_host = BUCKET_TO_HOST.get(source_bucket, DEFAULT_HTTPS_HOST)
    vcc_https_prefix = f"https://{https_host}/{source_bucket}/"

    vds_https = vds_s3.vz.rename_paths(s3_to_http_url)
    # Same map, but URLs rewritten to match the HTTPS store's manifest paths.
    url_map_https = {t: s3_to_http_url(u) for t, u in url_map_s3.items()}
    _append_to_store(
        collection, vds_https, store_bucket, https_prefix,
        vcc_url_prefix=vcc_https_prefix,
        vcc_store=icechunk.http_store(),
        concat_dim=concat_dim,
        store_type="https",
        url_map=url_map_https,
        granule_coord_spec=granule_coord_spec,
        identity_fn=identity_fn,
    )


# --- What happens to a message that fails -----------------------------------
# * Errors that can never succeed on retry (the data itself is wrong: duplicate
#   coordinates, an unshiftable grid, a malformed message) are sent straight to
#   the DLQ, rather than failing identically maxReceiveCount times.
# * Anything else (throttling, network, a commit conflict) is retried, but after
#   RETRY_VISIBILITY_SECONDS instead of the queue's 900 s visibility timeout.
# ValueError covers NonRegularGridError. Keep this list short: dead-lettering a
# message that would have worked on retry is the costly mistake.
PERMANENT_ERRORS = (ValueError,)
RETRY_VISIBILITY_SECONDS = 30

_sqs_client = None
_dlq_urls = {}  # source queue url -> dead-letter queue url (or None)


def _sqs():
    global _sqs_client
    if _sqs_client is None:
        _sqs_client = boto3.client("sqs")
    return _sqs_client


def _queue_url_from_arn(arn):
    """arn:aws:sqs:<region>:<account>:<name> -> the queue's URL."""
    _, _, _, region, account, name = arn.split(":", 5)
    return f"https://sqs.{region}.amazonaws.com/{account}/{name}"


def _dead_letter_queue_url(queue_url):
    """The DLQ named by the queue's redrive policy (looked up once)."""
    if queue_url not in _dlq_urls:
        attrs = _sqs().get_queue_attributes(
            QueueUrl=queue_url, AttributeNames=["RedrivePolicy"],
        ).get("Attributes", {})
        target = json.loads(attrs.get("RedrivePolicy", "{}")).get("deadLetterTargetArn")
        _dlq_urls[queue_url] = _queue_url_from_arn(target) if target else None
    return _dlq_urls[queue_url]


def _send_to_dead_letter_queue(record, collection, exc):
    """Move one message to the DLQ now. Returns True only if it was moved."""
    try:
        dlq_url = _dead_letter_queue_url(_queue_url_from_arn(record["eventSourceARN"]))
        if not dlq_url:
            return False
        group_id = (record.get("attributes") or {}).get("MessageGroupId") or collection or "unknown"
        _sqs().send_message(
            QueueUrl=dlq_url,
            MessageBody=record["body"],
            MessageGroupId=group_id,
            # Unique per message: content-based dedup would merge identical bodies.
            MessageDeduplicationId=record["messageId"],
            MessageAttributes={"FailureReason": {
                "DataType": "String",
                "StringValue": f"{type(exc).__name__}: {exc}"[:250],
            }},
        )
        return True
    except Exception:
        logger.exception("Could not dead-letter message %s; it will be retried.",
                         record.get("messageId"))
        return False


def _retry_soon(record):
    """Make a failed message visible again in RETRY_VISIBILITY_SECONDS."""
    try:
        _sqs().change_message_visibility(
            QueueUrl=_queue_url_from_arn(record["eventSourceARN"]),
            ReceiptHandle=record["receiptHandle"],
            VisibilityTimeout=RETRY_VISIBILITY_SECONDS,
        )
    except Exception:
        # Falls back to the queue's own (longer) timeout; still retried.
        logger.warning("Could not shorten the retry wait for message %s.",
                       record.get("messageId"), exc_info=True)


def _should_report_failure(record, collection, exc):
    """Dispose of a failed message; True means report it so SQS retries it."""
    if isinstance(exc, PERMANENT_ERRORS):
        if _send_to_dead_letter_queue(record, collection, exc):
            logger.error("[%s] Message %s can never succeed (%s); dead-lettered now.",
                         collection, record.get("messageId"), exc)
            return False  # moved to the DLQ; let SQS delete it from the source queue
    _retry_soon(record)
    return True


# Stop retrying messages one at a time when this little time is left, so the
# invocation returns its failures instead of timing out (a timeout would fail
# the whole batch, including messages that already succeeded).
MIN_SECONDS_FOR_ONE_RETRY = 150


def _retry_messages_individually(collection, group, store_bucket, auth, context, batch_exc):
    """Re-run a failed batch one message at a time; return {id: exception}.

    Only the messages that still fail appear in the result. An exception of None
    means "not attempted (out of time)": retry it, don't classify it.

    A single bad granule fails the whole collection's batch (e.g. duplicate
    coordinates), taking down good messages with it. Retrying separately
    isolates the bad one, so only it is retried and eventually dead-lettered.
    Appends are idempotent, so repeating work from the failed batch is safe.
    """
    messages = group["messages"]
    if len(messages) <= 1:
        return {mid: batch_exc for mid, _ in messages}  # nothing to isolate

    logger.info("[%s] Batch failed; retrying %d message(s) individually.",
                collection, len(messages))
    failed = {}
    for index, (message_id, granules) in enumerate(messages):
        remaining_ms = context.get_remaining_time_in_millis() if context else None
        if remaining_ms is not None and remaining_ms < MIN_SECONDS_FOR_ONE_RETRY * 1000:
            logger.warning("[%s] Low on time; leaving %d message(s) for redelivery.",
                           collection, len(messages) - index)
            failed.update({mid: None for mid, _ in messages[index:]})
            break
        try:
            append_to_collection(
                collection, granules, store_bucket, auth,
                store_prefix_override=group["store_prefix"],
            )
        except Exception as exc:
            logger.exception("[%s] Message %s failed on its own.", collection, message_id)
            failed[message_id] = exc
    return failed


def handler(event, context):
    """Lambda entry point. Receives an SQS event with a batch of messages.

    A single SQS FIFO poll can contain messages from multiple MessageGroupIds
    (collections), so we group by collection and process each group instead of
    dropping all-but-the-first (which would silently delete those messages).

    Returns partial batch failures so that only the messages belonging to a
    failing collection are retried; the rest are deleted by SQS. This requires
    the event source mapping to declare ReportBatchItemFailures.
    """
    store_bucket = STORE_BUCKET
    if not store_bucket:
        raise ValueError("STORE_BUCKET environment variable is required")

    auth = login_earthdata()

    records = event.get("Records", [])
    if not records:
        logger.info("No records in event, nothing to do.")
        return {"batchItemFailures": []}

    logger.info("Received %d SQS record(s)", len(records))

    # Group records by collection, preserving message ids for failure reporting.
    groups = {}  # collection -> {"granules", "messages": [(id, granules)], "store_prefix"}
    records_by_id = {r["messageId"]: r for r in records}
    parse_failures = []  # (record, error) for messages we could not even parse

    for record in records:
        message_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            msg_collection = body["collection"]
            granules = body["granules"]
        except (json.JSONDecodeError, KeyError) as exc:
            logger.error("Malformed message %s: %s", message_id, exc)
            parse_failures.append((record, ValueError(f"malformed message: {exc}")))
            continue

        group = groups.setdefault(
            msg_collection,
            {"granules": [], "messages": [], "store_prefix": body.get("store_prefix")},
        )
        group["granules"].extend(granules)
        group["messages"].append((message_id, list(granules)))

    batch_item_failures = []
    for record, exc in parse_failures:
        # A message that can't be parsed can never succeed: dead-letter it now.
        if _should_report_failure(record, None, exc):
            batch_item_failures.append({"itemIdentifier": record["messageId"]})

    for collection, group in groups.items():
        granules = group["granules"]
        if not granules:
            continue
        logger.info("[%s] Appending %d granule(s)...", collection, len(granules))
        try:
            append_to_collection(
                collection, granules, store_bucket, auth,
                store_prefix_override=group["store_prefix"],
            )
        except Exception as exc:
            # Don't fail every message for the collection because of one bad
            # granule: retry them separately and act only on those that still
            # fail. The idempotency guard makes repeating work safe even if one
            # of the two stores was already updated.
            logger.exception("[%s] Append failed for the batch.", collection)
            failed = _retry_messages_individually(
                collection, group, store_bucket, auth, context, exc,
            )
            logger.info("[%s] %d of %d message(s) did not succeed.",
                        collection, len(failed), len(group["messages"]))
            for mid, message_exc in failed.items():
                if _should_report_failure(records_by_id[mid], collection, message_exc):
                    batch_item_failures.append({"itemIdentifier": mid})

    return {"batchItemFailures": batch_item_failures}
