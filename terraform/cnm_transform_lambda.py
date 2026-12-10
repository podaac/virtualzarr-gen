"""
Transform CNM-R (Cloud Notification Mechanism Response) messages into granule
append messages for the SQS FIFO queue.

Flow: SNS topic -> standard "inbox" SQS queue -> this Lambda -> append FIFO queue.
The inbox queue makes a failed transform retryable (and lands it in a DLQ after
repeated failures) instead of being dropped by SNS's asynchronous Lambda invoke.
The Lambda reports per-message failures (ReportBatchItemFailures), so a bad
send only retries that message, not the whole batch.

CNM-R input (from Cumulus via SNS, delivered as the SQS message body):
    {
        "collection": "MUR25-JPL-L4-GLOB-v04.2",
        "response": {"status": "SUCCESS", ...},
        "product": {
            "files": [
                {"type": "data", "uri": "s3://bucket/path/file.nc", ...},
                {"type": "metadata", "uri": "...", ...}
            ]
        }
    }

SQS output:
    {
        "collection": "MUR25-JPL-L4-GLOB-v04.2",
        "granules": ["s3://bucket/path/file.nc"]
    }
"""

import json
import logging
import os
import re
from urllib.parse import urlparse

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sqs = boto3.client("sqs")

QUEUE_URL = os.environ.get("APPEND_QUEUE_URL", "")

COLLECTION_ALLOWLIST = os.environ.get("COLLECTION_ALLOWLIST", "")


def is_collection_allowed(collection):
    if not COLLECTION_ALLOWLIST:
        return True
    allowed = [c.strip() for c in COLLECTION_ALLOWLIST.split(",") if c.strip()]
    return collection in allowed


def https_to_s3(uri):
    """Convert HTTPS API Gateway URI to S3 URI.

    Input:  https://host:port/STAGE/bucket-name/key/path/file.nc
    Output: s3://bucket-name/key/path/file.nc

    If the URI is already s3://, return as-is.
    """
    if uri.startswith("s3://"):
        return uri

    parsed = urlparse(uri)
    path_parts = parsed.path.strip("/").split("/")

    # Skip the API stage (e.g. "DEV", "UAT", "OPS")
    if len(path_parts) >= 2 and re.match(r"^[A-Z]+$", path_parts[0]):
        path_parts = path_parts[1:]

    if len(path_parts) < 2:
        logger.warning("Cannot parse URI to S3: %s", uri)
        return None

    bucket = path_parts[0]
    key = "/".join(path_parts[1:])
    return f"s3://{bucket}/{key}"


def extract_data_uris(cnm_message):
    """Extract S3 URIs for data files from a CNM-R message."""
    files = cnm_message.get("product", {}).get("files", [])
    s3_uris = []

    for f in files:
        if f.get("type") != "data":
            continue
        uri = f.get("uri", "")
        s3_uri = https_to_s3(uri)
        if s3_uri:
            s3_uris.append(s3_uri)

    return s3_uris


def cnm_message_from_record(record):
    """Return the CNM-R JSON string carried by one record.

    SQS records carry it in `body`: the CNM-R itself when the SNS subscription
    uses raw message delivery, or the SNS envelope (`Type`/`Message`) when it
    does not. Direct SNS-to-Lambda records (`Sns.Message`) are still accepted.
    """
    if "Sns" in record:
        return record["Sns"].get("Message", "{}")
    body = record.get("body", "{}")
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return body
    if isinstance(parsed, dict) and parsed.get("Type") == "Notification" and "Message" in parsed:
        return parsed["Message"]
    return body


def handler(event, context):
    if not QUEUE_URL:
        raise ValueError("APPEND_QUEUE_URL environment variable is required")

    records = event.get("Records", [])
    logger.info("Received %d record(s)", len(records))

    sent = 0
    skipped = 0
    failures = []

    for record in records:
        message_id = record.get("messageId")
        sns_message = cnm_message_from_record(record)

        try:
            cnm = json.loads(sns_message)
        except json.JSONDecodeError:
            logger.error("Failed to parse SNS message as JSON")
            skipped += 1
            continue

        collection = cnm.get("collection", "")
        status = cnm.get("response", {}).get("status", "")

        if status != "SUCCESS":
            logger.info("Skipping non-SUCCESS CNM-R: collection=%s status=%s",
                        collection, status)
            skipped += 1
            continue

        if not is_collection_allowed(collection):
            logger.info("Skipping collection not in allowlist: %s", collection)
            skipped += 1
            continue

        granule_uris = extract_data_uris(cnm)
        if not granule_uris:
            logger.warning("No data files found in CNM-R for %s", collection)
            skipped += 1
            continue

        msg_body = json.dumps({
            "collection": collection,
            "granules": granule_uris,
        })

        logger.info("Sending to SQS: collection=%s granules=%d uris=%s",
                     collection, len(granule_uris), granule_uris)

        try:
            sqs.send_message(
                QueueUrl=QUEUE_URL,
                MessageBody=msg_body,
                MessageGroupId=collection,
            )
        except Exception:
            # Retry just this message; after maxReceiveCount it goes to the DLQ.
            logger.exception("Failed to send to append queue: collection=%s", collection)
            if message_id:
                failures.append({"itemIdentifier": message_id})
                continue
            raise  # direct SNS invoke (no messageId): let Lambda retry the event
        sent += 1

    logger.info("Done: sent=%d skipped=%d failed=%d", sent, skipped, len(failures))

    return {
        "batchItemFailures": failures,
        "statusCode": 200,
        "body": json.dumps({"sent": sent, "skipped": skipped, "failed": len(failures)}),
    }
