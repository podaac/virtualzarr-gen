"""terraform/cnm_transform_lambda.py: CNM-R notification -> append-queue message.

The Lambda lives next to the Terraform that deploys it, not in a package, so it
is loaded by path.
"""

import importlib.util
import json
from pathlib import Path

import pytest

LAMBDA_PATH = Path(__file__).resolve().parent.parent / "terraform" / "cnm_transform_lambda.py"


class FakeSqs:
    def __init__(self):
        self.sent = []
        self.fail_for = None

    def send_message(self, **kwargs):
        if self.fail_for and self.fail_for in kwargs["MessageBody"]:
            raise RuntimeError("throttled")
        self.sent.append(kwargs)


@pytest.fixture()
def lam(monkeypatch):
    spec = importlib.util.spec_from_file_location("cnm_transform_lambda", LAMBDA_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.sqs = FakeSqs()
    monkeypatch.setattr(module, "QUEUE_URL", "https://sqs.example/queue.fifo")
    monkeypatch.setattr(module, "COLLECTION_ALLOWLIST", "")
    return module


def cnm(collection="MUR25-JPL-L4-GLOB-v04.2", status="SUCCESS", files=None):
    if files is None:
        files = [
            {"type": "data", "uri": "s3://bucket/MUR/a.nc"},
            {"type": "metadata", "uri": "s3://bucket/MUR/a.nc.cmr.json"},
        ]
    return {"collection": collection, "response": {"status": status}, "product": {"files": files}}


def sqs_record(message, message_id="m1"):
    return {"messageId": message_id, "body": json.dumps(message)}


# --------------------------------------------------------------------------- #
# URI handling
# --------------------------------------------------------------------------- #

def test_s3_uris_pass_through(lam):
    assert lam.https_to_s3("s3://bucket/key/file.nc") == "s3://bucket/key/file.nc"


@pytest.mark.parametrize("uri", [
    "https://host:443/OPS/bucket-name/path/file.nc",    # with an API stage prefix
    "https://host/bucket-name/path/file.nc",            # without one
])
def test_https_uris_become_s3_uris(lam, uri):
    assert lam.https_to_s3(uri) == "s3://bucket-name/path/file.nc"


def test_an_unparseable_uri_gives_none(lam):
    assert lam.https_to_s3("https://host/only-one-part") is None


def test_only_data_files_are_extracted(lam):
    assert lam.extract_data_uris(cnm()) == ["s3://bucket/MUR/a.nc"]


def test_extract_handles_a_message_without_files(lam):
    assert lam.extract_data_uris({"collection": "C"}) == []
    assert lam.extract_data_uris(cnm(files=[])) == []


def test_collection_allowlist(lam, monkeypatch):
    assert lam.is_collection_allowed("anything") is True
    monkeypatch.setattr(lam, "COLLECTION_ALLOWLIST", "A, B")
    assert lam.is_collection_allowed("A") and lam.is_collection_allowed("B")
    assert not lam.is_collection_allowed("C")


# --------------------------------------------------------------------------- #
# Reading a record
# --------------------------------------------------------------------------- #

def test_a_raw_sqs_body_is_the_message_itself(lam):
    body = json.dumps(cnm())
    assert lam.cnm_message_from_record({"body": body}) == body


def test_an_sns_envelope_in_the_body_is_unwrapped(lam):
    inner = json.dumps(cnm())
    envelope = json.dumps({"Type": "Notification", "Message": inner})
    assert lam.cnm_message_from_record({"body": envelope}) == inner


def test_a_direct_sns_record_is_still_accepted(lam):
    inner = json.dumps(cnm())
    assert lam.cnm_message_from_record({"Sns": {"Message": inner}}) == inner


def test_a_non_json_body_is_returned_as_is(lam):
    assert lam.cnm_message_from_record({"body": "not json"}) == "not json"


# --------------------------------------------------------------------------- #
# The handler
# --------------------------------------------------------------------------- #

def test_a_successful_cnm_is_queued_by_collection(lam):
    result = lam.handler({"Records": [sqs_record(cnm())]}, None)
    assert result["batchItemFailures"] == []
    sent = lam.sqs.sent[0]
    assert sent["QueueUrl"] == "https://sqs.example/queue.fifo"
    assert sent["MessageGroupId"] == "MUR25-JPL-L4-GLOB-v04.2"
    assert json.loads(sent["MessageBody"]) == {
        "collection": "MUR25-JPL-L4-GLOB-v04.2", "granules": ["s3://bucket/MUR/a.nc"]}


def test_a_wrapped_sns_envelope_is_handled_end_to_end(lam):
    record = {"messageId": "m1", "body": json.dumps({"Type": "Notification", "Message": json.dumps(cnm())})}
    lam.handler({"Records": [record]}, None)
    assert len(lam.sqs.sent) == 1


@pytest.mark.parametrize("message", [
    cnm(status="FAILURE"),
    cnm(files=[{"type": "metadata", "uri": "s3://b/x.json"}]),
])
def test_messages_that_cannot_produce_an_append_are_skipped_not_retried(lam, message):
    result = lam.handler({"Records": [sqs_record(message)]}, None)
    assert result["batchItemFailures"] == [] and lam.sqs.sent == []


def test_unparseable_messages_are_skipped_not_retried(lam):
    result = lam.handler({"Records": [{"messageId": "m1", "body": "{not json"}]}, None)
    assert result["batchItemFailures"] == [] and lam.sqs.sent == []


def test_collections_outside_the_allowlist_are_skipped(lam, monkeypatch):
    monkeypatch.setattr(lam, "COLLECTION_ALLOWLIST", "ONLY-THIS")
    lam.handler({"Records": [sqs_record(cnm(collection="OTHER"))]}, None)
    assert lam.sqs.sent == []


def test_only_the_failed_message_is_reported_for_retry(lam):
    lam.sqs.fail_for = "FLAKY"
    records = [
        sqs_record(cnm(collection="OK1"), "m1"),
        sqs_record(cnm(collection="FLAKY"), "m2"),
        sqs_record(cnm(collection="OK2"), "m3"),
    ]
    result = lam.handler({"Records": records}, None)
    assert [f["itemIdentifier"] for f in result["batchItemFailures"]] == ["m2"]
    assert [json.loads(m["MessageBody"])["collection"] for m in lam.sqs.sent] == ["OK1", "OK2"]


def test_a_direct_sns_failure_raises_so_lambda_retries_it(lam):
    lam.sqs.fail_for = "FLAKY"
    record = {"Sns": {"Message": json.dumps(cnm(collection="FLAKY"))}}  # no messageId
    with pytest.raises(RuntimeError):
        lam.handler({"Records": [record]}, None)


def test_a_missing_queue_url_is_a_configuration_error(lam, monkeypatch):
    monkeypatch.setattr(lam, "QUEUE_URL", "")
    with pytest.raises(ValueError, match="APPEND_QUEUE_URL"):
        lam.handler({"Records": []}, None)


def test_an_empty_batch_is_fine(lam):
    assert lam.handler({"Records": []}, None)["batchItemFailures"] == []
