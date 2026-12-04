"""
Failure handling in the append Lambda handler (no AWS or network needed).

The append step and SQS are stubbed, so these cover only the handler's own
logic: which failed messages are retried (and how soon), which are sent
straight to the DLQ, and which are acknowledged.

Stub rules: the append step raises ValueError (a permanent error) if a granule
URL contains "bad", and RuntimeError (a transient error) if it contains "flaky".
"""

import json

import pytest

from icechunk_pipeline import append_lambda_handler as handler_module
from icechunk_pipeline.icechunk_append import dedupe_urls

QUEUE_ARN = "arn:aws:sqs:us-west-2:111122223333:uat-append-granule.fifo"
DLQ_ARN = "arn:aws:sqs:us-west-2:111122223333:uat-append-granule-dlq.fifo"
DLQ_URL = "https://sqs.us-west-2.amazonaws.com/111122223333/uat-append-granule-dlq.fifo"
QUEUE_URL = "https://sqs.us-west-2.amazonaws.com/111122223333/uat-append-granule.fifo"


class FakeContext:
    def __init__(self, remaining_ms=900_000):
        self.remaining_ms = remaining_ms

    def get_remaining_time_in_millis(self):
        return self.remaining_ms


class FakeSqs:
    def __init__(self):
        self.sent = []          # send_message kwargs (to the DLQ)
        self.visibility = []    # change_message_visibility kwargs
        self.fail_send = False

    def get_queue_attributes(self, QueueUrl, AttributeNames):
        assert QueueUrl == QUEUE_URL
        return {"Attributes": {"RedrivePolicy": json.dumps(
            {"deadLetterTargetArn": DLQ_ARN, "maxReceiveCount": 3})}}

    def send_message(self, **kwargs):
        if self.fail_send:
            raise RuntimeError("SendMessage denied")
        self.sent.append(kwargs)

    def change_message_visibility(self, **kwargs):
        self.visibility.append(kwargs)


def _record(message_id, collection, granules):
    return {
        "messageId": message_id,
        "receiptHandle": f"handle-{message_id}",
        "eventSourceARN": QUEUE_ARN,
        "attributes": {"MessageGroupId": collection},
        "body": json.dumps({"collection": collection, "granules": granules}),
    }


@pytest.fixture()
def env(monkeypatch):
    sqs = FakeSqs()
    seen = []

    def fake_append(collection, granule_urls, store_bucket, auth, store_prefix_override=None):
        seen.append((collection, list(granule_urls)))
        if any("bad" in url for url in granule_urls):
            raise ValueError("Incoming granules contain duplicate 'time' coordinates")
        if any("flaky" in url for url in granule_urls):
            raise RuntimeError("temporary S3 error")

    monkeypatch.setattr(handler_module, "append_to_collection", fake_append)
    monkeypatch.setattr(handler_module, "login_earthdata", lambda: object())
    monkeypatch.setattr(handler_module, "STORE_BUCKET", "bucket")
    monkeypatch.setattr(handler_module, "_sqs_client", sqs)
    monkeypatch.setattr(handler_module, "_dlq_urls", {})
    return type("Env", (), {"sqs": sqs, "calls": seen})


def _failed_ids(result):
    return [f["itemIdentifier"] for f in result["batchItemFailures"]]


def _dead_lettered_ids(env):
    return [json.loads(m["MessageBody"])["granules"][0] for m in env.sqs.sent]


def test_all_good_batch_is_one_call_and_nothing_fails(env):
    event = {"Records": [
        _record("m1", "C", ["s3://b/a.nc"]),
        _record("m2", "C", ["s3://b/c.nc"]),
    ]}
    result = handler_module.handler(event, FakeContext())
    assert _failed_ids(result) == []
    assert env.calls == [("C", ["s3://b/a.nc", "s3://b/c.nc"])]
    assert env.sqs.sent == [] and env.sqs.visibility == []


def test_permanent_error_goes_straight_to_the_dlq(env):
    """A bad message is dead-lettered now and acknowledged; its neighbours succeed."""
    event = {"Records": [
        _record("m1", "C", ["s3://b/good1.nc"]),
        _record("m2", "C", ["s3://b/bad.nc"]),
        _record("m3", "C", ["s3://b/good2.nc"]),
    ]}
    result = handler_module.handler(event, FakeContext())

    assert _failed_ids(result) == []            # nothing left to retry
    assert _dead_lettered_ids(env) == ["s3://b/bad.nc"]
    sent = env.sqs.sent[0]
    assert sent["QueueUrl"] == DLQ_URL
    assert sent["MessageGroupId"] == "C"
    assert sent["MessageDeduplicationId"] == "m2"
    assert "duplicate 'time' coordinates" in sent["MessageAttributes"]["FailureReason"]["StringValue"]
    assert env.sqs.visibility == []             # no retry wait changed
    # merged batch first, then each message on its own
    assert env.calls[0][1] == ["s3://b/good1.nc", "s3://b/bad.nc", "s3://b/good2.nc"]
    assert [c[1] for c in env.calls[1:]] == [
        ["s3://b/good1.nc"], ["s3://b/bad.nc"], ["s3://b/good2.nc"]]


def test_single_permanent_failure_is_dead_lettered_without_a_retry(env):
    result = handler_module.handler({"Records": [_record("m1", "C", ["s3://b/bad.nc"])]}, FakeContext())
    assert _failed_ids(result) == []
    assert _dead_lettered_ids(env) == ["s3://b/bad.nc"]
    assert len(env.calls) == 1                  # no second, identical attempt


def test_transient_error_is_retried_after_a_short_wait_not_dead_lettered(env):
    event = {"Records": [
        _record("m1", "C", ["s3://b/ok.nc"]),
        _record("m2", "C", ["s3://b/flaky.nc"]),
    ]}
    result = handler_module.handler(event, FakeContext())

    assert _failed_ids(result) == ["m2"]        # reported, so SQS redelivers it
    assert env.sqs.sent == []                   # not dead-lettered
    assert env.sqs.visibility == [{
        "QueueUrl": QUEUE_URL,
        "ReceiptHandle": "handle-m2",
        "VisibilityTimeout": handler_module.RETRY_VISIBILITY_SECONDS,
    }]
    assert handler_module.RETRY_VISIBILITY_SECONDS < 900


def test_if_the_dlq_send_fails_the_message_is_retried_instead_of_lost(env):
    env.sqs.fail_send = True
    result = handler_module.handler({"Records": [_record("m1", "C", ["s3://b/bad.nc"])]}, FakeContext())
    assert _failed_ids(result) == ["m1"]        # still reported, so it is not dropped
    assert len(env.sqs.visibility) == 1


def test_malformed_message_is_dead_lettered_and_the_rest_still_run(env):
    bad = _record("m0", "C", [])
    bad["body"] = "not json"
    event = {"Records": [bad, _record("m1", "C", ["s3://b/a.nc"])]}
    result = handler_module.handler(event, FakeContext())
    assert _failed_ids(result) == []
    assert [m["MessageBody"] for m in env.sqs.sent] == ["not json"]
    assert env.calls == [("C", ["s3://b/a.nc"])]


def test_failure_in_one_collection_leaves_the_other_alone(env):
    event = {"Records": [
        _record("m1", "BADCOLL", ["s3://b/bad.nc"]),
        _record("m2", "GOODCOLL", ["s3://b/ok.nc"]),
    ]}
    result = handler_module.handler(event, FakeContext())
    assert _failed_ids(result) == []
    assert _dead_lettered_ids(env) == ["s3://b/bad.nc"]
    assert ("GOODCOLL", ["s3://b/ok.nc"]) in env.calls


def test_running_low_on_time_retries_the_rest_instead_of_timing_out(env):
    event = {"Records": [
        _record("m1", "C", ["s3://b/a.nc"]),
        _record("m2", "C", ["s3://b/bad.nc"]),
        _record("m3", "C", ["s3://b/c.nc"]),
    ]}
    # Less than MIN_SECONDS_FOR_ONE_RETRY left: no per-message retries at all.
    result = handler_module.handler(event, FakeContext(remaining_ms=60_000))
    assert sorted(_failed_ids(result)) == ["m1", "m2", "m3"]
    assert len(env.calls) == 1                  # only the merged attempt ran
    assert env.sqs.sent == []                   # unattempted messages aren't judged


def test_dedupe_urls_keeps_first_occurrence_and_order():
    urls = ["s3://b/a.nc", "s3://b/b.nc", "s3://b/a.nc", "s3://b/c.nc", "s3://b/b.nc"]
    assert dedupe_urls(urls) == ["s3://b/a.nc", "s3://b/b.nc", "s3://b/c.nc"]
    assert dedupe_urls([]) == []


def test_real_append_to_collection_dedupes_before_building(monkeypatch):
    """The same URL delivered twice must reach the VDS builder once."""
    built = []

    def fake_build_vds(urls, auth, **kwargs):
        built.append(list(urls))
        raise RuntimeError("stop after the build step")

    monkeypatch.setattr(handler_module, "build_vds", fake_build_vds)
    with pytest.raises(RuntimeError):
        handler_module.append_to_collection(
            "MUR25-JPL-L4-GLOB-v04.2",
            ["s3://b/a.nc", "s3://b/a.nc", "s3://b/b.nc"],
            "bucket", object(),
        )
    assert built == [["s3://b/a.nc", "s3://b/b.nc"]]
