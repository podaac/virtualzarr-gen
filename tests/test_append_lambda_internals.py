"""icechunk_pipeline/append_lambda_handler.py: everything except the batch-failure handling
(that is in test_append_handler_fallback.py). Icechunk, S3 and Earthdata are faked."""

import json
from types import SimpleNamespace

import numpy as np
import pytest
import xarray as xr

from icechunk_pipeline import append_lambda_handler as h

SWOT = "SWOT_L2_LR_SSH_EXPERT_D"


# --------------------------------------------------------------------------- #
# Earthdata login
# --------------------------------------------------------------------------- #

@pytest.fixture()
def logins(monkeypatch):
    calls = []
    monkeypatch.setattr(h.earthaccess, "login", lambda **kwargs: calls.append(kwargs) or "auth")
    monkeypatch.setattr(h, "SSM_EDL_TOKEN", "")
    monkeypatch.setattr(h, "SSM_EDL_USERNAME", "")
    monkeypatch.setattr(h, "SSM_EDL_PASSWORD", "")
    return calls


def test_login_fails_clearly_when_there_are_no_credentials(logins):
    with pytest.raises(ValueError, match="No Earthdata credentials"):
        h.login_earthdata()
    assert logins == []


def test_login_uses_credentials_already_in_the_environment(logins, monkeypatch):
    monkeypatch.setenv("EARTHDATA_TOKEN", "tok")
    assert h.login_earthdata() == "auth"
    assert logins == [{"strategy": "environment"}]


def test_login_accepts_a_username_and_password_from_the_environment(logins, monkeypatch):
    monkeypatch.setenv("EARTHDATA_USERNAME", "user")
    monkeypatch.setenv("EARTHDATA_PASSWORD", "pw")
    h.login_earthdata()
    assert logins == [{"strategy": "environment"}]


def test_a_username_without_a_password_is_not_enough(logins, monkeypatch):
    monkeypatch.setenv("EARTHDATA_USERNAME", "user")
    with pytest.raises(ValueError):
        h.login_earthdata()


def test_login_reads_credentials_from_ssm(logins, monkeypatch):
    monkeypatch.setattr(h, "SSM_EDL_USERNAME", "/ssm/user")
    monkeypatch.setattr(h, "SSM_EDL_PASSWORD", "/ssm/pass")
    monkeypatch.setattr(h, "_get_ssm_parameter", lambda name: {"/ssm/user": "u", "/ssm/pass": "p"}[name])
    h.login_earthdata()
    import os
    assert os.environ["EARTHDATA_USERNAME"] == "u" and os.environ["EARTHDATA_PASSWORD"] == "p"
    monkeypatch.delenv("EARTHDATA_USERNAME")
    monkeypatch.delenv("EARTHDATA_PASSWORD")


def test_login_falls_back_to_the_environment_when_ssm_fails(logins, monkeypatch):
    monkeypatch.setattr(h, "SSM_EDL_TOKEN", "/ssm/token")

    def broken(name):
        raise RuntimeError("ParameterNotFound")

    monkeypatch.setattr(h, "_get_ssm_parameter", broken)
    monkeypatch.setenv("EARTHDATA_TOKEN", "from-env")
    assert h.login_earthdata() == "auth"


# --------------------------------------------------------------------------- #
# SQS helpers
# --------------------------------------------------------------------------- #

def test_queue_url_from_arn():
    assert h._queue_url_from_arn("arn:aws:sqs:us-west-2:123456789012:my-queue.fifo") == \
        "https://sqs.us-west-2.amazonaws.com/123456789012/my-queue.fifo"


class AttrSqs:
    def __init__(self, redrive=None):
        self.calls = 0
        self.redrive = redrive

    def get_queue_attributes(self, QueueUrl, AttributeNames):
        self.calls += 1
        attrs = {}
        if self.redrive:
            attrs["RedrivePolicy"] = json.dumps({"deadLetterTargetArn": self.redrive})
        return {"Attributes": attrs}


def test_the_dead_letter_queue_is_found_from_the_redrive_policy_and_cached(monkeypatch):
    sqs = AttrSqs(redrive="arn:aws:sqs:us-west-2:123456789012:dlq.fifo")
    monkeypatch.setattr(h, "_sqs_client", sqs)
    monkeypatch.setattr(h, "_dlq_urls", {})
    url = "https://sqs.us-west-2.amazonaws.com/123456789012/main.fifo"
    expected = "https://sqs.us-west-2.amazonaws.com/123456789012/dlq.fifo"
    assert h._dead_letter_queue_url(url) == expected
    assert h._dead_letter_queue_url(url) == expected
    assert sqs.calls == 1


def test_a_queue_without_a_redrive_policy_has_no_dead_letter_queue(monkeypatch):
    monkeypatch.setattr(h, "_sqs_client", AttrSqs(redrive=None))
    monkeypatch.setattr(h, "_dlq_urls", {})
    assert h._dead_letter_queue_url("https://sqs.us-west-2.amazonaws.com/1/q") is None


def test_only_value_errors_are_dead_lettered_immediately():
    assert h.PERMANENT_ERRORS == (ValueError,)
    assert 0 < h.RETRY_VISIBILITY_SECONDS < 900


# --------------------------------------------------------------------------- #
# _append_to_store
# --------------------------------------------------------------------------- #

class FakeSession:
    def __init__(self, log):
        self.log = log
        self.store = "store"

    def commit(self, message):
        self.log.append(("commit", message))


class FakeRepo:
    def __init__(self, log):
        self.log = log
        self.session = FakeSession(log)

    def writable_session(self, branch):
        return self.session

    def readonly_session(self, branch):
        return SimpleNamespace(store="readonly-store")


def times(*values):
    return xr.Dataset({"v": ("time", np.arange(len(values), dtype=float))},
                      coords={"time": np.asarray(values, dtype=float)})


@pytest.fixture()
def store_env(monkeypatch):
    log = []
    repo = FakeRepo(log)
    state = SimpleNamespace(log=log, repo=repo, existing=np.array([1.0, 2.0]),
                            retired={"n_retired": 0, "retired": []}, legacy=False)
    monkeypatch.setattr(h, "open_repo", lambda *a, **k: log.append(("open", a[1])) or repo)
    monkeypatch.setattr(h, "read_store_coordinate", lambda store, dim: state.existing)
    monkeypatch.setattr(h, "retire_moved_urls", lambda session, url_map, **k: log.append("retire") or state.retired)
    monkeypatch.setattr(h, "apply_write_plan", lambda session, vds, plan: log.append(("apply", plan.mode)))
    monkeypatch.setattr(h, "drop_legacy_source_url", lambda session: log.append("drop-legacy") or state.legacy)
    monkeypatch.setattr(h, "reconcile_granule_coords", lambda *a, **k: log.append("coords"))
    monkeypatch.setattr(h.xr, "open_zarr", lambda *a, **k: SimpleNamespace(sizes={"time": 3}, close=lambda: None))
    return state


def append(vds, **kwargs):
    return h._append_to_store("C", vds, "bucket", "prefix/", "s3://src/", object(), "time", "s3", **kwargs)


def test_a_new_granule_is_applied_reconciled_and_committed_once(store_env):
    assert append(times(3), url_map={3: "u3"}) == 1
    assert store_env.log == [
        ("open", "prefix/"), "drop-legacy", "retire", ("apply", "append"),
        ("commit", store_env.log[-1][1])]
    assert "append 1 new, 0 in-place" in store_env.log[-1][1]


def test_nothing_to_write_means_no_commit(store_env):
    assert append(times(), url_map={}) == 0
    assert not any(isinstance(e, tuple) and e[0] == "commit" for e in store_env.log)


def test_a_redelivered_granule_is_an_in_place_write(store_env):
    assert append(times(2), url_map={2: "u2"}) == 0
    assert ("apply", "region-only") in store_env.log
    assert "0 new, 1 in-place" in store_env.log[-1][1]


def test_a_retired_step_still_commits_even_when_there_is_nothing_new(store_env):
    store_env.retired = {"n_retired": 1, "retired": [1.0]}
    append(times(), url_map={5: "u"})
    assert store_env.log[-1][0] == "commit"
    assert "1 moved" in store_env.log[-1][1]
    assert not any(isinstance(e, tuple) and e[0] == "apply" for e in store_env.log)


def test_retirement_is_skipped_without_a_url_map(store_env):
    append(times(3))
    assert "retire" not in store_env.log


def test_a_legacy_source_url_array_is_dropped_and_committed_even_if_nothing_else_changes(store_env):
    store_env.legacy = True
    assert append(times()) == 0
    assert store_env.log[-1][0] == "commit"


def test_granule_coordinates_are_written_only_when_a_spec_is_given(store_env):
    append(times(3), url_map={3: "u"}, granule_coord_spec={"spec": 1})
    assert "coords" in store_env.log
    store_env.log.clear()
    append(times(3), url_map={3: "u"})
    assert "coords" not in store_env.log


def test_duplicate_incoming_coordinates_raise_before_anything_is_written(store_env):
    with pytest.raises(ValueError, match="duplicate"):
        append(times(3, 3), url_map={3: "u"})
    assert not any(isinstance(e, tuple) and e[0] in ("apply", "commit") for e in store_env.log)


# --------------------------------------------------------------------------- #
# append_to_collection
# --------------------------------------------------------------------------- #

@pytest.fixture()
def collection_env(monkeypatch):
    calls = []
    vds = SimpleNamespace(sizes={"time": 1}, vz=SimpleNamespace(rename_paths=lambda fn: SimpleNamespace(sizes={"time": 1})))
    monkeypatch.setattr(h, "build_vds", lambda urls, auth, **kw: calls.append(("build", list(urls), kw)) or (vds, "src-bucket"))
    monkeypatch.setattr(h, "url_map_from_vds", lambda v, concat_dim: {1: "s3://src-bucket/dir/a.nc"} if v is vds else {1: f"https://{h.DEFAULT_HTTPS_HOST}/src-bucket/dir/a.nc"})
    monkeypatch.setattr(h, "_append_to_store", lambda *a, **kw: calls.append(("store", a, kw)))
    monkeypatch.setattr(h, "stored_source_urls", lambda storage, dim: [])
    return calls


def store_calls(calls):
    return [c for c in calls if c[0] == "store"]


def test_both_stores_are_updated_with_matching_prefixes(collection_env):
    h.append_to_collection("MUR25-JPL-L4-GLOB-v04.2", ["s3://src-bucket/dir/a.nc"], "out-bucket", object())
    s3, https = store_calls(collection_env)
    assert s3[1][3] == "virtual_collections/MUR25-JPL-L4-GLOB-v04.2/MUR25-JPL-L4-GLOB-v04.2.icechunk_v2.s3/"
    assert https[1][3] == "virtual_collections/MUR25-JPL-L4-GLOB-v04.2/MUR25-JPL-L4-GLOB-v04.2.icechunk_v2.https/"
    assert s3[2]["vcc_url_prefix"] == "s3://src-bucket/"                                  # chunks resolved by S3
    assert https[2]["vcc_url_prefix"] == f"https://{h.DEFAULT_HTTPS_HOST}/src-bucket/"   # chunks resolved by HTTPS
    assert s3[2]["store_type"] == "s3" and https[2]["store_type"] == "https"


def test_the_https_store_gets_https_urls_in_its_url_map(collection_env):
    h.append_to_collection("MUR25-JPL-L4-GLOB-v04.2", ["s3://src-bucket/dir/a.nc"], "out-bucket", object())
    s3, https = store_calls(collection_env)
    assert s3[2]["url_map"] == {1: "s3://src-bucket/dir/a.nc"}
    assert https[2]["url_map"] == {1: f"https://{h.DEFAULT_HTTPS_HOST}/src-bucket/dir/a.nc"}


def test_a_store_prefix_override_is_applied_to_both_stores(collection_env):
    h.append_to_collection("C", ["s3://src-bucket/a.nc"], "out", object(), store_prefix_override="custom/x.s3/")
    s3, https = store_calls(collection_env)
    assert s3[1][3] == "custom/x.s3/" and https[1][3] == "custom/x.https/"


def test_repeated_urls_are_built_once(collection_env):
    h.append_to_collection("C", ["s3://b/a.nc", "s3://b/a.nc", "s3://b/c.nc"], "out", object())
    assert collection_env[0][1] == ["s3://b/a.nc", "s3://b/c.nc"]


def test_swot_settings_reach_the_builder_and_the_stores(collection_env):
    name = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_03.nc"
    h.append_to_collection(SWOT, [f"s3://src-bucket/{name}"], "out", object())
    build_kwargs = collection_env[0][2]
    assert build_kwargs["concat_dim"] == "granule" and build_kwargs["data_vars"] == "all"
    assert build_kwargs["open_kwargs"]["loadable_variables"] == ["num_lines", "num_pixels"]
    s3, https = store_calls(collection_env)
    assert s3[2]["granule_coord_spec"] is not None and s3[2]["identity_fn"] is not None
    assert https[2]["granule_coord_spec"] is not None


def test_swot_older_versions_than_the_stored_one_are_not_built(collection_env, monkeypatch):
    newer = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_05.nc"
    older = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_02.nc"
    monkeypatch.setattr(h, "stored_source_urls", lambda storage, dim: [f"s3://src-bucket/{newer}"])
    h.append_to_collection(SWOT, [f"s3://src-bucket/{older}"], "out", object())
    assert collection_env == []  # nothing built, nothing written


def test_non_swot_collections_get_no_granule_coordinates(collection_env):
    h.append_to_collection("MUR25-JPL-L4-GLOB-v04.2", ["s3://src-bucket/a.nc"], "out", object())
    s3, _ = store_calls(collection_env)
    assert s3[2]["granule_coord_spec"] is None and s3[2]["identity_fn"] is None
