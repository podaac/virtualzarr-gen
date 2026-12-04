"""podaac/generate_vds_icechunk.py: the pieces around the heavy Dask/virtualizarr work."""

import sys
from types import SimpleNamespace

import pytest

from podaac import generate_vds_icechunk as gen

# --------------------------------------------------------------------------- #
# Dates
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("value, valid", [
    ("2025-01-01", True), ("1-1-2022", True), (None, False), ("None", False), ("", False),
])
def test_is_valid_date(value, valid):
    assert gen.is_valid_date(value) is valid


def test_get_temporal_range():
    assert gen.get_temporal_range(None, None) is None
    assert gen.get_temporal_range("None", "") is None
    assert gen.get_temporal_range("2025-01-01", None) == ("2025-01-01", None)
    assert gen.get_temporal_range(None, "2025-02-01") == (None, "2025-02-01")
    assert gen.get_temporal_range("2025-01-01", "2025-02-01") == ("2025-01-01", "2025-02-01")


QUERY = ("2025-05-06", "2027-01-01")


def test_clip_leaves_a_query_alone_when_no_dates_are_given():
    assert gen._clip_temporal(QUERY, None) == ("2025-05-06T00:00:00", "2027-01-01T00:00:00")


def test_clip_narrows_a_query_to_the_requested_dates():
    assert gen._clip_temporal(QUERY, ("2025-05-10", "2025-05-11")) == \
        ("2025-05-10T00:00:00", "2025-05-11T00:00:00")


def test_clip_never_widens_a_query():
    assert gen._clip_temporal(QUERY, ("2020-01-01", "2030-01-01")) == \
        ("2025-05-06T00:00:00", "2027-01-01T00:00:00")


def test_clip_handles_a_one_sided_range():
    assert gen._clip_temporal(QUERY, ("2025-05-10", None)) == ("2025-05-10T00:00:00", "2027-01-01T00:00:00")
    assert gen._clip_temporal(QUERY, (None, "2025-06-01")) == ("2025-05-06T00:00:00", "2025-06-01T00:00:00")


def test_clip_returns_none_when_the_ranges_do_not_overlap():
    assert gen._clip_temporal(("2023-07-26", "2025-04-08"), ("2025-05-10", "2025-05-11")) is None


def test_clip_accepts_other_date_formats():
    assert gen._clip_temporal(QUERY, ("5-10-2025", "5-11-2025")) == ("2025-05-10T00:00:00", "2025-05-11T00:00:00")


# --------------------------------------------------------------------------- #
# Searching
# --------------------------------------------------------------------------- #

@pytest.fixture()
def searches(monkeypatch):
    calls = []

    def fake_search(**kwargs):
        calls.append(kwargs)
        return [f"granule-{len(calls)}"]

    monkeypatch.setattr(gen.earthaccess, "search_data", fake_search)
    return calls


def test_a_plain_collection_is_searched_by_short_name(searches):
    assert gen.search_granules("MUR25-JPL-L4-GLOB-v04.2", None) == ["granule-1"]
    assert searches == [{"short_name": "MUR25-JPL-L4-GLOB-v04.2"}]


def test_a_plain_collection_with_dates_is_searched_with_them(searches):
    gen.search_granules("MUR25-JPL-L4-GLOB-v04.2", ("2025-01-01", "2025-02-01"))
    assert searches == [{"short_name": "MUR25-JPL-L4-GLOB-v04.2", "temporal": ("2025-01-01", "2025-02-01")}]


def test_swot_runs_both_its_special_queries_over_the_full_record(searches):
    results = gen.search_granules("SWOT_L2_LR_SSH_EXPERT_D", None)
    assert len(searches) == 2 and results == ["granule-1", "granule-2"]
    assert {c["granule_name"] for c in searches} == {
        "SWOT_L2_LR_SSH_EXPERT*PGD*.nc", "SWOT_L2_LR_SSH_EXPERT*PID*.nc"}
    assert all(c["short_name"] == "SWOT_L2_LR_SSH_EXPERT_D" for c in searches)


def test_swot_dates_narrow_the_special_queries_and_skip_the_ones_outside(searches):
    gen.search_granules("SWOT_L2_LR_SSH_EXPERT_D", ("2025-05-10", "2025-05-11"))
    assert len(searches) == 1  # the PGD range ends 2025-04-08
    assert searches[0]["granule_name"] == "SWOT_L2_LR_SSH_EXPERT*PID*.nc"
    assert searches[0]["temporal"] == ("2025-05-10T00:00:00", "2025-05-11T00:00:00")


def test_swot_with_dates_outside_every_range_searches_nothing(searches):
    assert gen.search_granules("SWOT_L2_LR_SSH_EXPERT_D", ("2025-04-20", "2025-04-25")) == []
    assert searches == []


# --------------------------------------------------------------------------- #
# Writing the store
# --------------------------------------------------------------------------- #

class FakeStore:
    def __init__(self, events):
        self.events = events

    def sync_clear(self):
        self.events.append("clear")


class FakeSession:
    def __init__(self, events):
        self.events = events
        self.store = FakeStore(events)

    def commit(self, message):
        self.events.append(("commit", message))
        return "snapshot-id"


class FakeRepo:
    def __init__(self, events):
        self.events = events
        self.session = FakeSession(events)

    def writable_session(self, branch):
        assert branch == "main"
        return self.session


def make_vds(events):
    return SimpleNamespace(virtualize=SimpleNamespace(to_icechunk=lambda store: events.append("write")))


@pytest.fixture()
def reconciles(monkeypatch):
    events = []
    monkeypatch.setattr(gen, "reconcile_source_urls",
                        lambda session, url_map, concat_dim: events.append(("urls", dict(url_map), concat_dim)))
    monkeypatch.setattr(gen, "reconcile_granule_coords",
                        lambda session, spec, concat_dim: events.append(("coords", spec, concat_dim)))
    return events


def test_a_fresh_snapshot_clears_writes_reconciles_then_commits_once(reconciles):
    repo = FakeRepo(reconciles)
    result = gen._write_fresh_snapshot(repo, make_vds(reconciles), {1: "u1"}, "time", "msg",
                                       granule_coord_spec={"spec": True})
    assert result == "snapshot-id"
    assert reconciles == [
        "clear", "write", ("urls", {1: "u1"}, "time"), ("coords", {"spec": True}, "time"), ("commit", "msg")]


def test_a_fresh_snapshot_skips_the_optional_steps_when_not_needed(reconciles):
    repo = FakeRepo(reconciles)
    gen._write_fresh_snapshot(repo, make_vds(reconciles), None, "time", "msg")
    assert reconciles == ["clear", "write", ("commit", "msg")]


def test_open_or_create_repo_saves_the_config(monkeypatch):
    calls = []

    class Repo:
        def save_config(self):
            calls.append("save_config")

    monkeypatch.setattr(gen.icechunk.Repository, "open_or_create",
                        staticmethod(lambda storage, config: calls.append(("open_or_create", storage, config)) or Repo()))
    repo = gen._open_or_create_repo("storage", "config")
    assert isinstance(repo, Repo)
    assert calls == [("open_or_create", "storage", "config"), "save_config"]


# --------------------------------------------------------------------------- #
# Command line
# --------------------------------------------------------------------------- #

@pytest.fixture()
def run_cli(monkeypatch):
    captured = {}
    monkeypatch.setattr(gen, "main", lambda *args, **kwargs: captured.update(args=args, kwargs=kwargs))

    def run(*argv):
        monkeypatch.setattr(sys, "argv", ["generate-vds-icechunk", *argv])
        gen.cli()
        return captured

    return run


def test_cli_passes_the_collection_and_bucket_through(run_cli):
    out = run_cli("--collection", "MUR25-JPL-L4-GLOB-v04.2", "--output-bucket", "my-bucket")
    assert out["args"][0] == "MUR25-JPL-L4-GLOB-v04.2"
    assert out["args"][4] == "my-bucket"
    assert out["kwargs"]["data_vars"] is None  # leave it to the collection config


def test_cli_splits_a_data_var_list_but_keeps_minimal(run_cli):
    assert run_cli("--collection", "C", "--output-bucket", "b", "--data-vars", "a, b ,c")["kwargs"]["data_vars"] == ["a", "b", "c"]
    assert run_cli("--collection", "C", "--output-bucket", "b", "--data-vars", "minimal")["kwargs"]["data_vars"] == "minimal"


def test_cli_reads_the_bucket_from_the_environment(run_cli, monkeypatch):
    monkeypatch.setenv("OUTPUT_BUCKET", "env-bucket")
    # the parser default is read when the parser is built, i.e. inside cli()
    assert run_cli("--collection", "C")["args"][4] == "env-bucket"


def test_cli_requires_an_output_bucket(run_cli, monkeypatch):
    monkeypatch.delenv("OUTPUT_BUCKET", raising=False)
    with pytest.raises(SystemExit):
        run_cli("--collection", "C")


def test_cli_requires_a_collection(run_cli):
    with pytest.raises(SystemExit):
        run_cli("--output-bucket", "b")


def test_cli_only_offers_the_registered_preprocess_functions(run_cli):
    with pytest.raises(SystemExit):
        run_cli("--collection", "C", "--output-bucket", "b", "--preprocess", "no-such-function")
    assert run_cli("--collection", "C", "--output-bucket", "b",
                   "--preprocess", "expand-time-dim")["kwargs"]["preprocess"] == "expand-time-dim"
