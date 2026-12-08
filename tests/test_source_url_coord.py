"""icechunk_pipeline/source_url_coord.py: the step -> source URL bookkeeping.

These use zarr's in-memory store, so no Icechunk repository or AWS is needed.
"""

import tempfile

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from icechunk_pipeline import source_url_coord as suc
from podaac import collection_config as cc


def make_session(mapping, dim="time", var="v"):
    """A writable Icechunk session over a local repo.

    ``mapping`` is ``{coordinate value: url}``; the coordinate holds the sorted
    values and data variable ``var`` gets one virtual chunk per step pointing at
    its url. Values with a ``None`` url get a coordinate entry but no chunk.
    """
    if not isinstance(mapping, dict):  # a bare axis: coordinate only, no chunks
        mapping = {v: None for v in mapping}
    root_dir = tempfile.mkdtemp()
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer("s3://b/", icechunk.s3_store(region="us-west-2", anonymous=True)))
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(root_dir), config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials({"s3://b/": icechunk.s3_anonymous_credentials()}))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    values = sorted(mapping)
    coord = root.create_array(dim, shape=(len(values),), chunks=(1,), dtype="float64", dimension_names=(dim,))
    coord[:] = np.asarray(values, dtype="float64")
    root.create_array(var, shape=(len(values), 2), chunks=(1, 2), dtype="float32", dimension_names=(dim, "x"))
    for i, value in enumerate(values):
        if mapping[value] is not None:
            session.store.set_virtual_ref(f"{var}/c/{i}/0", mapping[value], offset=0, length=8)
    return session


# --------------------------------------------------------------------------- #
# read_source_url_map: the store's manifest is the source of truth
# --------------------------------------------------------------------------- #

def test_the_map_is_read_from_the_manifest_in_axis_order():
    session = make_session({30: "s3://b/g30.nc", 10: "s3://b/g10.nc", 20: "s3://b/g20.nc"})
    assert suc.read_source_url_map(session.store) == {
        10.0: "s3://b/g10.nc", 20.0: "s3://b/g20.nc", 30.0: "s3://b/g30.nc"}


def test_a_store_without_chunks_gives_an_empty_map():
    assert suc.read_source_url_map(make_session([1, 2]).store) == {}


def test_something_that_is_not_a_store_gives_an_empty_map():
    assert suc.read_source_url_map(object()) == {}


def test_the_map_sees_writes_made_earlier_in_the_same_uncommitted_session():
    session = make_session({1: "s3://b/a.nc"})
    root = zarr.open_group(session.store, mode="a")
    root["time"].resize((2,))
    root["time"][1] = 2.0
    root["v"].resize((2, 2))
    session.store.set_virtual_ref("v/c/1/0", "s3://b/b.nc", offset=0, length=8)
    assert suc.read_source_url_map(session.store) == {1.0: "s3://b/a.nc", 2.0: "s3://b/b.nc"}


def test_a_step_missing_from_one_array_is_covered_by_another():
    session = make_session({1: "s3://b/a.nc", 2: None}, var="v")
    root = zarr.open_group(session.store, mode="a")
    root.create_array("w", shape=(2, 2), chunks=(1, 2), dtype="float32", dimension_names=("time", "x"))
    session.store.set_virtual_ref("w/c/1/0", "s3://b/b.nc", offset=0, length=8)
    assert suc.read_source_url_map(session.store) == {1.0: "s3://b/a.nc", 2.0: "s3://b/b.nc"}


def test_arrays_that_disagree_about_a_steps_url_are_reported():
    session = make_session({1: "s3://b/a.nc"})
    root = zarr.open_group(session.store, mode="a")
    root.create_array("w", shape=(1, 2), chunks=(1, 2), dtype="float32", dimension_names=("time", "x"))
    session.store.set_virtual_ref("w/c/0/0", "s3://b/other.nc", offset=0, length=8)
    with pytest.raises(ValueError, match="ambiguous"):
        suc.read_source_url_map(session.store)


def test_native_arrays_such_as_derived_coordinates_are_not_mistaken_for_urls():
    session = make_session({1: "s3://b/a.nc"})
    root = zarr.open_group(session.store, mode="a")
    arr = root.create_array("cycle", shape=(1,), chunks=(1,), dtype="int32", dimension_names=("time",))
    arr[:] = [7]
    assert suc.read_source_url_map(session.store) == {1.0: "s3://b/a.nc"}


def test_arrays_with_several_steps_per_chunk_are_skipped():
    session = make_session({1: "s3://b/a.nc", 2: "s3://b/b.nc"})
    root = zarr.open_group(session.store, mode="a")
    root.create_array("coarse", shape=(2, 2), chunks=(2, 2), dtype="float32", dimension_names=("time", "x"))
    session.store.set_virtual_ref("coarse/c/0/0", "s3://b/both.nc", offset=0, length=8)
    assert suc.read_source_url_map(session.store) == {1.0: "s3://b/a.nc", 2.0: "s3://b/b.nc"}


def test_source_urls_for_values_answers_unknown_values_with_none():
    session = make_session({1: "s3://b/a.nc"})
    assert suc.source_urls_for_values(session.store, [1, 99]) == {1.0: "s3://b/a.nc", 99.0: None}


# --------------------------------------------------------------------------- #
# drop_legacy_source_url
# --------------------------------------------------------------------------- #

def test_a_legacy_source_url_array_is_removed():
    session = make_session({1: "s3://b/a.nc"})
    root = zarr.open_group(session.store, mode="a")
    root.create_array("source_url", shape=(1,), chunks=(1,), dtype=np.dtypes.StringDType(),
                      dimension_names=("time",))
    assert suc.drop_legacy_source_url(session) is True
    assert "source_url" not in zarr.open_group(session.store, mode="r")
    assert suc.drop_legacy_source_url(session) is False


# --------------------------------------------------------------------------- #
# reconcile_granule_coords
# --------------------------------------------------------------------------- #

SPEC = {
    "fn": lambda url: {"cycle": int(url.split("_")[1]), "filename": url.rsplit("/", 1)[-1]},
    "vars": {"cycle": (np.int32, {"long_name": "cycle"}), "filename": (np.dtypes.StringDType(), {})},
}


def test_granule_coords_are_derived_from_the_stored_urls():
    session = make_session({10: "s3://b/g_7_a.nc", 20: "s3://b/g_8_b.nc"}, dim="granule")
    summary = suc.reconcile_granule_coords(session, SPEC, concat_dim="granule")
    root = zarr.open_group(session.store, mode="r")
    assert root["cycle"][:].tolist() == [7, 8]
    assert [str(v) for v in root["filename"][:]] == ["g_7_a.nc", "g_8_b.nc"]
    assert summary == {"cycle": 2, "filename": 2}


def test_granule_coords_refuse_to_write_when_a_step_has_no_url():
    """A partial array would be silently misaligned, so fail before writing anything."""
    session = make_session({10: "s3://b/g_7_a.nc", 20: None}, dim="granule")
    with pytest.raises(ValueError, match="have no source URL"):
        suc.reconcile_granule_coords(session, SPEC, concat_dim="granule")
    assert "cycle" not in zarr.open_group(session.store, mode="r")


def test_granule_coords_for_swot_urls():
    name = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_03.nc"
    info = cc.parse_swot_l2_filename(name)
    session = make_session({info["start_seconds"]: "s3://b/" + name}, dim="granule")
    suc.reconcile_granule_coords(session, cc.GRANULE_COORD_SPECS["swot-l2"], concat_dim="granule")
    root = zarr.open_group(session.store, mode="r")
    assert root["cycle"][:].tolist() == [33] and root["ppass"][:].tolist() == [507]
    assert root["orbit"][:].tolist() == [info["start_seconds"]]
    assert [str(v) for v in root["filename"][:]] == [name]


# --------------------------------------------------------------------------- #
# retire_moved_urls (deletion is stubbed; Icechunk's reindexing is covered elsewhere)
# --------------------------------------------------------------------------- #

@pytest.fixture()
def deleted(monkeypatch):
    calls = []
    monkeypatch.setattr(suc, "delete_coordinates",
                        lambda session, values, dimension="time": calls.append((list(values), dimension)))
    return calls


def session_with_urls(mapping, dim="time"):
    return make_session(mapping, dim=dim)


def test_no_stored_urls_means_nothing_to_retire(deleted):
    session = make_session([1, 2])
    assert suc.retire_moved_urls(session, {1: "s3://b/u"}) == {"retired": [], "n_retired": 0}
    assert deleted == []


def test_same_url_at_a_new_time_retires_the_old_step(deleted):
    session = session_with_urls({1: "s3://b/uA", 2: "s3://b/uB"})
    result = suc.retire_moved_urls(session, {5: "s3://b/uA"})
    assert result["n_retired"] == 1 and result["retired"] == [1.0]
    assert deleted == [([1.0], "time")]


def test_same_url_at_the_same_time_is_a_plain_overwrite(deleted):
    session = session_with_urls({1: "s3://b/uA", 2: "s3://b/uB"})
    assert suc.retire_moved_urls(session, {1: "s3://b/uA"})["n_retired"] == 0
    assert deleted == []


def test_an_unrelated_url_retires_nothing(deleted):
    session = session_with_urls({1: "s3://b/uA"})
    assert suc.retire_moved_urls(session, {9: "s3://b/uZ"})["n_retired"] == 0
    assert deleted == []


def test_identity_function_retires_a_new_version_with_a_new_filename(deleted):
    """Granule identity (not exact URL) decides what counts as the same granule."""
    session = session_with_urls({1: "s3://b/pass7_v1", 2: "s3://b/pass8_v1"})
    identity = lambda url: url.rsplit("/", 1)[-1].split("_")[0]  # noqa: E731
    result = suc.retire_moved_urls(session, {9: "s3://b/pass7_v2"}, identity_fn=identity)
    assert result["retired"] == [1.0]
    assert deleted == [([1.0], "time")]


def test_blank_stored_urls_are_never_matched(deleted):
    """Two unknown (blank) URLs must not be mistaken for the same granule."""
    session = make_session({1: None, 2: "s3://b/B.nc"})   # step 1 has no chunk
    result = suc.retire_moved_urls(session, {7: ""})     # an incoming blank at another time
    assert result["n_retired"] == 0
    assert deleted == []


# --------------------------------------------------------------------------- #
# select_granule_versions / stored_source_urls
# --------------------------------------------------------------------------- #

def swot(counter, ppass=2, start="20250510T002800"):
    return (f"s3://b/SWOT_L2_LR_SSH_Expert_001_{ppass:03d}_{start}_{start[:9]}235959_PID0_{counter:02d}.nc")


SWOT_SPEC = cc.GRANULE_IDENTITY_SPECS["swot-l2"]


def test_select_versions_keeps_the_newest_in_the_batch():
    assert suc.select_granule_versions([swot(1), swot(3), swot(2)], SWOT_SPEC, []) == [swot(3)]


def test_select_versions_skips_anything_older_than_the_stored_version():
    kept = suc.select_granule_versions([swot(2), swot(5, ppass=3)], SWOT_SPEC, [swot(4)])
    assert kept == [swot(5, ppass=3)]


def test_select_versions_keeps_a_redelivery_of_the_stored_version():
    assert suc.select_granule_versions([swot(4)], SWOT_SPEC, [swot(4)]) == [swot(4)]


def test_stored_source_urls_is_empty_when_the_repo_cannot_be_opened(monkeypatch):
    def fail(storage):
        raise RuntimeError("no such repo")

    import icechunk
    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(fail))
    assert suc.stored_source_urls(object()) == []


# --------------------------------------------------------------------------- #
# url_map_from_vds: the checks that run before any manifest is read
# --------------------------------------------------------------------------- #

def test_duplicate_coordinate_values_are_reported_as_duplicates():
    vds = xr.Dataset(coords={"granule": [1, 1, 2]})
    with pytest.raises(ValueError, match="duplicate value"):
        suc.url_map_from_vds(vds, concat_dim="granule")


def test_a_missing_dimension_is_reported():
    with pytest.raises(ValueError, match="no 'granule' dimension"):
        suc.url_map_from_vds(xr.Dataset({"v": ("x", [1, 2])}), concat_dim="granule")


def test_a_dataset_without_chunk_references_is_reported():
    vds = xr.Dataset({"v": ("granule", [1.0, 2.0])}, coords={"granule": [1, 2]})
    with pytest.raises(ValueError, match="No manifest-backed variable"):
        suc.url_map_from_vds(vds, concat_dim="granule")
