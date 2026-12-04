"""icechunk_pipeline/source_url_coord.py: the step -> source URL bookkeeping.

These use zarr's in-memory store, so no Icechunk repository or AWS is needed.
"""

from types import SimpleNamespace

import numpy as np
import pytest
import xarray as xr
import zarr

from icechunk_pipeline import source_url_coord as suc
from podaac import collection_config as cc


def make_session(axis, dim="time"):
    """A fake session whose store holds a coordinate array with the given values."""
    store = zarr.storage.MemoryStore()
    root = zarr.open_group(store, mode="w")
    arr = root.create_array(dim, shape=(len(axis),), chunks=(1,), dtype="float64", dimension_names=(dim,))
    arr[:] = np.asarray(axis, dtype="float64")
    return SimpleNamespace(store=store)


def read_urls(session):
    root = zarr.open_group(session.store, mode="r")
    return [str(u) for u in np.asarray(root[suc.SOURCE_URL_VAR][:])]


# --------------------------------------------------------------------------- #
# read_source_url_map / reconcile_source_urls
# --------------------------------------------------------------------------- #

def test_reading_a_store_with_no_source_urls_gives_an_empty_map():
    assert suc.read_source_url_map(make_session([1, 2]).store) == {}


def test_reading_something_that_is_not_a_store_gives_an_empty_map():
    assert suc.read_source_url_map(object()) == {}


def test_reconcile_creates_source_url_in_the_order_of_the_axis():
    session = make_session([10, 20, 30])
    result = suc.reconcile_source_urls(session, {30: "u30", 10: "u10", 20: "u20"})
    assert read_urls(session) == ["u10", "u20", "u30"]
    assert result["n_steps"] == 3 and result["n_missing"] == 0 and result["n_written"] == 3
    assert suc.read_source_url_map(session.store) == {10.0: "u10", 20.0: "u20", 30.0: "u30"}


def test_reconcile_marks_unknown_steps_as_blank():
    session = make_session([1, 2, 3])
    result = suc.reconcile_source_urls(session, {2: "u2"})
    assert read_urls(session) == ["", "u2", ""]
    assert result["n_missing"] == 2


def test_reconcile_lets_new_urls_overwrite_old_ones():
    session = make_session([1, 2])
    suc.reconcile_source_urls(session, {1: "old1", 2: "old2"})
    suc.reconcile_source_urls(session, {2: "new2"})
    assert read_urls(session) == ["old1", "new2"]


def test_reconcile_only_writes_the_chunks_that_changed():
    """Rewriting every chunk each commit would make storage grow with history."""
    session = make_session([1, 2, 3])
    assert suc.reconcile_source_urls(session, {1: "a", 2: "b", 3: "c"})["n_written"] == 3
    assert suc.reconcile_source_urls(session, {1: "a", 2: "b", 3: "c"})["n_written"] == 0
    assert suc.reconcile_source_urls(session, {2: "b2"})["n_written"] == 1


def test_reconcile_follows_a_growing_axis():
    session = make_session([1, 2])
    suc.reconcile_source_urls(session, {1: "a", 2: "b"})
    root = zarr.open_group(session.store, mode="a")
    root["time"].resize((3,))
    root["time"][2] = 3.0
    result = suc.reconcile_source_urls(session, {3: "c"})
    assert read_urls(session) == ["a", "b", "c"]
    assert result["n_written"] == 1  # only the new tail


def test_reconcile_requires_the_coordinate_to_exist():
    store = zarr.storage.MemoryStore()
    zarr.open_group(store, mode="w")
    with pytest.raises(ValueError, match="no materialized 'time' coordinate"):
        suc.reconcile_source_urls(SimpleNamespace(store=store), {1: "a"})


# --------------------------------------------------------------------------- #
# _write_aligned_array
# --------------------------------------------------------------------------- #

def test_write_aligned_array_creates_chunk_size_one_arrays():
    store = zarr.storage.MemoryStore()
    root = zarr.open_group(store, mode="w")
    written = suc._write_aligned_array(root, "cycle", [1, 2, 3], "granule", np.int32,
                                       attributes={"long_name": "cycle number"})
    arr = root["cycle"]
    assert written == 3
    assert arr.chunks == (1,)
    assert arr.metadata.dimension_names == ("granule",)
    assert arr.attrs["long_name"] == "cycle number"
    assert arr[:].tolist() == [1, 2, 3]


def test_write_aligned_array_shrinks_when_steps_are_removed():
    root = zarr.open_group(zarr.storage.MemoryStore(), mode="w")
    suc._write_aligned_array(root, "cycle", [1, 2, 3], "granule", np.int32)
    suc._write_aligned_array(root, "cycle", [1, 3], "granule", np.int32)
    assert root["cycle"][:].tolist() == [1, 3]


# --------------------------------------------------------------------------- #
# reconcile_granule_coords
# --------------------------------------------------------------------------- #

SPEC = {
    "fn": lambda url: {"cycle": int(url.split("_")[1]), "filename": url.rsplit("/", 1)[-1]},
    "vars": {"cycle": (np.int32, {"long_name": "cycle"}), "filename": (np.dtypes.StringDType(), {})},
}


def test_granule_coords_are_derived_from_the_stored_urls():
    session = make_session([10, 20], dim="granule")
    suc.reconcile_source_urls(session, {10: "s3://b/g_7_a.nc", 20: "s3://b/g_8_b.nc"}, concat_dim="granule")
    summary = suc.reconcile_granule_coords(session, SPEC, concat_dim="granule")
    root = zarr.open_group(session.store, mode="r")
    assert root["cycle"][:].tolist() == [7, 8]
    assert [str(v) for v in root["filename"][:]] == ["g_7_a.nc", "g_8_b.nc"]
    assert summary == {"cycle": 2, "filename": 2}


def test_granule_coords_refuse_to_write_when_a_step_has_no_url():
    """A partial array would be silently misaligned, so fail before writing anything."""
    session = make_session([10, 20], dim="granule")
    suc.reconcile_source_urls(session, {10: "s3://b/g_7_a.nc"}, concat_dim="granule")
    with pytest.raises(ValueError, match="have no source_url"):
        suc.reconcile_granule_coords(session, SPEC, concat_dim="granule")
    assert "cycle" not in zarr.open_group(session.store, mode="r")


def test_granule_coords_for_swot_urls():
    name = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_03.nc"
    info = cc.parse_swot_l2_filename(name)
    session = make_session([info["start_seconds"]], dim="granule")
    suc.reconcile_source_urls(session, {info["start_seconds"]: "s3://b/" + name}, concat_dim="granule")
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
    session = make_session(sorted(mapping), dim=dim)
    suc.reconcile_source_urls(session, mapping, concat_dim=dim)
    return session


def test_no_stored_urls_means_nothing_to_retire(deleted):
    session = make_session([1, 2])
    assert suc.retire_moved_urls(session, {1: "u"}) == {"retired": [], "n_retired": 0}
    assert deleted == []


def test_same_url_at_a_new_time_retires_the_old_step(deleted):
    session = session_with_urls({1: "uA", 2: "uB"})
    result = suc.retire_moved_urls(session, {5: "uA"})
    assert result["n_retired"] == 1 and result["retired"] == [1.0]
    assert deleted == [([1.0], "time")]


def test_same_url_at_the_same_time_is_a_plain_overwrite(deleted):
    session = session_with_urls({1: "uA", 2: "uB"})
    assert suc.retire_moved_urls(session, {1: "uA"})["n_retired"] == 0
    assert deleted == []


def test_an_unrelated_url_retires_nothing(deleted):
    session = session_with_urls({1: "uA"})
    assert suc.retire_moved_urls(session, {9: "uZ"})["n_retired"] == 0
    assert deleted == []


def test_identity_function_retires_a_new_version_with_a_new_filename(deleted):
    """Granule identity (not exact URL) decides what counts as the same granule."""
    session = session_with_urls({1: "pass7_v1", 2: "pass8_v1"})
    identity = lambda url: url.split("_")[0]  # noqa: E731
    result = suc.retire_moved_urls(session, {9: "pass7_v2"}, identity_fn=identity)
    assert result["retired"] == [1.0]
    assert deleted == [([1.0], "time")]


def test_blank_stored_urls_are_never_matched(deleted):
    """Two unknown (blank) URLs must not be mistaken for the same granule."""
    session = make_session([1, 2])
    suc.reconcile_source_urls(session, {2: "uB"})        # step 1 stays blank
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
