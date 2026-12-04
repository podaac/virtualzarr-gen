"""
Local end-to-end test of the SWOT L2 (`granule` concat dim) recipe.

Writes small, SWOT-shaped netCDF4/HDF5 files with h5py and builds them with the
SWOT_L2_LR_SSH_EXPERT_D collection config, the same way generation and append do.
Then it checks:

* the `granule` coordinate is the granule start time (seconds since 2000-01-01),
* orbit / cycle / ppass / filename are derived from source_url and decode,
* a tail append, an out-of-order insert and a re-delivery keep the axis sorted,
  each derived coordinate stays aligned with its granule, and the virtual data
  still reads back from the right file.

No network or Earthdata access is needed.
"""


import h5py
import icechunk
import numpy as np
import pytest
import virtualizarr as vz
import xarray as xr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import LocalStore

from icechunk_pipeline.icechunk_append import (
    apply_write_plan,
    build_write_plan,
    delete_coordinates,
    read_store_coordinate,
)
from icechunk_pipeline.source_url_coord import (
    read_source_url_map,
    reconcile_granule_coords,
    reconcile_source_urls,
    retire_moved_urls,
    select_granule_versions,
    url_map_from_vds,
)
from podaac.collection_config import (
    get_collection_config,
    get_granule_coord_spec,
    get_granule_identity_spec,
    get_preprocess_fn,
    latest_versions,
    parse_swot_l2_filename,
    virtual_open_kwargs,
)

COLLECTION = "SWOT_L2_LR_SSH_EXPERT_D"
N_LINES, N_PIXELS = 5, 3

# (cycle, pass, start) -- deliberately not in time order across the batches.
GRANULES = {
    "a": (1, 2, "20250510T002800"),
    "b": (1, 3, "20250510T011900"),
    "c": (1, 4, "20250510T021000"),
    "d": (1, 5, "20250510T030100"),
}


def _fname(cycle, ppass, start, counter=1):
    return (f"SWOT_L2_LR_SSH_Expert_{cycle:03d}_{ppass:03d}_{start}_"
            f"{start[:9]}235959_PID0_{counter:02d}.nc")


def _write_granule(path, fill):
    """A tiny netCDF4-style file: two dimension scales plus SWOT-like variables."""
    with h5py.File(path, "w") as f:
        for name, size in (("num_lines", N_LINES), ("num_pixels", N_PIXELS)):
            d = f.create_dataset(name, data=np.arange(size, dtype="int32"))
            d.make_scale(name)

        def var(name, data, dims, **attrs):
            ds = f.create_dataset(name, data=data, chunks=data.shape)
            for i, dim in enumerate(dims):
                ds.dims[i].attach_scale(f[dim])
            for k, v in attrs.items():
                ds.attrs[k] = v
            return ds

        shape = (N_LINES, N_PIXELS)
        var("latitude", np.full(shape, fill, "f8"), ("num_lines", "num_pixels"))
        var("longitude", np.full(shape, fill + 100, "f8"), ("num_lines", "num_pixels"))
        var("ssh_karin", np.full(shape, fill, "f8"), ("num_lines", "num_pixels"),
            coordinates="longitude latitude")
        var("time", np.arange(N_LINES, dtype="f8") + fill, ("num_lines",),
            units="seconds since 2000-01-01 00:00:00.0")
        pol = f.create_dataset("polarization_karin", data=np.array([b"H", b"V"]))
        pol.attrs["long_name"] = "polarization"
        f.attrs["title"] = "synthetic SWOT"


@pytest.fixture()
def granule_dir(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    paths = {}
    for i, (key, spec) in enumerate(GRANULES.items()):
        p = data / _fname(*spec)
        _write_granule(p, fill=float(i + 1))
        paths[key] = p
    return data, paths


def _build_vds(urls, registry, config):
    return vz.open_virtual_mfdataset(
        urls=urls,
        registry=registry,
        decode_times=False,
        combine="nested",
        concat_dim=config["concat_dim"],
        data_vars=config["data_vars"],
        coords=config["coords"],
        compat="override",
        preprocess=get_preprocess_fn(config),
        **virtual_open_kwargs(config),
    )


def _write(repo, vds, config, spec):
    """One commit through the append pipeline's real plan / reconcile path."""
    dim = config["concat_dim"]
    session = repo.writable_session("main")
    plan = build_write_plan(vds, read_store_coordinate(session.store, dim), dim)
    apply_write_plan(session, vds, plan)
    reconcile_source_urls(session, url_map_from_vds(vds, dim), concat_dim=dim)
    reconcile_granule_coords(session, spec, concat_dim=dim)
    session.commit(f"{plan.mode}")
    return plan


def _open(repo, data_dir, decode=True):
    session = repo.readonly_session("main")
    return xr.open_zarr(session.store, consolidated=False, decode_times=decode)


def test_parse_swot_l2_filename():
    info = parse_swot_l2_filename(
        "s3://b/SWOT_L2_LR_SSH_Expert_012_345_20250510T002800_20250510T011926_PID0_01.nc"
    )
    assert info["cycle"] == 12 and info["ppass"] == 345
    assert np.datetime64("2000-01-01") + np.timedelta64(info["start_seconds"], "s") \
        == np.datetime64("2025-05-10T00:28:00")
    with pytest.raises(ValueError):
        parse_swot_l2_filename("MUR25_20250510.nc")


def test_generate_then_append_insert_redeliver(granule_dir, tmp_path):
    data_dir, paths = granule_dir
    config = get_collection_config(COLLECTION)
    spec = get_granule_coord_spec(config)
    dim = config["concat_dim"]
    assert dim == "granule"

    prefix = f"file://{data_dir}/"
    registry = ObjectStoreRegistry({prefix: LocalStore(prefix=str(data_dir))})
    url = {k: f"file://{p}" for k, p in paths.items()}

    repo_config = icechunk.RepositoryConfig.default()
    repo_config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(data_dir)))
    )
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "store")), repo_config,
        authorize_virtual_chunk_access={prefix: icechunk.credentials.LocalFileSystemAccess},
    )

    # 1. "Generation": granules b and c.
    vds = _build_vds([url["b"], url["c"]], registry, config)
    assert "polarization_karin" not in vds.variables
    assert vds["latitude"].dims == ("granule", "num_lines", "num_pixels")
    assert _write(repo, vds, config, spec).mode == "append"

    # 2. Tail append (d), then out-of-order insert (a), then re-deliver (c).
    assert _write(repo, _build_vds([url["d"]], registry, config), config, spec).mode == "append"
    assert _write(repo, _build_vds([url["a"]], registry, config), config, spec).mode == "insert"
    plan = _write(repo, _build_vds([url["c"]], registry, config), config, spec)
    assert plan.mode == "region-only" and plan.n_region == 1

    # Raw axis is sorted, unique, and matches the filename start times.
    raw = _open(repo, data_dir, decode=False)
    expected_starts = [parse_swot_l2_filename(paths[k])["start_seconds"] for k in "abcd"]
    assert raw["granule"].values.tolist() == expected_starts
    assert raw["orbit"].values.tolist() == expected_starts

    ds = _open(repo, data_dir)
    assert ds.sizes["granule"] == 4
    assert np.issubdtype(ds["granule"].dtype, np.datetime64)
    assert ds["orbit"].values[0] == np.datetime64("2025-05-10T00:28:00")
    assert ds["filename"].values.tolist() == [paths[k].name for k in "abcd"]
    assert ds["cycle"].values.tolist() == [1, 1, 1, 1]
    assert ds["ppass"].values.tolist() == [2, 3, 4, 5]

    # Virtual data follows its granule through the insert: file i holds i+1.
    fills = {"a": 1.0, "b": 2.0, "c": 3.0, "d": 4.0}
    ssh = ds["ssh_karin"].load()
    lat = ds["latitude"].load()
    for i, k in enumerate("abcd"):
        assert float(ssh.isel(granule=i).mean()) == fills[k]
        assert float(lat.isel(granule=i).mean()) == fills[k]

    # The reader-script pattern: subset by filename.
    # isel, not where(drop=True): where() would fill the string coords with NaN.
    mask = ds.filename.isin([paths["b"].name, paths["d"].name]).values
    subset = ds.isel(granule=np.flatnonzero(mask))
    assert subset.sizes["granule"] == 2

    # 3. Delete granule b (the retire / delete path): everything shifts together.
    session = repo.writable_session("main")
    delete_coordinates(session, [expected_starts[1]], dimension=dim)
    reconcile_source_urls(session, {}, concat_dim=dim)
    reconcile_granule_coords(session, spec, concat_dim=dim)
    session.commit("delete b")
    ds = _open(repo, data_dir)
    assert ds["filename"].values.tolist() == [paths[k].name for k in "acd"]
    assert [float(ds["ssh_karin"].isel(granule=i).mean()) for i in range(3)] == [1.0, 3.0, 4.0]


def test_latest_versions_keeps_newest_per_pass():
    spec = get_granule_identity_spec(get_collection_config(COLLECTION))
    urls = [
        "s3://b/" + _fname(1, 2, "20250510T002800", 1),
        "s3://b/" + _fname(1, 3, "20250510T011900", 1),
        "s3://b/" + _fname(1, 2, "20250510T002500", 3),  # newest, shifted start
        "s3://b/" + _fname(1, 2, "20250510T002800", 2),
    ]
    kept, dropped = latest_versions(urls, spec)
    assert kept == [urls[1], urls[2]]
    assert sorted(dropped) == sorted([urls[0], urls[3]])


def _repo(data_dir, store_dir):
    prefix = f"file://{data_dir}/"
    repo_config = icechunk.RepositoryConfig.default()
    repo_config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(data_dir)))
    )
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(store_dir)), repo_config,
        authorize_virtual_chunk_access={prefix: icechunk.credentials.LocalFileSystemAccess},
    )
    registry = ObjectStoreRegistry({prefix: LocalStore(prefix=str(data_dir))})
    return repo, registry


def _append_like_lambda(repo, registry, urls, config):
    """The append flow: pick versions, retire superseded steps, plan, write."""
    dim = config["concat_dim"]
    identity = get_granule_identity_spec(config)
    session = repo.writable_session("main")
    stored = list(read_source_url_map(session.store, dim).values())
    urls = select_granule_versions(urls, identity, stored)
    if not urls:
        return None
    vds = _build_vds(urls, registry, config)
    url_map = url_map_from_vds(vds, dim)
    retired = retire_moved_urls(session, url_map, concat_dim=dim, identity_fn=identity["key"])
    plan = build_write_plan(vds, read_store_coordinate(session.store, dim), dim)
    apply_write_plan(session, vds, plan)
    reconcile_source_urls(session, url_map, concat_dim=dim)
    reconcile_granule_coords(session, get_granule_coord_spec(config), concat_dim=dim)
    session.commit("append")
    return plan, retired


def test_reprocessed_versions_on_append(tmp_path):
    """A newer version with a shifted start retires the old step; a late older
    version is skipped; one batch carrying two versions keeps only the newest."""
    config = get_collection_config(COLLECTION)
    data = tmp_path / "data"
    data.mkdir()
    files = {
        "p2_v1": _fname(1, 2, "20250510T002800", 1),
        "p3_v1": _fname(1, 3, "20250510T011900", 1),
        "p2_v2": _fname(1, 2, "20250510T002500", 2),   # start shifted earlier
        "p3_v2": _fname(1, 3, "20250510T011900", 2),   # same start
        "p3_v3": _fname(1, 3, "20250510T011900", 3),
    }
    fills = {k: float(i + 1) for i, k in enumerate(files)}
    url = {}
    for k, name in files.items():
        _write_granule(data / name, fill=fills[k])
        url[k] = f"file://{data / name}"
    repo, registry = _repo(data, tmp_path / "store")

    _append_like_lambda(repo, registry, [url["p2_v1"], url["p3_v1"]], config)

    # v2 of pass 2 with a shifted start: old step retired, not duplicated.
    _, retired = _append_like_lambda(repo, registry, [url["p2_v2"]], config)
    assert retired["n_retired"] == 1

    # One batch with two versions of pass 3: only v3 is written, in place.
    plan, _ = _append_like_lambda(repo, registry, [url["p3_v2"], url["p3_v3"]], config)
    assert plan.mode == "region-only"

    # A late v1 of pass 2 must not replace v2.
    assert _append_like_lambda(repo, registry, [url["p2_v1"]], config) is None

    ds = _open(repo, data)
    assert ds["filename"].values.tolist() == [files["p2_v2"], files["p3_v3"]]
    assert [float(ds["ssh_karin"].isel(granule=i).mean()) for i in range(2)] == \
        [fills["p2_v2"], fills["p3_v3"]]
    assert ds["ppass"].values.tolist() == [2, 3]
