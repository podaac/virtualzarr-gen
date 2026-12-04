"""podaac/collection_config.py: the single source of truth for per-collection settings."""

import numpy as np
import pytest
import xarray as xr

from podaac import collection_config as cc

SWOT = "SWOT_L2_LR_SSH_EXPERT_D"
SWOT_NAME = "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831_20250606T002000_PID0_03.nc"


# --------------------------------------------------------------------------- #
# Hosts, URLs and store prefixes
# --------------------------------------------------------------------------- #

def test_swot_buckets_use_the_swot_archive_host():
    assert cc.https_host_for_bucket("podaac-swot-ops-cumulus-protected") == "archive.swot.podaac.earthdata.nasa.gov"


def test_other_buckets_use_the_default_host():
    assert cc.https_host_for_bucket("podaac-ops-cumulus-protected") == cc.DEFAULT_HTTPS_HOST


def test_credentials_endpoint_follows_the_bucket_host():
    assert cc.credentials_endpoint_for_bucket("podaac-swot-ops-cumulus-protected") == \
        "https://archive.swot.podaac.earthdata.nasa.gov/s3credentials"
    assert cc.credentials_endpoint_for_bucket("some-bucket") == \
        f"https://{cc.DEFAULT_HTTPS_HOST}/s3credentials"


def test_s3_to_http_url_rewrites_the_scheme_and_host():
    assert cc.s3_to_http_url("s3://podaac-ops-cumulus-protected/MUR/a.nc") == \
        f"https://{cc.DEFAULT_HTTPS_HOST}/podaac-ops-cumulus-protected/MUR/a.nc"
    assert cc.s3_to_http_url("s3://podaac-swot-ops-cumulus-protected/X/a.nc") == \
        "https://archive.swot.podaac.earthdata.nasa.gov/podaac-swot-ops-cumulus-protected/X/a.nc"


def test_s3_to_http_url_leaves_other_urls_alone():
    assert cc.s3_to_http_url("https://example.com/a.nc") == "https://example.com/a.nc"


def test_store_prefixes():
    assert cc.get_store_prefix_s3("MUR") == "virtual_collections/MUR/MUR.icechunk_v2.s3/"
    assert cc.get_store_prefix_https("MUR") == "virtual_collections/MUR/MUR.icechunk_v2.https/"


# --------------------------------------------------------------------------- #
# Config lookup and merging
# --------------------------------------------------------------------------- #

def test_unknown_collection_gets_all_defaults():
    config = cc.get_collection_config("NOT_A_COLLECTION")
    for key, value in cc.DEFAULT_CONFIG.items():
        assert config[key] == value


def test_known_collection_overrides_only_what_it_sets():
    config = cc.get_collection_config("NEUROST_SSH-SST_L4_V2024.0")
    assert config["coords"] == "all"
    assert config["sort"] is True
    assert config["preprocess"] == "time-from-filename"
    assert config["concat_dim"] == cc.DEFAULT_CONFIG["concat_dim"]  # untouched default


def test_changing_the_returned_config_does_not_change_the_defaults():
    config = cc.get_collection_config("NOT_A_COLLECTION")
    config["concat_dim"] = "changed"
    assert cc.DEFAULT_CONFIG["concat_dim"] == "time"
    assert cc.get_collection_config("NOT_A_COLLECTION")["concat_dim"] == "time"


def test_swot_recipe():
    """Guards the settings taken from the SWOT notebook."""
    config = cc.get_collection_config(SWOT)
    assert config["concat_dim"] == "granule"
    assert config["data_vars"] == "all"
    assert config["coords"] == ["latitude", "longitude"]
    assert config["combine_attrs"] == "drop_conflicts"
    assert config["loadable_variables"] == ["num_lines", "num_pixels"]
    assert config["drop_variables"] == ["polarization_karin"]
    assert config["preprocess"] == "swot-l2-granule"
    assert config["granule_coords"] == "swot-l2"
    assert config["granule_identity"] == "swot-l2"
    assert config["sort"] is True


KNOWN_KEYS = set(cc.DEFAULT_CONFIG)


@pytest.mark.parametrize("collection", sorted(cc.COLLECTION_CONFIG))
def test_every_collection_entry_is_well_formed(collection):
    """Catches typos in config keys and names that point at nothing."""
    entry = cc.COLLECTION_CONFIG[collection]
    assert set(entry) <= KNOWN_KEYS, f"unknown keys: {set(entry) - KNOWN_KEYS}"

    merged = cc.get_collection_config(collection)
    assert merged["preprocess"] is None or merged["preprocess"] in cc.PREPROCESS_FUNCTIONS
    assert merged["granule_coords"] is None or merged["granule_coords"] in cc.GRANULE_COORD_SPECS
    assert merged["granule_identity"] is None or merged["granule_identity"] in cc.GRANULE_IDENTITY_SPECS
    assert merged["data_vars"] in ("minimal", "all") or isinstance(merged["data_vars"], list)
    assert merged["coords"] in ("minimal", "all") or isinstance(merged["coords"], list)
    assert isinstance(merged["n_workers"], int) and merged["n_workers"] > 0
    assert isinstance(merged["attrs"], dict)


def test_get_preprocess_fn():
    assert cc.get_preprocess_fn({"preprocess": None}) is None
    assert cc.get_preprocess_fn({}) is None
    assert cc.get_preprocess_fn({"preprocess": "expand-time-dim"}) is cc._preprocess_expand_time_dim


def test_get_granule_specs():
    assert cc.get_granule_coord_spec({"granule_coords": None}) is None
    assert cc.get_granule_coord_spec({"granule_coords": "swot-l2"}) is cc.GRANULE_COORD_SPECS["swot-l2"]
    assert cc.get_granule_identity_spec({}) is None
    assert cc.get_granule_identity_spec({"granule_identity": "swot-l2"}) is cc.GRANULE_IDENTITY_SPECS["swot-l2"]


def test_virtual_open_kwargs_defaults():
    kwargs = cc.virtual_open_kwargs({})
    assert kwargs["combine_attrs"] == "override"
    assert kwargs["parser"].drop_variables is None or list(kwargs["parser"].drop_variables) == []
    assert "loadable_variables" not in kwargs  # let virtualizarr choose


def test_virtual_open_kwargs_for_swot():
    kwargs = cc.virtual_open_kwargs(cc.get_collection_config(SWOT))
    assert kwargs["combine_attrs"] == "drop_conflicts"
    assert kwargs["loadable_variables"] == ["num_lines", "num_pixels"]
    assert list(kwargs["parser"].drop_variables) == ["polarization_karin"]


def test_virtual_open_kwargs_does_not_alias_the_config_lists():
    config = {"loadable_variables": ["a"], "drop_variables": ["b"]}
    kwargs = cc.virtual_open_kwargs(config)
    kwargs["loadable_variables"].append("changed")
    assert config["loadable_variables"] == ["a"]


# --------------------------------------------------------------------------- #
# SWOT filenames
# --------------------------------------------------------------------------- #

def test_parse_swot_l2_filename():
    info = cc.parse_swot_l2_filename(SWOT_NAME)
    assert (info["cycle"], info["ppass"]) == (33, 507)
    assert info["counter"] == 3 and info["crid"] == "PID0"
    assert info["filename"] == SWOT_NAME
    start = np.datetime64("2000-01-01") + np.timedelta64(info["start_seconds"], "s")
    assert start == np.datetime64("2025-06-05T23:28:31")


def test_parse_swot_l2_filename_accepts_urls_and_paths():
    for prefix in ("s3://bucket/dir/", "https://host/bucket/dir/", "/tmp/"):
        assert cc.parse_swot_l2_filename(prefix + SWOT_NAME)["ppass"] == 507


@pytest.mark.parametrize("bad", [
    "MUR25_20250510.nc",
    "SWOT_L2_LR_SSH_Expert_033_507_20250605T232831.nc",
    "SWOT_L2_LR_SSH_Expert_33_507_20250605T232831_20250606T002000_PID0_03.nc",  # cycle must be 3 digits
    SWOT_NAME + ".txt",
    "",
])
def test_parse_swot_l2_filename_rejects_other_names(bad):
    with pytest.raises(ValueError):
        cc.parse_swot_l2_filename(bad)


def test_swot_coordinates_from_a_url():
    values = cc._swot_l2_granule_coords("s3://b/" + SWOT_NAME)
    info = cc.parse_swot_l2_filename(SWOT_NAME)
    assert values == {"orbit": info["start_seconds"], "cycle": 33, "ppass": 507, "filename": SWOT_NAME}
    # every coordinate the spec declares is produced, and nothing else
    assert set(values) == set(cc.GRANULE_COORD_SPECS["swot-l2"]["vars"])


# --------------------------------------------------------------------------- #
# Per-granule preprocess functions
# --------------------------------------------------------------------------- #

def test_expand_time_dim_adds_a_time_dimension_when_missing():
    ds = xr.Dataset({"sss": (("lat", "lon"), np.zeros((2, 3)))})
    out = cc._preprocess_expand_time_dim(ds)
    assert out["sss"].dims == ("time", "lat", "lon")


def test_expand_time_dim_leaves_existing_time_alone():
    ds = xr.Dataset({"sst": (("time", "lat"), np.zeros((1, 2)))}, coords={"time": [0]})
    assert cc._preprocess_expand_time_dim(ds)["sst"].dims == ("time", "lat")


def test_time_from_filename_uses_the_date_in_the_name():
    ds = xr.Dataset({"ssh": (("time", "lat"), np.zeros((1, 2)))}, coords={"time": [0]})
    ds.encoding["source"] = "/data/NeurOST_SSH-SST_20260105_20260106.nc"
    out = cc._preprocess_time_from_filename(ds)
    assert out["time"].values[0] == np.datetime64("2026-01-05")


def test_time_from_filename_falls_back_to_the_existing_time_value():
    ds = xr.Dataset({"ssh": (("time", "lat"), np.zeros((1, 2)))}, coords={"time": [np.datetime64("2026-02-03")]})
    ds.encoding["source"] = "/data/something_else.nc"
    out = cc._preprocess_time_from_filename(ds)
    assert out["time"].values[0] == np.datetime64("2026-02-03")


def test_swot_preprocess_keys_the_granule_by_start_time():
    ds = xr.Dataset({"ssh": (("num_lines",), np.zeros(4))})
    ds.encoding["source"] = "s3://b/" + SWOT_NAME
    out = cc._preprocess_swot_l2_granule(ds)
    info = cc.parse_swot_l2_filename(SWOT_NAME)
    assert out["ssh"].dims == ("granule", "num_lines")
    assert out["granule"].values.tolist() == [info["start_seconds"]]
    assert out["granule"].attrs["units"] == cc.SWOT_TIME_UNITS


def test_swot_preprocess_rejects_a_non_swot_file():
    ds = xr.Dataset({"ssh": (("num_lines",), np.zeros(4))})
    ds.encoding["source"] = "s3://b/not_a_swot_file.nc"
    with pytest.raises(ValueError):
        cc._preprocess_swot_l2_granule(ds)


# --------------------------------------------------------------------------- #
# Granule versions
# --------------------------------------------------------------------------- #

SPEC = cc.GRANULE_IDENTITY_SPECS["swot-l2"]


def swot(cycle, ppass, start, counter, crid="PID0"):
    return (f"s3://b/SWOT_L2_LR_SSH_Expert_{cycle:03d}_{ppass:03d}_{start}_"
            f"{start[:9]}235959_{crid}_{counter:02d}.nc")


def test_latest_versions_keeps_the_newest_version_of_each_pass():
    v1, v2, v3 = (swot(1, 2, "20250510T002800", n) for n in (1, 2, 3))
    other = swot(1, 3, "20250510T011900", 1)
    kept, dropped = cc.latest_versions([v1, other, v3, v2], SPEC)
    assert kept == [other, v3]
    assert sorted(dropped) == sorted([v1, v2])


def test_latest_versions_treats_a_shifted_start_time_as_the_same_pass():
    older = swot(1, 2, "20250510T003400", 1)
    newer = swot(1, 2, "20250510T002800", 2)  # newer version, different start time
    kept, dropped = cc.latest_versions([older, newer], SPEC)
    assert kept == [newer] and dropped == [older]


def test_latest_versions_breaks_a_counter_tie_with_the_baseline_code():
    a = swot(1, 2, "20250510T002800", 1, crid="PGD0")
    b = swot(1, 2, "20250510T002800", 1, crid="PID0")
    kept, _ = cc.latest_versions([a, b], SPEC)
    assert kept == [b]


def test_latest_versions_works_on_arbitrary_items_with_url_of():
    items = [{"u": swot(1, 2, "20250510T002800", 1)}, {"u": swot(1, 2, "20250510T002800", 2)}]
    kept, dropped = cc.latest_versions(items, SPEC, url_of=lambda item: item["u"])
    assert kept == [items[1]] and dropped == [items[0]]


def test_latest_versions_preserves_input_order_and_handles_empty():
    a, b, c = (swot(1, p, "20250510T002800", 1) for p in (5, 3, 4))
    assert cc.latest_versions([a, b, c], SPEC)[0] == [a, b, c]
    assert cc.latest_versions([], SPEC) == ([], [])


def test_drop_older_versions_skips_what_is_older_than_the_stored_version():
    stored = [swot(1, 2, "20250510T002800", 3)]
    old, same, new = (swot(1, 2, "20250510T002800", n) for n in (2, 3, 4))
    kept, dropped = cc.drop_older_versions([old, same, new], stored, SPEC)
    assert dropped == [old]
    assert kept == [same, new]  # a re-delivery of the same version is a normal overwrite


def test_drop_older_versions_keeps_everything_for_a_new_pass_or_empty_store():
    incoming = [swot(1, 9, "20250510T002800", 1)]
    assert cc.drop_older_versions(incoming, [swot(1, 2, "20250510T002800", 5)], SPEC) == (incoming, [])
    assert cc.drop_older_versions(incoming, [], SPEC) == (incoming, [])


def test_drop_older_versions_ignores_blank_stored_urls():
    incoming = [swot(1, 2, "20250510T002800", 1)]
    assert cc.drop_older_versions(incoming, ["", None], SPEC) == (incoming, [])
