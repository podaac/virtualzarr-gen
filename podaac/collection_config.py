"""
Single source of truth for per-collection Icechunk v2 settings.

Both the initial store *generation* (podaac/generate_vds_icechunk.py) and the
*append* pipeline (append_lambda_handler.py, sqs_append_granules.py) import from
here so a collection's handling is defined in exactly one place.

CLI arguments (and the trigger task's env overrides) take precedence over these
values; these are the defaults used when nothing is passed explicitly.

Schema (all fields optional except concat_dim/data_vars/coords, which have
defaults via get_collection_config):

    concat_dim : str            dimension to append/concat along (default "time")
    data_vars  : "minimal" | "all" | [str, ...]   xarray data_vars strategy
    coords     : "minimal" | "all" | [str, ...]   xarray coords strategy
    combine_attrs : str         xarray combine_attrs strategy (default "override")
    preprocess : str | None     key into PREPROCESS_FUNCTIONS (per-granule fn)
    loadable_variables : [str] | None   variables loaded into memory (None =
                                virtualizarr's default: the dimension coordinates)
    drop_variables : [str] | None       variables the HDF parser skips
    granule_coords : str | None key into GRANULE_COORD_SPECS: extra per-step
                                coordinates derived from each step's source_url
    granule_identity : str | None  key into GRANULE_IDENTITY_SPECS: which files
                                are versions of one granule (keep the newest)
    sort       : bool           sortby(concat_dim) after combine/append
    attrs      : dict           extra dataset attributes to set at generation
    n_workers  : int            Dask workers for generation (default 32)
    memory_limit : str          Dask per-worker memory for generation
    batch_size : int            granules per mfdataset batch at generation
"""

import os
import re
from datetime import datetime

import numpy as np


# ---------------------------------------------------------------------------
# Host / URL helpers (shared by generation + append)
# ---------------------------------------------------------------------------

BUCKET_TO_HOST = {
    "podaac-swot-ops-cumulus-protected": "archive.swot.podaac.earthdata.nasa.gov",
    "podaac-swot-ops-cumulus-public": "archive.swot.podaac.earthdata.nasa.gov",
}
DEFAULT_HTTPS_HOST = "archive.podaac.earthdata.nasa.gov"


def https_host_for_bucket(bucket):
    """Return the HTTPS archive host for a bucket."""
    return BUCKET_TO_HOST.get(bucket, DEFAULT_HTTPS_HOST)


def credentials_endpoint_for_bucket(bucket):
    """Return the S3 credentials endpoint URL for a bucket."""
    return f"https://{https_host_for_bucket(bucket)}/s3credentials"


def s3_to_http_url(s3_url, bucket=None):
    """Convert s3://bucket/key to the matching https archive URL."""
    if not s3_url.startswith("s3://"):
        return s3_url
    raw_path = s3_url.replace("s3://", "")
    src_bucket = bucket or raw_path.split("/", 1)[0]
    return f"https://{https_host_for_bucket(src_bucket)}/{raw_path}"


def get_store_prefix_s3(collection):
    """Return the S3-access Icechunk store prefix for a collection."""
    return f"virtual_collections/{collection}/{collection}.icechunk_v2.s3/"


def get_store_prefix_https(collection):
    """Return the HTTPS-access Icechunk store prefix for a collection."""
    return f"virtual_collections/{collection}/{collection}.icechunk_v2.https/"


# ---------------------------------------------------------------------------
# Per-granule preprocessing functions
# ---------------------------------------------------------------------------

def _preprocess_expand_time_dim(ds):
    """SMAP granules lack a time dim; add one so they concat along time."""
    return ds.expand_dims("time") if "time" not in ds.dims else ds


def _preprocess_time_from_filename(ds):
    """NEUROST granules store time=0; the real date is only in the filename:
    NeurOST_SSH-SST_YYYYMMDD_YYYYMMDD.nc
    """
    source = ds.encoding.get("source", "") or ""
    match = re.search(r"NeurOST_SSH-SST_(\d{8})_", source)
    if match:
        d = match.group(1)
        date = np.datetime64(f"{d[:4]}-{d[4:6]}-{d[6:8]}")
    else:
        date = ds["time"].values.flat[0] if "time" in ds.coords else np.datetime64("NaT")
    return ds.assign_coords(time=[date])


# --- SWOT L2 (swath) -------------------------------------------------------
# SWOT L2 `time` is 2-D, so granules stack along a new `granule` dimension. Its
# coordinate is the granule start time, encoded as integer seconds since the
# SWOT epoch and parsed from the filename. Generation and append both see the
# same stable, sortable value for a granule, which the coordinate-aware append
# planner (icechunk_append) needs. A plain 0..N index would make every new
# granule collide with an existing one.
#   SWOT_L2_LR_SSH_<Variant>_<CCC>_<PPP>_<start>_<end>_<CRID>_<counter>.nc
SWOT_L2_FILENAME_RE = re.compile(
    r"_(\d{3})_(\d{3})_(\d{8}T\d{6})_(\d{8}T\d{6})_([A-Z0-9]+)_(\d+)\.nc$"
)
SWOT_TIME_UNITS = "seconds since 2000-01-01 00:00:00"
_SWOT_EPOCH = datetime(2000, 1, 1)


def parse_swot_l2_filename(path_or_url):
    """Return cycle, pass, start (seconds since 2000-01-01) and the basename."""
    name = os.path.basename(str(path_or_url))
    match = SWOT_L2_FILENAME_RE.search(name)
    if not match:
        raise ValueError(f"Not a SWOT L2 granule filename: {name!r}")
    start = datetime.strptime(match.group(3), "%Y%m%dT%H%M%S")
    return {
        "cycle": int(match.group(1)),
        "ppass": int(match.group(2)),
        "start_seconds": int((start - _SWOT_EPOCH).total_seconds()),
        "crid": match.group(5),
        "counter": int(match.group(6)),
        "filename": name,
    }


def _preprocess_swot_l2_granule(ds):
    """Give a SWOT L2 granule a length-1 `granule` dim keyed by its start time."""
    info = parse_swot_l2_filename(ds.encoding.get("source", ""))
    ds = ds.expand_dims(granule=[info["start_seconds"]])
    ds["granule"].attrs.update(
        units=SWOT_TIME_UNITS, calendar="standard", long_name="granule start time",
    )
    return ds


PREPROCESS_FUNCTIONS = {
    "expand-time-dim": _preprocess_expand_time_dim,
    "time-from-filename": _preprocess_time_from_filename,
    "swot-l2-granule": _preprocess_swot_l2_granule,
}


# ---------------------------------------------------------------------------
# Per-step coordinates derived from source_url
# ---------------------------------------------------------------------------
# Each spec has a `fn(url) -> {name: value}` and `vars: {name: (dtype, attrs)}`.
# source_url_coord.reconcile_granule_coords writes these as chunk-size-1 arrays
# along the concat dim, so append inserts and deletes can shift them.

def _swot_l2_granule_coords(url):
    info = parse_swot_l2_filename(url)
    return {
        "orbit": info["start_seconds"],
        "cycle": info["cycle"],
        "ppass": info["ppass"],
        "filename": info["filename"],
    }


# ---------------------------------------------------------------------------
# Granule identity: which files are versions of the same granule
# ---------------------------------------------------------------------------
# CMR can hold several versions of one granule. SWOT reprocessing re-issues a
# pass with a higher product counter (_01, _02, ...), sometimes with a shifted
# start time. Each spec has `key(url)`, the identity shared by all versions,
# and `version(url)`, sortable so that the highest value is the newest.

def _swot_l2_identity(url):
    info = parse_swot_l2_filename(url)
    return (info["cycle"], info["ppass"])


def _swot_l2_version(url):
    info = parse_swot_l2_filename(url)
    return (info["counter"], info["crid"])


GRANULE_IDENTITY_SPECS = {
    "swot-l2": {"key": _swot_l2_identity, "version": _swot_l2_version},
}


def latest_versions(items, spec, url_of=lambda item: item):
    """Keep only the newest version of each granule, preserving input order.

    ``items`` can be URLs or CMR results (pass ``url_of`` to get each one's
    URL). Returns ``(kept, dropped)``; ``dropped`` lists the superseded items.
    """
    best = {}
    for i, item in enumerate(items):
        url = url_of(item)
        key = spec["key"](url)
        if key not in best or spec["version"](url) > spec["version"](url_of(items[best[key]])):
            best[key] = i
    keep = set(best.values())
    kept = [item for i, item in enumerate(items) if i in keep]
    dropped = [item for i, item in enumerate(items) if i not in keep]
    return kept, dropped


def drop_older_versions(urls, stored_urls, spec):
    """Drop incoming URLs that are older than the version already stored.

    Guards against a late delivery of an old version overwriting or retiring a
    newer one. A re-delivery of the same version is kept, since it is a
    normal in-place overwrite. Returns ``(kept, dropped)``.
    """
    newest_stored = {}
    for url in stored_urls:
        if not url:
            continue
        key, version = spec["key"](url), spec["version"](url)
        if key not in newest_stored or version > newest_stored[key]:
            newest_stored[key] = version
    kept, dropped = [], []
    for url in urls:
        stored_version = newest_stored.get(spec["key"](url))
        if stored_version is not None and spec["version"](url) < stored_version:
            dropped.append(url)
        else:
            kept.append(url)
    return kept, dropped


GRANULE_COORD_SPECS = {
    "swot-l2": {
        "fn": _swot_l2_granule_coords,
        "vars": {
            "orbit": (np.int64, {"units": SWOT_TIME_UNITS, "calendar": "standard",
                                 "long_name": "granule start time"}),
            "cycle": (np.int32, {"long_name": "cycle number"}),
            "ppass": (np.int32, {"long_name": "pass number"}),
            "filename": (np.dtypes.StringDType(), {"long_name": "source granule filename"}),
        },
    },
}


# ---------------------------------------------------------------------------
# Collection configuration
# ---------------------------------------------------------------------------

_SMAP_16_VAR = [
    "sss_smap", "sss_smap_unc", "sss_smap_40km", "sss_smap_40km_unc",
    "sss_smap_RF", "sss_smap_RF_unc", "sss_ref", "gland", "fland",
    "gice_est", "surtep", "winspd", "nobs", "nobs_40km", "nobs_RF",
    "sea_ice_zones",
]

DEFAULT_CONFIG = {
    "concat_dim": "time",
    "data_vars": "minimal",
    "coords": "minimal",
    "combine_attrs": "override",
    "preprocess": None,
    "loadable_variables": None,
    "drop_variables": None,
    "granule_coords": None,
    "granule_identity": None,
    "sort": False,
    "attrs": {},
    "n_workers": 32,
    "memory_limit": "4GiB",
    "batch_size": 500,
}

COLLECTION_CONFIG = {
    "MUR25-JPL-L4-GLOB-v04.2": {
        "n_workers": 32,
        "attrs": {
            "identifier_product_doi": "https://doi.org/10.5067/GHM25-4FJ42",
            "history": "Icechunk v2 VDS for MUR25",
        },
    },
    "OSTIA-UKMO-L4-GLOB-REP-v2.0": {
        "n_workers": 32,
        "attrs": {
            "time_coverage_start": "1990-01-01T00:00:00Z",
            "time_coverage_end": "1999-12-31T00:00:00Z",
            "identifier_product_doi": "https://doi.org/10.5067/GHOST-4RM02",
            "history": "Icechunk v2  VDS for OSTIA",
        },
    },
    "CCMP_WINDS_10M6HR_L4_V3.1": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for CCMP Winds",
        },
    },
    "ECCO_L4_OBP_05DEG_DAILY_V4R4B": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for ECCO L4 OBP",
        },
    },
    "ECCO_L4_OCEAN_VEL_05DEG_DAILY_V4R4": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for ECCO L4 Ocean Velocity",
        },
    },
    "ECCO_L4_SSH_05DEG_DAILY_V4R4B": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for ECCO L4 SSH",
        },
    },
    "ECCO_L4_TEMP_SALINITY_05DEG_DAILY_V4R4": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for ECCO L4 Temp Salinity",
        },
    },
    "TELLUS_GRAC-GRFO_MASCON_CRI_GRID_RL06.3_V4": {
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for TELLUS GRACE/GRACE-FO Mascon",
        },
    },
    "SMAP_RSS_L3_SSS_SMI_8DAY-RUNNINGMEAN_V6": {
        "data_vars": _SMAP_16_VAR,
        "preprocess": "expand-time-dim",
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for SMAP RSS L3 SSS",
        },
    },
    "NEUROST_SSH-SST_L4_V2024.0": {
        "coords": "all",
        "preprocess": "time-from-filename",
        "sort": True,
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for NEUROST SSH-SST",
        },
    },
    # Recipe from vz2_icechunk_SWOT_L2_SSH_EXPERT_D.ipynb. Only num_lines and
    # num_pixels are loaded; latitude/longitude are concatenated along
    # `granule`, other coords come from the first granule. polarization_karin is
    # a character variable the parser cannot virtualize.
    "SWOT_L2_LR_SSH_EXPERT_D": {
        "concat_dim": "granule",
        "data_vars": "all",
        "coords": ["latitude", "longitude"],
        "combine_attrs": "drop_conflicts",
        "preprocess": "swot-l2-granule",
        "loadable_variables": ["num_lines", "num_pixels"],
        "drop_variables": ["polarization_karin"],
        "granule_coords": "swot-l2",
        # CMR keeps old versions (_01/_02/_04) of reprocessed passes; keep the
        # newest per (cycle, pass), and on append retire a superseded version
        # even when its start time shifted.
        "granule_identity": "swot-l2",
        "sort": True,
        "n_workers": 32,
        "attrs": {
            "history": "Icechunk v2 VDS for SWOT L2 LR SSH Expert D",
        },
    },
}


def get_collection_config(collection):
    """Return a fully-populated config for a collection, applying defaults for
    any unspecified field. Unknown collections get all defaults."""
    merged = dict(DEFAULT_CONFIG)
    merged.update(COLLECTION_CONFIG.get(collection, {}))
    return merged


def get_preprocess_fn(config):
    """Resolve the preprocess function (or None) from a config dict."""
    name = config.get("preprocess")
    return PREPROCESS_FUNCTIONS.get(name) if name else None


def get_granule_coord_spec(config):
    """Resolve the derived per-step coordinate spec (or None) from a config dict."""
    name = config.get("granule_coords")
    return GRANULE_COORD_SPECS[name] if name else None


def get_granule_identity_spec(config):
    """Resolve the granule identity/version spec (or None) from a config dict."""
    name = config.get("granule_identity")
    return GRANULE_IDENTITY_SPECS[name] if name else None


def virtual_open_kwargs(config):
    """Parser and combine kwargs for vz.open_virtual_mfdataset, from a config.

    Shared by generation and every append path, so a granule is parsed the same
    way however it reaches the store. The preprocess fn is resolved separately
    (get_preprocess_fn) because callers already thread it through.
    """
    from virtualizarr.parsers import HDFParser  # keep this module import-light

    drop = config.get("drop_variables")
    kwargs = {
        "parser": HDFParser(drop_variables=list(drop)) if drop else HDFParser(),
        "combine_attrs": config.get("combine_attrs") or "override",
    }
    if config.get("loadable_variables") is not None:
        kwargs["loadable_variables"] = list(config["loadable_variables"])
    return kwargs
