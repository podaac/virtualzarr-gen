"""
Single source of truth for per-collection Icechunk v2 settings.

Per-collection definitions live in the ``podaac.collections`` package (one
module per family of special handling; see docs/ADDING_A_COLLECTION.md). This
module merges them, applies DEFAULT_CONFIG, and exposes the resolvers that
generation and append share.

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
                                coordinates derived from each step's source URL
    granule_identity : str | None  key into GRANULE_IDENTITY_SPECS: which files
                                are versions of one granule (keep the newest)
    sort       : bool           sortby(concat_dim) after combine/append
    attrs      : dict           extra dataset attributes to set at generation
    n_workers  : int            Dask workers for generation (default 32)
    memory_limit : str          Dask per-worker memory for generation
    batch_size : int            granules per mfdataset batch at generation
"""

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
# Registries (merged from podaac.collections.*)
# ---------------------------------------------------------------------------

from podaac import collections as _collections  # noqa: E402
from podaac.collections.neurost import _preprocess_time_from_filename  # noqa: E402,F401
from podaac.collections.smap import _preprocess_expand_time_dim  # noqa: E402,F401
from podaac.collections.swot_l2 import (  # noqa: E402,F401  (re-exported API)
    SWOT_L2_FILENAME_RE,
    SWOT_TIME_UNITS,
    _preprocess_swot_l2_granule,
    _swot_l2_granule_coords,
    parse_swot_l2_filename,
)
from podaac.collections.versioning import (  # noqa: E402,F401
    drop_older_versions,
    latest_versions,
)

COLLECTION_CONFIG = _collections.COLLECTION_CONFIG
PREPROCESS_FUNCTIONS = _collections.PREPROCESS_FUNCTIONS
GRANULE_COORD_SPECS = _collections.GRANULE_COORD_SPECS
GRANULE_IDENTITY_SPECS = _collections.GRANULE_IDENTITY_SPECS
SPECIAL_COLLECTION_SEARCHES = _collections.SEARCHES


# ---------------------------------------------------------------------------
# Collection configuration
# ---------------------------------------------------------------------------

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
