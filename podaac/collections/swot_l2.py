"""SWOT L2 LR SSH (swath) collections.

SWOT L2 `time` is 2-D, so granules stack along a new `granule` dimension. Its
coordinate is the granule start time, encoded as integer seconds since the
SWOT epoch and parsed from the filename. Generation and append both see the
same stable, sortable value for a granule, which the coordinate-aware append
planner (icechunk_append) needs. A plain 0..N index would make every new
granule collide with an existing one.

This module is the reference for a collection that needs all three hooks:
preprocess, derived per-step coordinates, and granule version identity.

  SWOT_L2_LR_SSH_<Variant>_<CCC>_<PPP>_<start>_<end>_<CRID>_<counter>.nc
"""

import os
import re
from datetime import datetime

import numpy as np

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


# Per-step coordinates derived from each step's source URL. Each spec has a
# `fn(url) -> {name: value}` and `vars: {name: (dtype, attrs)}`.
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


# Granule identity: CMR can hold several versions of one granule. SWOT
# reprocessing re-issues a pass with a higher product counter (_01, _02, ...),
# sometimes with a shifted start time. `key(url)` is the identity shared by all
# versions, `version(url)` is sortable so the highest value is the newest.
def _swot_l2_identity(url):
    info = parse_swot_l2_filename(url)
    return (info["cycle"], info["ppass"])


def _swot_l2_version(url):
    info = parse_swot_l2_filename(url)
    return (info["counter"], info["crid"])


PREPROCESS_FUNCTIONS = {"swot-l2-granule": _preprocess_swot_l2_granule}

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

GRANULE_IDENTITY_SPECS = {
    "swot-l2": {"key": _swot_l2_identity, "version": _swot_l2_version},
}

COLLECTION_CONFIG = {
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

# Search-only overrides for collections that require multiple granule-name
# queries (SWOT crossing processing-version boundaries). This is about
# *searching* granules, not per-collection data handling.
SEARCHES = {
    "SWOT_L2_LR_SSH_Basic_2.0": [
        {
            "short_name": "SWOT_L2_LR_SSH_Basic_2.0",
            "granule_name": "SWOT_L2_LR_SSH_Basic*PGC*.nc",
            "temporal": ("2023-07-26", "2024-01-24"),
        },
        {
            "short_name": "SWOT_L2_LR_SSH_Basic_2.0",
            "granule_name": "SWOT_L2_LR_SSH_Basic*PIC*.nc",
            "temporal": ("2024-01-25", "2025-05-03"),
        },
    ],
    "SWOT_L2_LR_SSH_Basic_D": [
        {
            "short_name": "SWOT_L2_LR_SSH_Basic_D",
            "granule_name": "SWOT_L2_LR_SSH_Basic*PGD*.nc",
            "temporal": ("2023-07-26", "2025-04-08"),
        },
        {
            "short_name": "SWOT_L2_LR_SSH_Basic_D",
            "granule_name": "SWOT_L2_LR_SSH_Basic*PID*.nc",
            "temporal": ("2025-05-06", "2027-01-01"),
        },
    ],
    "SWOT_L2_LR_SSH_EXPERT_D": [
        {
            "short_name": "SWOT_L2_LR_SSH_EXPERT_D",
            "granule_name": "SWOT_L2_LR_SSH_EXPERT*PGD*.nc",
            "temporal": ("2023-07-26", "2025-04-08"),
        },
        {
            "short_name": "SWOT_L2_LR_SSH_EXPERT_D",
            "granule_name": "SWOT_L2_LR_SSH_EXPERT*PID*.nc",
            "temporal": ("2025-05-06", "2027-01-01"),
        },
    ],
}
