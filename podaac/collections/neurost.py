"""NEUROST SSH-SST L4: the real date is only in the filename."""

import re

import numpy as np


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


PREPROCESS_FUNCTIONS = {"time-from-filename": _preprocess_time_from_filename}

COLLECTION_CONFIG = {
    "NEUROST_SSH-SST_L4_V2024.0": {
        "coords": "all",
        "preprocess": "time-from-filename",
        "sort": True,
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for NEUROST SSH-SST",
        },
    },
}
