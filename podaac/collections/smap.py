"""SMAP RSS L3 SSS: granules lack a time dim, so one is added before concat."""

_SMAP_16_VAR = [
    "sss_smap", "sss_smap_unc", "sss_smap_40km", "sss_smap_40km_unc",
    "sss_smap_RF", "sss_smap_RF_unc", "sss_ref", "gland", "fland",
    "gice_est", "surtep", "winspd", "nobs", "nobs_40km", "nobs_RF",
    "sea_ice_zones",
]


def _preprocess_expand_time_dim(ds):
    """SMAP granules lack a time dim; add one so they concat along time."""
    return ds.expand_dims("time") if "time" not in ds.dims else ds


PREPROCESS_FUNCTIONS = {"expand-time-dim": _preprocess_expand_time_dim}

COLLECTION_CONFIG = {
    "SMAP_RSS_L3_SSS_SMI_8DAY-RUNNINGMEAN_V6": {
        "data_vars": _SMAP_16_VAR,
        "preprocess": "expand-time-dim",
        "n_workers": 64,
        "attrs": {
            "history": "Icechunk v2 VDS for SMAP RSS L3 SSS",
        },
    },
}
