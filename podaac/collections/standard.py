"""Collections that need no special handling: only resources and metadata.

To add a regular collection, add one entry here. Fields you omit fall back to
``collection_config.DEFAULT_CONFIG``.
"""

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
}
