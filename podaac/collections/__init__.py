"""Per-collection definitions, one module per family of special handling.

Each module may define any of these module-level dicts:

    COLLECTION_CONFIG       {short_name: config overrides}
    PREPROCESS_FUNCTIONS    {key: fn(ds) -> ds}
    GRANULE_COORD_SPECS     {key: {"fn": ..., "vars": ...}}
    GRANULE_IDENTITY_SPECS  {key: {"key": ..., "version": ...}}
    SEARCHES                {short_name: [CMR search kwargs, ...]}

To add a collection: put a plain entry in ``standard.py``, or create a module
for it and add it to ``_MODULES`` below. Modules must not import
``podaac.collection_config`` (it imports this package).

Consumers should use ``podaac.collection_config``, which merges these registries
and applies defaults, so generation and append always see the same settings.
"""

from podaac.collections import neurost, smap, standard, swot_l2

_MODULES = (standard, smap, neurost, swot_l2)


def _merge(attr):
    merged = {}
    for module in _MODULES:
        for key, value in getattr(module, attr, {}).items():
            if key in merged:
                raise ValueError(f"Duplicate {attr} key {key!r} (in {module.__name__})")
            merged[key] = value
    return merged


COLLECTION_CONFIG = _merge("COLLECTION_CONFIG")
PREPROCESS_FUNCTIONS = _merge("PREPROCESS_FUNCTIONS")
GRANULE_COORD_SPECS = _merge("GRANULE_COORD_SPECS")
GRANULE_IDENTITY_SPECS = _merge("GRANULE_IDENTITY_SPECS")
SEARCHES = _merge("SEARCHES")
