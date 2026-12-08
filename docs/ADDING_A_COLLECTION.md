# Adding a Collection

Collections are defined in the [`podaac/collections/`](../podaac/collections/)
package, one module per family of special handling:

| Module | Contents |
|---|---|
| `standard.py` | Regular collections: config entries only (ECCO, MUR25, OSTIA, CCMP, TELLUS) |
| `smap.py`, `neurost.py` | A collection with one preprocess function |
| `swot_l2.py` | Reference for a complex collection: preprocess, derived coords, version identity, multi-query search |
| `versioning.py` | Generic helpers (`latest_versions`, `drop_older_versions`) |

[`podaac/collection_config.py`](../podaac/collection_config.py) merges these
registries, applies `DEFAULT_CONFIG` and exposes the resolvers
(`get_collection_config`, `virtual_open_kwargs`, ...). Always go through it. Both the
**generation** (`podaac/generate_vds_icechunk.py`) and **append**
(`icechunk_pipeline/`) paths read from it, so a granule is parsed identically
however it reaches the store. Do not fork the settings between the two paths.

CLI arguments and trigger-task env overrides take precedence over the config.
Any field you omit falls back to `DEFAULT_CONFIG`. Collections that have no
entry at all get every default.

## Checklist

1. Inspect a few granules (dimensions, time coordinate, variable names).
2. Pick the case below and add an entry (to `collections/standard.py`, or a new module).
3. Add a test in `tests/test_collection_config.py`.
4. Generate the initial store (`podaac/generate_vds_icechunk.py`).
5. Check Terraform: if `cnm_collection_allowlist`
   (`terraform/variables.tf`) is non-empty, add the short name to it.
   Otherwise the CNM transform lambda skips the collection.
6. If the data lives in a bucket other than the default PO.DAAC archive,
   add it to `BUCKET_TO_HOST`.

Store paths are derived from the short name
(`virtual_collections/{collection}/{collection}.icechunk_v2.{s3|https}/`), so
nothing needs configuring for them.

## Case 1: Regular granules (most collections)

Each granule has a real `time` dimension and a consistent layout. The entry only
needs resources and metadata:

```python
"MY_COLLECTION_V1": {
    "n_workers": 64,
    "attrs": {"history": "Icechunk v2 VDS for My Collection"},
},
```

Add it to `COLLECTION_CONFIG` in `podaac/collections/standard.py`. Look at the
existing ECCO, MUR25 and CCMP entries for examples.

## Case 2: Config-only tweaks

Use these fields when the defaults don't combine cleanly. Each one is an
`xarray` / `virtualizarr` option.

| Field | Use when | Example |
|---|---|---|
| `data_vars` | Only some variables vary along time | `_SMAP_16_VAR` |
| `coords` | Coordinates need to be concatenated (default `"minimal"`) | NEUROST: `"all"` |
| `sort` | Granules arrive out of time order | NEUROST |
| `drop_variables` | The HDF parser can't virtualize a variable | SWOT: `polarization_karin` |
| `loadable_variables` | Variables should be read into memory, not kept virtual | SWOT: `num_lines`, `num_pixels` |
| `combine_attrs` | Attributes differ between granules | SWOT: `"drop_conflicts"` |
| `concat_dim` | Concatenating along something other than `time` | SWOT: `"granule"` |
| `batch_size`, `memory_limit` | Large granules or memory pressure at generation | |

## Case 3: Special case needing code

If the granules need real logic, the config only holds a string key. The code
lives in a registry in the same module.

Create a module `podaac/collections/<name>.py` and add it to `_MODULES` in
`podaac/collections/__init__.py`. A module may define any of these dicts, and
the package merges them (duplicate keys raise at import):

`COLLECTION_CONFIG`, `PREPROCESS_FUNCTIONS`, `GRANULE_COORD_SPECS`,
`GRANULE_IDENTITY_SPECS`, `SEARCHES`.

A module must not import `podaac.collection_config`, which imports the package.
Copy `smap.py` for a single preprocess function, or `swot_l2.py` for everything.
The config entry refers to hooks by string key.

### 3a. Per-granule preprocessing (`preprocess`)

Use it when each granule needs fixing before concatenation. Examples are a
missing `time` dimension, or a date that is only in the filename.

1. Write `def _preprocess_xxx(ds) -> ds`. The source path is available as
   `ds.encoding["source"]`.
2. Register it: `PREPROCESS_FUNCTIONS = {"my-key": _preprocess_xxx}`.
3. Set `"preprocess": "my-key"` in the collection entry.

Existing keys: `expand-time-dim` (SMAP), `time-from-filename` (NEUROST),
`swot-l2-granule` (SWOT L2).

### 3b. Derived per-step coordinates (`granule_coords`)

Use it when you want extra coordinates computed from each granule's
source URL (read from the manifest), such as cycle, pass or filename. Define a spec in
`GRANULE_COORD_SPECS` with `fn(url) -> {name: value}` and
`vars: {name: (dtype, attrs)}`. They are stored as chunk-size-1 arrays along the
concat dim so append inserts and deletes can shift them.

### 3c. Granule versions (`granule_identity`)

Use it when CMR can hold several versions of one granule (reprocessing).
Define a spec in `GRANULE_IDENTITY_SPECS` with:

- `key(url)`: identity shared by all versions of a granule.
- `version(url)`: sortable, the highest value is the newest.

Generation keeps only the newest version. Append retires a superseded version,
even if its start time shifted.

### 3d. Multi-query search (`SEARCHES`)

Use it when one collection needs several CMR queries (for example a processing
version boundary). Add `{short_name: [search kwargs, ...]}`. Generation reads it
as `SPECIAL_COLLECTION_SEARCHES`.

## Testing a new entry

- Unit: assert `get_collection_config("MY_COLLECTION")` returns the expected
  merged values. If you added a function, test it directly on a small
  `xarray.Dataset`. See `tests/test_collection_config.py`.
- Real data: generate a store from 2–3 granules, then run an append with one
  newer granule and confirm the time coordinate extends without gaps or
  duplicates.

## Design note: why one shared config

Generation and append are intentionally *not* configured separately. If they
could disagree on `preprocess`, `drop_variables` or `concat_dim`, a store built
at generation time would be extended by appended granules parsed differently,
which silently corrupts it. Differences that are legitimately specific to one
path (workers, memory, batch size) are already isolated as generation-only
fields. Special-case code is split per collection family, but every path
resolves it through `podaac.collection_config`.

The append lambda image is rebuilt when any file in `podaac/collections/` or
`collection_config.py` changes (`config_hash` in `terraform/append_lambda.tf`).
