#!/usr/bin/env python3
"""
Step -> source URL bookkeeping for Icechunk v2 virtual Zarr stores.

A granule is identified in these per-granule stores by its concat-dim (``time``)
value, and the Icechunk manifest already links each chunk to the source file it
came from. This module reads that link straight from the manifest
(``IcechunkStore.array_chunk_iterator``) instead of keeping a second,
materialized ``source_url`` array in sync with it, so there is a single source
of truth and nothing to reconcile after a write.

* :func:`url_map_from_vds`      incoming side: ``{time: url}`` from a VDS in hand
* :func:`read_source_url_map`   stored side: ``{time: url}`` from the manifest
* :func:`retire_moved_urls`     same granule re-delivered at a new time -> drop old step
* :func:`reconcile_granule_coords`  per-step coords derived from each step's URL
"""

import asyncio
import logging

import numpy as np
import zarr

from icechunk_pipeline.icechunk_append import delete_coordinates

logger = logging.getLogger(__name__)

LEGACY_SOURCE_URL_VAR = "source_url"  # materialized array older stores carry
_VIRTUAL = 2  # icechunk.ChunkType.virtual


def _key(value):
    """A hashable, round-trippable key for an encoded coordinate value."""
    v = np.asarray(value).item()
    return v


def url_map_from_vds(vds, concat_dim="time"):
    """Derive ``{concat-dim value: url}`` from a VDS's chunk manifest.

    This reads nothing extra -- it recovers
    each step's source URL from the virtual references already in ``vds`` (so it
    is cheap at generation time, where the combined VDS is in hand). The step's
    chunk position maps to the ``concat_dim`` value at that position, and the
    manifest gives that chunk's source path.

    Requires a data variable backed by a VirtualiZarr ``ManifestArray`` spanning
    ``concat_dim`` with **chunk size 1 along that dimension** (one step per
    chunk, as these per-granule stores use). Raises ``ValueError`` if no such
    variable exists or the 1-chunk-per-step assumption does not hold (so the
    mapping would be ambiguous). Safe to call after ``sortby`` -- the manifest
    is reordered with the data.
    """
    if concat_dim in vds.coords:
        coord = np.asarray(vds[concat_dim].values)
        values, counts = np.unique(coord, return_counts=True)
        if values.size != coord.size:
            dupes = values[counts > 1]
            raise ValueError(
                f"'{concat_dim}' has {coord.size - values.size} duplicate value(s) "
                f"({dupes.size} distinct, e.g. {dupes[:5].tolist()}); several "
                f"granules share a coordinate, e.g. multiple versions of one "
                f"granule. Keep one per value (collection granule_identity)."
            )
    elif concat_dim in vds.dims:
        coord = None  # index dimension with no materialized values
    else:
        raise ValueError(f"VDS has no '{concat_dim}' dimension")

    # Union the step -> path map over every manifest-backed variable spanning
    # concat_dim. A single variable can lack chunks for some steps (e.g. a
    # granule where that variable is absent or all-fill, so the manifest has no
    # entry), so relying on the first variable alone can leave steps unmapped.
    mapping = {}
    expected = None
    for name, var in vds.variables.items():
        data = getattr(var, "data", None)
        manifest = getattr(data, "manifest", None)
        if manifest is None or concat_dim not in var.dims:
            continue
        axis = var.dims.index(concat_dim)
        # ManifestArray.chunks is None; the chunk shape lives on the metadata.
        chunks = getattr(getattr(data, "metadata", None), "chunks", None)
        chunk_len = chunks[axis] if chunks else None
        if chunk_len not in (None, 1):
            raise ValueError(
                f"'{name}' has chunk size {chunk_len} along '{concat_dim}'; a "
                f"per-step source_url is ambiguous."
            )
        expected = int(coord.size) if coord is not None else var.sizes[concat_dim]
        for chunk_key, entry in manifest.dict().items():
            pos = int(chunk_key.split(".")[axis])  # chunk index == step (size-1 chunks)
            value = _key(coord[pos]) if coord is not None else pos
            prev = mapping.setdefault(value, entry["path"])
            if prev != entry["path"]:
                raise ValueError(
                    f"{concat_dim}={value!r} references both {prev} and "
                    f"{entry['path']} (via '{name}'); per-step source_url is ambiguous."
                )

    if expected is None:
        raise ValueError(f"No manifest-backed variable spans '{concat_dim}'")
    if len(mapping) != expected:
        raise ValueError(
            f"Manifests cover {len(mapping)} of {expected} '{concat_dim}' step(s); "
            f"{expected - len(mapping)} step(s) have no chunk in any variable."
        )
    return mapping


async def _manifest_rows(store, array_path):
    """``[(chunk coords, url)]`` for the virtual chunks of one array."""
    rows = []
    async for coords, kinds, paths, _offsets, _lengths, _inlined in store.array_chunk_iterator(
            array_path, 10_000):
        for coord, kind, path in zip(coords.tolist(), kinds.tolist(), paths, strict=True):
            if kind == _VIRTUAL:
                rows.append((coord, path))
    return rows


def read_source_url_map(store, concat_dim="time"):
    """Return ``{concat-dim value: url}`` recorded in the store's manifest.

    Pairs the ``concat_dim`` coordinate with each step's chunk reference, taken
    from every array that spans ``concat_dim`` with one chunk per step. Arrays
    that lack a chunk for some step (an absent or all-fill variable) are fine so
    long as another covers it. Returns ``{}`` for a store with no coordinate or
    no virtual chunks. Raises ``ValueError`` if two arrays disagree on a step's
    URL. Works on an uncommitted session, so it sees writes made earlier in it.
    """
    try:
        root = zarr.open_group(store, mode="r")
        axis = np.asarray(root[concat_dim][:])
        arrays = [(name, arr) for name, arr in root.arrays() if name != concat_dim
                  and concat_dim in (arr.metadata.dimension_names or ())]
    except Exception:
        return {}
    mapping = {}
    for name, arr in arrays:
        dim_axis = arr.metadata.dimension_names.index(concat_dim)
        if arr.chunks[dim_axis] != 1:
            continue
        for coord, url in asyncio.run(_manifest_rows(store, name)):
            pos = coord[dim_axis]
            if pos >= axis.size:
                continue
            value = _key(axis[pos])
            if mapping.setdefault(value, url) != url:
                raise ValueError(
                    f"{concat_dim}={value!r} references both {mapping[value]} and "
                    f"{url} (via '{name}'); per-step source URL is ambiguous.")
    return mapping


def _write_aligned_array(root, name, values, concat_dim, dtype, attributes=None):
    """Write a 1-D, chunk-size-1 array along ``concat_dim``, touching only changes.

    Rewriting the whole array (arr[:] = values) would emit a fresh chunk object
    for every step on every commit, and Icechunk keeps them all in history, so
    storage would grow with appends x current size. Only the indices that
    change (the new tail plus any step whose value differs) are written; the
    other steps keep their existing chunks. Returns the number of chunks written.
    """
    values = np.asarray(values, dtype=dtype)
    n = int(values.size)
    if name in [array_name for array_name, _ in root.arrays()]:
        arr = root[name]
        old_n = int(arr.shape[0])
        old_vals = np.asarray(arr[:]) if old_n else np.array([], dtype=dtype)
        if old_n != n:
            arr.resize((n,))

        n_written = 0
        overlap = min(old_n, n)
        if overlap:
            changed = np.nonzero(old_vals[:overlap] != values[:overlap])[0]
            for i in changed:
                arr[int(i)] = values[int(i)]
            n_written += int(changed.size)
        if n > old_n:
            arr[old_n:] = values[old_n:]  # new tail, one write of only the new chunks
            n_written += n - old_n
        return n_written

    arr = root.create_array(
        name, shape=(n,), chunks=(1,), dtype=dtype,
        dimension_names=(concat_dim,), attributes=attributes or {},
    )
    arr[:] = values
    return n


def reconcile_granule_coords(session, spec, concat_dim="time"):
    """Rebuild per-step coordinates that are derived from each step's source_url.

    ``spec`` comes from ``collection_config.GRANULE_COORD_SPECS``:
    ``{"fn": url -> {name: value}, "vars": {name: (dtype, attrs)}}``. Call after
    the data write, so every step on the axis has a manifest URL. Each
    coordinate is written chunk-size-1 along ``concat_dim``, so later inserts
    and deletes shift it with the data.

    Raises ``ValueError`` if any step has no known URL. Writing a partial array
    would leave the coordinate misaligned with the axis, so failing keeps the
    session uncommitted.
    """
    root = zarr.open_group(session.store, mode="a")
    axis = np.asarray(root[concat_dim][:])
    url_by_step = read_source_url_map(session.store, concat_dim)
    urls = [url_by_step.get(_key(t), "") for t in axis]
    missing = [axis[i].item() for i, u in enumerate(urls) if not u]
    if missing:
        raise ValueError(
            f"Cannot derive granule coordinates: {len(missing)} step(s) on "
            f"'{concat_dim}' have no source URL in the manifest: {missing[:10]}"
        )

    rows = [spec["fn"](u) for u in urls]
    summary = {}
    for name, (dtype, attrs) in spec["vars"].items():
        summary[name] = _write_aligned_array(
            root, name, [row[name] for row in rows], concat_dim, dtype, attrs,
        )
    logger.info("granule coords reconciled over %d step(s); chunks written: %s",
                axis.size, summary)
    return summary


def stored_source_urls(storage, concat_dim="time"):
    """All source URLs in the store on ``main`` (``[]`` if it has none yet).

    Opens the repo without any virtual-chunk config: only the materialized
    ``source_url`` array is read, never the referenced granule data.
    """
    import icechunk  # local: the rest of this module only needs zarr

    try:
        repo = icechunk.Repository.open(storage)
    except Exception:
        return []
    return list(read_source_url_map(repo.readonly_session("main").store, concat_dim).values())


def select_granule_versions(urls, spec, stored_urls):
    """Pick which incoming URLs to write when a collection has versioned granules.

    Keeps the newest version of each granule within the batch, then drops any
    that are older than the version already in the store. ``spec`` comes from
    ``collection_config.GRANULE_IDENTITY_SPECS``. Returns the URLs to write.
    """
    from podaac.collection_config import drop_older_versions, latest_versions

    kept, superseded = latest_versions(list(urls), spec)
    if superseded:
        logger.info("skipping %d superseded version(s) in the batch: %s",
                    len(superseded), superseded)
    kept, older = drop_older_versions(kept, stored_urls, spec)
    if older:
        logger.warning("skipping %d granule(s) older than the stored version: %s",
                       len(older), older)
    return kept


def source_urls_for_values(store, values, concat_dim="time"):
    """Query ``{value: url or None}`` for specific concat-dim values."""
    mapping = read_source_url_map(store, concat_dim)
    return {_key(v): mapping.get(_key(v)) for v in np.atleast_1d(np.asarray(values))}


def retire_moved_urls(session, new_map, concat_dim="time", identity_fn=None):
    """Delete store steps whose URL is being re-delivered at a *different* time.

    Handles the one reprocess case the planner cannot: a granule keeping its
    **name/URL** but changing its ``time`` value. The planner matches on time, so
    it would add the new time and leave the old step as an untraceable orphan
    (same URL referenced twice). This closes that gap by using ``source_url`` as
    the stable identity (read from the manifest):

      for each incoming URL, if the store already holds that URL at a time *not*
      in ``new_map`` for that URL, delete those old time(s) first -- turning the
      reprocess into a move (remove old, then the caller writes the new).

    Call *before* ``apply_write_plan``. On an empty store nothing matches and
    this is a no-op.

    Does NOT touch a URL re-delivered at the *same* time -- that is a normal
    in-place overwrite the planner handles. Leaves the session uncommitted;
    returns ``{"retired": [old values deleted], "n_retired": int}``.

    ``identity_fn(url)`` widens "same granule" beyond an identical URL, e.g.
    SWOT's (cycle, pass), so a new *version* (a new filename) with a shifted
    time also retires the old step. Callers must already have dropped incoming
    versions older than the stored ones (collection_config.drop_older_versions),
    or this would retire the newer step.
    """
    stored = read_source_url_map(session.store, concat_dim)  # {time: url}
    if not stored:
        return {"retired": [], "n_retired": 0}
    identity = identity_fn or (lambda url: url)

    # granule identity -> the time(s) it is being (re)delivered at now
    incoming_times_by_id = {}
    for value, url in new_map.items():
        incoming_times_by_id.setdefault(identity(url), set()).add(_key(value))

    # A stored step is stale iff its granule is being re-delivered, but NOT at
    # this stored step's own time (that same-time case is a plain overwrite).
    stale = []
    for time_value, url in stored.items():
        if not url:
            continue
        new_times = incoming_times_by_id.get(identity(url))
        if new_times is not None and _key(time_value) not in new_times:
            stale.append(time_value)

    if not stale:
        return {"retired": [], "n_retired": 0}

    logger.info("retiring %d moved granule step(s) (same URL, new time): %s",
                len(stale), stale)
    delete_coordinates(session, stale, dimension=concat_dim)
    return {"retired": stale, "n_retired": len(stale)}


def drop_legacy_source_url(session):
    """Delete the old materialized ``source_url`` array, if the store has one.

    Earlier versions kept a ``source_url`` array in step with the data. It is
    redundant now, and left in place it would stop tracking the time axis on the
    next append and make the store fail to open. Returns True if it was removed.
    """
    root = zarr.open_group(session.store, mode="a")
    if LEGACY_SOURCE_URL_VAR not in [name for name, _ in root.arrays()]:
        return False
    del root[LEGACY_SOURCE_URL_VAR]
    logger.info("dropped legacy '%s' array (URLs now read from the manifest)",
                LEGACY_SOURCE_URL_VAR)
    return True
