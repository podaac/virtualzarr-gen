"""Collection-agnostic helpers for choosing between versions of one granule.

A spec (see GRANULE_IDENTITY_SPECS) has ``key(url)``, the identity shared by
all versions of a granule, and ``version(url)``, sortable so the highest value
is the newest.
"""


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
