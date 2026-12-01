#!/usr/bin/env python3
"""
Append new granules to an existing Icechunk v2 virtual Zarr store on S3.

Usage:
    # Append granules by S3 URL (one per line in a file)
    python append_granules.py \
        --store-bucket podaac-sit-services-cloud-optimizer \
        --store-prefix virtual_collections/MUR25-JPL-L4-GLOB-v04.2/MUR25-JPL-L4-GLOB-v04.2_icechunk_v2.s3/ \
        --granule-file new_granules.txt \
        --concat-dim time

    # Append granules passed directly as arguments
    python append_granules.py \
        --store-bucket podaac-sit-services-cloud-optimizer \
        --store-prefix virtual_collections/MUR25-JPL-L4-GLOB-v04.2/MUR25-JPL-L4-GLOB-v04.2_icechunk_v2.s3/ \
        --granules s3://bucket/path/to/granule1.nc s3://bucket/path/to/granule2.nc \
        --concat-dim time

    # Use a collection's settings from podaac/collection_config.py (concat dim,
    # parser, preprocess, derived coords). --store-prefix defaults to its S3 store.
    python append_granules.py \
        --store-bucket podaac-sit-services-cloud-optimizer \
        --collection SWOT_L2_LR_SSH_EXPERT_D \
        --granule-file new_granules.txt
"""

import argparse
import logging
import sys
import warnings
from datetime import datetime, timezone
from urllib.parse import urlparse

import earthaccess
import icechunk
import xarray as xr
from obstore.auth.earthdata import NasaEarthdataCredentialProvider
from obstore.store import S3Store
from obspec_utils.registry import ObjectStoreRegistry
import virtualizarr as vz

from icechunk_pipeline.icechunk_append import (
    apply_write_plan,
    build_write_plan,
    dedupe_urls,
    read_store_coordinate,
)
from icechunk_pipeline.source_url_coord import (
    url_map_from_granules,
    retire_moved_urls,
    reconcile_granule_coords,
    reconcile_source_urls,
    select_granule_versions,
    stored_source_urls,
    read_source_url_map,
)
from podaac.collection_config import (
    PREPROCESS_FUNCTIONS,
    credentials_endpoint_for_bucket,
    get_collection_config,
    get_granule_coord_spec,
    get_granule_identity_spec,
    get_preprocess_fn,
    get_store_prefix_s3,
    virtual_open_kwargs,
)


def setup_logging(debug=False):
    logging.basicConfig(
        level=logging.DEBUG if debug else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )


def load_granule_urls(granule_file=None, granules=None):
    urls = []
    if granule_file:
        with open(granule_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    urls.append(line)
    if granules:
        urls.extend(granules)
    return urls


def open_repo_s3(bucket, prefix, vcc_bucket):
    storage = icechunk.s3_storage(
        bucket=bucket,
        prefix=prefix,
        region="us-west-2",
    )
    config = icechunk.Repository.fetch_config(storage)
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            url_prefix=vcc_bucket + "/",
            store=icechunk.s3_store(region="us-west-2", anonymous=True),
        )
    )
    return icechunk.Repository.open(storage, config=config)


def build_vds(data_urls, auth, preprocess=None, concat_dim="time",
              data_vars="minimal", coords="minimal", open_kwargs=None):
    """Build a VDS from S3 granule URLs.

    ``open_kwargs`` (collection_config.virtual_open_kwargs) sets the parser,
    loadable_variables and combine_attrs. Defaults to a plain HDFParser.
    """
    parsed_url = urlparse(data_urls[0])
    bucket = parsed_url.netloc
    # Follows the source bucket's archive host (SWOT buckets differ).
    credentials_endpoint = credentials_endpoint_for_bucket(bucket)

    s3_store = S3Store(
        bucket=bucket,
        region="us-west-2",
        credential_provider=NasaEarthdataCredentialProvider(
            credentials_endpoint, auth=auth.token["access_token"]
        ),
        virtual_hosted_style_request=False,
        client_options={"allow_http": True},
    )
    registry = ObjectStoreRegistry({f"s3://{bucket}": s3_store})

    mfdataset_kwargs = dict(
        urls=data_urls,
        registry=registry,
        decode_times=False,
        parallel="dask",
        combine="nested",
        concat_dim=concat_dim,
        data_vars=data_vars,
        coords=coords,
        compat="override",
        **(open_kwargs or virtual_open_kwargs({})),
    )
    if preprocess:
        mfdataset_kwargs["preprocess"] = preprocess

    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Numcodecs codecs*", category=UserWarning)
        vds = vz.open_virtual_mfdataset(**mfdataset_kwargs)

    return vds, bucket


def main():
    parser = argparse.ArgumentParser(
        description="Append granules to an existing Icechunk v2 store on S3",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )

    parser.add_argument("--store-bucket", type=str, required=True, help="S3 bucket containing the icechunk store")
    parser.add_argument("--store-prefix", type=str, default=None,
                        help="S3 prefix for the icechunk store (default: the --collection S3 store)")
    parser.add_argument("--collection", type=str, default=None,
                        help="Use this collection's settings from collection_config; "
                             "explicit --concat-dim/--data-vars/--coords/--preprocess win")

    input_group = parser.add_mutually_exclusive_group(required=True)
    input_group.add_argument("--granule-file", type=str, help="File containing S3 URLs of granules to append (one per line)")
    input_group.add_argument("--granules", nargs="+", help="S3 URLs of granules to append")

    parser.add_argument("--concat-dim", default=None, help="Dimension to append along (default: collection or time)")
    parser.add_argument("--data-vars", default=None,
                        help="Data vars strategy: minimal, all, or comma-separated names (default: collection or minimal)")
    parser.add_argument("--coords", default=None,
                        help="Coords strategy: minimal, all, or comma-separated names (default: collection or minimal)")
    parser.add_argument("--preprocess", default=None, choices=list(PREPROCESS_FUNCTIONS.keys()),
                        help="Per-granule preprocess function (default: collection or none)")
    parser.add_argument("--cpu-count", type=int, default=8, help="Number of Dask workers")
    parser.add_argument("--memory-limit", default="4GB", help="Memory limit per Dask worker")
    parser.add_argument("--debug", action="store_true", help="Enable debug logging")
    parser.add_argument("--dry-run", action="store_true", help="Build VDS but don't commit to the store")

    args = parser.parse_args()
    setup_logging(args.debug)

    # Collection config supplies defaults; explicit CLI flags win. Without
    # --collection this is the built-in default config (time / minimal).
    config = get_collection_config(args.collection) if args.collection else get_collection_config("")
    for name in ("concat_dim", "data_vars", "coords", "preprocess"):
        value = getattr(args, name)
        if value is not None:
            if name in ("data_vars", "coords") and value not in ("minimal", "all"):
                value = [v.strip() for v in value.split(",")]
            config[name] = value
    if args.store_prefix is None:
        if not args.collection:
            parser.error("--store-prefix is required unless --collection is given")
        args.store_prefix = get_store_prefix_s3(args.collection)
    concat_dim = config["concat_dim"]
    data_vars, coords = config["data_vars"], config["coords"]
    preprocess_fn = get_preprocess_fn(config)
    open_kwargs = virtual_open_kwargs(config)
    granule_coord_spec = get_granule_coord_spec(config)
    identity_spec = get_granule_identity_spec(config)

    granule_urls = dedupe_urls(load_granule_urls(args.granule_file, args.granules))
    if not granule_urls:
        logging.error("No granule URLs provided.")
        sys.exit(1)

    if identity_spec:
        # Several versions of one granule: keep the newest in the batch and
        # never let an older one replace a newer version already stored.
        stored = stored_source_urls(
            icechunk.s3_storage(bucket=args.store_bucket, prefix=args.store_prefix,
                                region="us-west-2"),
            concat_dim,
        )
        granule_urls = select_granule_versions(granule_urls, identity_spec, stored)
        if not granule_urls:
            logging.info("Nothing to write: every granule is superseded.")
            return

    logging.info("Granules to append: %d", len(granule_urls))
    for url in granule_urls:
        logging.info("  %s", url)

    auth = earthaccess.login()

    from dask.distributed import Client, LocalCluster
    cluster = LocalCluster(
        n_workers=args.cpu_count,
        threads_per_worker=1,
        memory_limit=args.memory_limit,
        silence_logs=logging.ERROR,
    )
    client = Client(cluster)
    logging.info("Dask client: %s", client)

    def _silence(token):
        import warnings, logging, earthaccess as ea, os
        if token:
            os.environ["EARTHDATA_TOKEN"] = token
            ea.login(strategy="environment")
        warnings.filterwarnings("ignore")
        for name in ["distributed", "xarray", "py.warnings", "fsspec", "h5py"]:
            logging.getLogger(name).setLevel(logging.ERROR)

    client.run(_silence, auth.token["access_token"])

    try:
        logging.info("Building virtual dataset from new granules...")
        vds, source_bucket = build_vds(
            granule_urls,
            auth,
            preprocess=preprocess_fn,
            concat_dim=concat_dim,
            data_vars=data_vars,
            coords=coords,
            open_kwargs=open_kwargs,
        )
        logging.info("New VDS shape: %s", dict(vds.sizes))
        logging.info("New VDS:\n%s", vds)

        vcc_bucket = f"s3://{source_bucket}"
        repo = open_repo_s3(args.store_bucket, args.store_prefix, vcc_bucket)
        logging.info("Opened S3 store: s3://%s/%s", args.store_bucket, args.store_prefix)

        session = repo.writable_session("main")

        # Map each incoming granule URL to its (encoded) concat-dim value. The
        # URL is the stable identity across reprocessing; the time can change.
        def _build_vds_fn(urls, a, **kw):
            return build_vds(urls, a, preprocess=preprocess_fn, open_kwargs=open_kwargs, **kw)

        url_map = url_map_from_granules(
            granule_urls, auth, concat_dim=concat_dim,
            build_vds_fn=_build_vds_fn, data_vars=data_vars, coords=coords,
        )

        existing = read_store_coordinate(session.store, concat_dim)
        if existing is not None and existing.size:
            logging.info(
                "Existing store '%s' extent: %d step(s), min=%r max=%r",
                concat_dim, existing.size, existing.min(), existing.max(),
            )
        else:
            logging.info("Store has no '%s' coordinate yet.", concat_dim)

        plan = build_write_plan(vds, existing, dimension=concat_dim)
        logging.info(
            "Write plan [%s]: %d new, %d already-present granule(s)",
            plan.mode, plan.n_new, plan.n_region,
        )

        if args.dry_run:
            # Report any granule that would be a SHIFTED-time move (same URL
            # already in the store at a different time) without touching it.
            stored = read_source_url_map(session.store, concat_dim)
            incoming_times = {}
            for t, u in url_map.items():
                incoming_times.setdefault(u, set()).add(t)
            moved = [
                (t_old, u) for t_old, u in stored.items()
                if u in incoming_times and t_old not in incoming_times[u]
            ]
            if moved:
                logging.info("Dry run — %d granule(s) would move (same URL, new "
                             "time): %s", len(moved), moved)
            logging.info("Dry run — skipping store write.")
            return

        # If a granule was reprocessed with a SHIFTED time (same URL, new time),
        # drop the stale step first so the write is a move, not a duplicate.
        # No-op unless the store already carries source_url.
        retired = retire_moved_urls(
            session, url_map, concat_dim=concat_dim,
            identity_fn=identity_spec["key"] if identity_spec else None,
        )
        if retired["n_retired"]:
            logging.info("Retired %d moved granule step(s) at %s=%s",
                         retired["n_retired"], concat_dim, retired["retired"])
            # existing axis changed; re-read so the plan reflects the removal
            existing = read_store_coordinate(session.store, concat_dim)
            plan = build_write_plan(vds, existing, dimension=concat_dim)

        if plan.is_empty and not retired["n_retired"]:
            logging.info("Nothing to write — no commit made.")
            return

        if not plan.is_empty:
            apply_write_plan(session, vds, plan)

        # Record/refresh the time -> URL link for everything just written.
        reconcile_source_urls(session, url_map, concat_dim=concat_dim)
        if granule_coord_spec:
            # Per-step coords derived from source_url (e.g. SWOT orbit/cycle/ppass).
            reconcile_granule_coords(session, granule_coord_spec, concat_dim=concat_dim)

        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        retired_note = f", {retired['n_retired']} moved" if retired["n_retired"] else ""
        commit_msg = (
            f"{plan.mode} {plan.n_new} new, {plan.n_region} in-place{retired_note} "
            f"granule(s) at {timestamp}"
        )
        session.commit(commit_msg)
        logging.info("Committed: %s", commit_msg)

        verify_session = repo.readonly_session(branch="main")
        verify_ds = xr.open_zarr(verify_session.store, consolidated=False)
        logging.info("Verified store shape: %s", dict(verify_ds.sizes))
        verify_ds.close()

    finally:
        warnings.filterwarnings("ignore")
        logging.disable(logging.CRITICAL)
        try:
            client.shutdown(timeout=30)
        except Exception:
            pass
        try:
            cluster.close(timeout=30)
        except Exception:
            pass
        logging.disable(logging.NOTSET)

    logging.info("Done.")


if __name__ == "__main__":
    main()
