#!/usr/bin/env python3
"""
Generate Icechunk virtual Zarr stores for Earthdata collections.

Uses VirtualiZarr v2 to build virtual references from granules on Earthdata,
then writes them to S3-native Icechunk repositories with both S3 and HTTP endpoints.
"""

import argparse
import logging
import multiprocessing
import os
import sys
import warnings
from datetime import datetime, timezone
from urllib.parse import urlparse

import earthaccess
import icechunk
import pandas as pd
import xarray as xr
from dask.distributed import Client, LocalCluster
from obstore.auth.earthdata import NasaEarthdataCredentialProvider
from obstore.store import S3Store
from obspec_utils.registry import ObjectStoreRegistry
import virtualizarr as vz

from podaac.collection_config import (
    PREPROCESS_FUNCTIONS,
    credentials_endpoint_for_bucket,
    get_collection_config,
    get_granule_coord_spec,
    get_granule_identity_spec,
    get_store_prefix_https,
    get_store_prefix_s3,
    https_host_for_bucket,
    latest_versions,
    s3_to_http_url,
    virtual_open_kwargs,
)
from icechunk_pipeline.source_url_coord import (
    reconcile_granule_coords,
    reconcile_source_urls,
    url_map_from_vds,
)


# Search-only overrides for collections that require multiple granule-name
# queries (SWOT crossing processing-version boundaries). Kept here because this
# is about *searching* granules, not per-collection data handling (which lives
# in collection_config.COLLECTION_CONFIG).
SPECIAL_COLLECTION_SEARCHES = {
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


def setup_logging(debug=False):
    """Configure root logging."""
    log_format = "%(asctime)s %(levelname)s %(message)s"
    level = logging.DEBUG if debug else logging.INFO
    logging.basicConfig(level=level, format=log_format)


def is_valid_date(value):
    """Return True if value is a usable date string."""
    return value not in (None, "None", "")


def get_temporal_range(start_date, end_date):
    """Return a (start, end) tuple, or None if neither date is valid."""
    if is_valid_date(start_date) or is_valid_date(end_date):
        return (start_date, end_date)
    return None


def _clip_temporal(query_range, temporal):
    """Intersect a special query's date range with the requested one.

    Returns None when they do not overlap. Dates are parsed (any format pandas
    understands, e.g. 2022-01-01 or 1-1-2022) and returned as ISO strings; a
    missing start or end leaves that side unbounded.
    """
    start, end = (pd.Timestamp(d) for d in query_range)
    if temporal:
        if is_valid_date(temporal[0]):
            start = max(start, pd.Timestamp(temporal[0]))
        if is_valid_date(temporal[1]):
            end = min(end, pd.Timestamp(temporal[1]))
    if start > end:
        return None
    return (start.isoformat(), end.isoformat())


def search_granules(collection, temporal):
    """Search Earthdata for granules of a collection, honoring special searches.

    Special (multi-query) searches are narrowed to --start-date/--end-date when
    given, so a small test run does not pull the whole record.
    """
    if collection in SPECIAL_COLLECTION_SEARCHES:
        results = []
        for query in SPECIAL_COLLECTION_SEARCHES[collection]:
            query_temporal = _clip_temporal(query["temporal"], temporal)
            if query_temporal is None:
                continue
            logging.info("Searching %s in %s", query["granule_name"], query_temporal)
            results.extend(earthaccess.search_data(**{**query, "temporal": query_temporal}))
        return results

    if temporal:
        logging.info(
            "Searching granules with temporal filter - start_date: %s, end_date: %s",
            temporal[0], temporal[1],
        )
        return earthaccess.search_data(short_name=collection, temporal=temporal)

    logging.info("Getting all granules...")
    return earthaccess.search_data(short_name=collection)


def silence_worker_warnings_and_auth(token):
    """Authenticate a worker with Earthdata and quiet noisy warnings/logs."""
    if token:
        os.environ["EARTHDATA_TOKEN"] = token
        earthaccess.login(strategy="environment")

    warnings.filterwarnings("ignore")
    for name in ["distributed", "xarray", "py.warnings", "fsspec", "h5py"]:
        logging.getLogger(name).setLevel(logging.ERROR)


def _silence_distributed_logging():
    """Run *inside worker processes* to mute the benign heartbeat/CommClosed
    tracebacks emitted during cluster teardown. logging.disable() in the main
    process cannot reach these because workers are separate processes.
    """
    for name in (
        "distributed", "distributed.worker", "distributed.core",
        "distributed.comm", "distributed.nanny", "distributed.scheduler",
        "distributed.batched",
    ):
        logging.getLogger(name).setLevel(logging.CRITICAL)


def create_icechunk_repo_s3access(output_bucket: str, prefix: str, vcc_bucket: str):
    """Create an Icechunk repo whose virtual chunks are read via S3."""
    storage = icechunk.s3_storage(
        bucket=output_bucket,
        prefix=prefix,
        region="us-west-2",
    )
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            url_prefix=vcc_bucket + "/",
            store=icechunk.s3_store(region="us-west-2", anonymous=True),
        )
    )
    return _open_or_create_repo(storage, config)


def create_icechunk_repo_httpaccess(output_bucket: str, prefix: str, vcc_http_base: str):
    """Create an Icechunk repo whose virtual chunks are read via HTTP."""
    storage = icechunk.s3_storage(
        bucket=output_bucket,
        prefix=prefix,
        region="us-west-2",
    )
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            vcc_http_base,
            icechunk.http_store(),
        )
    )
    return _open_or_create_repo(storage, config)


def _open_or_create_repo(storage, config):
    """Open the repo if it exists (so regeneration is a new commit), else create it.

    save_config() persists the virtual chunk container settings, so config
    changes here also apply to repos that already exist.
    """
    repo = icechunk.Repository.open_or_create(storage, config)
    repo.save_config()
    return repo


def _write_fresh_snapshot(repo, vds, url_map, concat_dim, message, granule_coord_spec=None):
    """Replace the repo contents with vds in a single atomic commit.

    The clear only affects this session; readers keep seeing the previous
    snapshot until commit, and a failed run commits nothing.
    ``granule_coord_spec`` (from collection_config) adds per-step coordinates
    derived from source_url, e.g. SWOT orbit/cycle/ppass/filename.
    """
    session = repo.writable_session("main")
    session.store.sync_clear()
    vds.virtualize.to_icechunk(session.store)
    if url_map:
        reconcile_source_urls(session, url_map, concat_dim=concat_dim)
    if granule_coord_spec:
        reconcile_granule_coords(session, granule_coord_spec, concat_dim=concat_dim)
    return session.commit(message)


def main(
    collection,
    loadable_coord_vars,
    start_date,
    end_date,
    output_bucket,
    debug=False,
    level_2_data=False,
    cpu_count=None,
    memory_limit=None,
    batch_size=None,
    preprocess=None,
    data_vars=None,
    coords=None,
    sort_by=None,
):
    """Build virtual Icechunk stores (S3 and HTTPS) for a collection."""
    setup_logging(debug)

    # Per-collection settings come from the shared collection_config; any value
    # passed on the CLI (or by the trigger task via wrapper.sh) wins over it, and
    # collection_config in turn wins over the built-in DEFAULT_CONFIG. This is the
    # single source of truth shared with the append pipeline.
    config = get_collection_config(collection)
    if preprocess is None:
        preprocess = config["preprocess"]
    if data_vars is None:
        data_vars = config["data_vars"]
    if coords is None:
        coords = config["coords"]
    if sort_by is None and config["sort"]:
        sort_by = config["concat_dim"]
    if cpu_count is None:
        cpu_count = config["n_workers"]
    if memory_limit is None:
        memory_limit = config["memory_limit"]
    if batch_size is None:
        batch_size = config["batch_size"]

    preprocess_fn = PREPROCESS_FUNCTIONS.get(preprocess) if preprocess else None
    # Parser (drop_variables), loadable_variables and combine_attrs follow the
    # collection config, so append parses granules exactly the same way.
    open_kwargs = virtual_open_kwargs(config)
    granule_coord_spec = get_granule_coord_spec(config)

    logging.info("Collection: %s", collection)
    logging.info("Output bucket: s3://%s/virtual_collections/%s/", output_bucket, collection)
    logging.info("Vars: %s", loadable_coord_vars)
    logging.info("start_date: %s", start_date)
    logging.info("end_date: %s", end_date)
    logging.info("cpu_count: %s", cpu_count)
    logging.info("memory_limit: %s", memory_limit)
    logging.info("batch_size: %s", batch_size)
    logging.info("data_vars: %s", data_vars)
    logging.info("coords: %s", coords)
    logging.info("preprocess: %s", preprocess or "none")
    logging.info("sort_by: %s", sort_by or "none")
    logging.info("open kwargs: %s", {k: v for k, v in open_kwargs.items() if k != "parser"})
    logging.info("CPU count = %d", multiprocessing.cpu_count())

    auth = earthaccess.login()

    temporal = get_temporal_range(start_date, end_date)
    granule_info = search_granules(collection, temporal)
    if not granule_info:
        logging.warning("No granules found matching criteria. Exiting.")
        sys.exit(0)

    logging.info("Found %d granules.", len(granule_info))

    # CMR can list several versions of one granule (SWOT re-issues a pass as
    # _01, _02, ...). They share a concat-dim value, so keep only the newest.
    identity_spec = get_granule_identity_spec(config)
    if identity_spec:
        granule_info, superseded = latest_versions(
            granule_info, identity_spec, url_of=lambda g: g.data_links(access="direct")[0],
        )
        if superseded:
            logging.info(
                "Dropped %d superseded granule version(s); %d remain. e.g. %s",
                len(superseded), len(granule_info),
                [g.data_links(access="direct")[0].rsplit("/", 1)[-1] for g in superseded[:3]],
            )
    data_s3links = [g.data_links(access="direct")[0] for g in granule_info]
    logging.info("Found %d data files.", len(data_s3links))
    if not data_s3links:
        logging.warning("No direct-access S3 links found. Exiting.")
        sys.exit(0)

    # Setup obstore registry for S3 access. The credentials endpoint follows the
    # archive host of the source bucket (e.g. SWOT buckets use a different host).
    parsed_url = urlparse(data_s3links[0])
    bucket = parsed_url.netloc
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
    s3_obstore_registry = ObjectStoreRegistry({f"s3://{bucket}": s3_store})

    # Create Dask cluster
    cluster = LocalCluster(
        n_workers=cpu_count,
        threads_per_worker=1,
        memory_limit=memory_limit,
        silence_logs=logging.ERROR,
    )
    client = Client(cluster)
    logging.info("Dask client: %s", client)
    client.run(silence_worker_warnings_and_auth, auth.token["access_token"])

    concat_dim = "granule" if level_2_data else config["concat_dim"]

    try:
        xr_combine_kwargs = {
            "concat_dim": concat_dim,
            "data_vars": data_vars,
            "coords": coords,
            "compat": "override",
            "combine_attrs": open_kwargs["combine_attrs"],
        }

        logging.info("Generating virtual references...")
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message="Numcodecs codecs*", category=UserWarning)

            total_links = len(data_s3links)
            total_batches = (total_links + batch_size - 1) // batch_size
            vds_list = []

            for batch_start in range(0, total_links, batch_size):
                batch_num = (batch_start // batch_size) + 1
                batch = data_s3links[batch_start: batch_start + batch_size]
                logging.info(
                    "Processing batch %d of %d (%d files)",
                    batch_num, total_batches, len(batch),
                )

                # Re-auth for each batch to avoid token expiry
                auth = earthaccess.login()
                s3_store = S3Store(
                    bucket=bucket,
                    region="us-west-2",
                    credential_provider=NasaEarthdataCredentialProvider(
                        credentials_endpoint, auth=auth.token["access_token"]
                    ),
                    virtual_hosted_style_request=False,
                    client_options={"allow_http": True},
                )
                s3_obstore_registry = ObjectStoreRegistry({f"s3://{bucket}": s3_store})

                mfdataset_kwargs = {
                    "urls": batch,
                    "registry": s3_obstore_registry,
                    **open_kwargs,
                    "decode_times": False,
                    "parallel": "dask",
                    "combine": "nested",
                    **xr_combine_kwargs,
                }
                if preprocess_fn:
                    mfdataset_kwargs["preprocess"] = preprocess_fn

                vds_batch = vz.open_virtual_mfdataset(**mfdataset_kwargs)
                vds_list.append(vds_batch)

        # Combine batches
        if len(vds_list) == 1:
            vds_s3 = vds_list[0]
        else:
            logging.info("Combining %d batch VDS results...", len(vds_list))
            vds_s3 = xr.combine_nested(
                vds_list,
                concat_dim=concat_dim,
                data_vars=data_vars,
                coords=coords,
                compat="override",
                combine_attrs=open_kwargs["combine_attrs"],
            )

        if sort_by:
            logging.info("Sorting by %s...", sort_by)
            vds_s3 = vds_s3.sortby(sort_by)

        logging.info("Combined VDS: %s", vds_s3)

        if not vds_s3.attrs:
            logging.info("Global Attributes not found for generated dataset.")
            sys.exit(1)

        # Derive temporal range from granule metadata
        granule_starts = [
            g["umm"]["TemporalExtent"]["RangeDateTime"]["BeginningDateTime"]
            for g in granule_info
        ]
        granule_ends = [
            g["umm"]["TemporalExtent"]["RangeDateTime"]["EndingDateTime"]
            for g in granule_info
        ]
        vds_s3.attrs['time_coverage_start'] = min(granule_starts)
        vds_s3.attrs['time_coverage_end'] = max(granule_ends)
        vds_s3.attrs['date_created'] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        vds_s3.attrs['history'] = f"Icechunk v2 VDS for {collection}"

        # Overlay any collection-configured attrs (DOI, fixed time_coverage, etc.)
        # on top of the dynamically-derived ones; config values win.
        for key, value in config["attrs"].items():
            vds_s3.attrs[key] = value

        # Create HTTP version
        vds_http = vds_s3.vz.rename_paths(s3_to_http_url)

        # Derive the time -> source URL map from the manifest already in the VDS
        # (no extra granule reads). Written into each store as a materialized
        # source_url coordinate so the append pipeline can retire a granule that
        # is later reprocessed with a shifted time. Best-effort (e.g. multi-step-
        # per-chunk collections, or a bare --level-2-data index), unless the
        # collection derives granule coords from source_url, which needs it.
        url_map_s3 = None
        try:
            url_map_s3 = url_map_from_vds(vds_s3, concat_dim=concat_dim)
            logging.info("Derived source_url map for %d step(s).", len(url_map_s3))
        except Exception as exc:
            if granule_coord_spec:
                raise
            logging.warning("Skipping source_url (could not derive map): %s", exc)

        # Write to S3-native Icechunk stores. Store prefixes come from the shared
        # helpers so the append pipeline opens exactly what generation writes.
        s3_prefix = get_store_prefix_s3(collection)
        commit_msg = f"Generate store ({vds_s3.attrs['date_created']})"

        logging.info("Writing S3 Icechunk store: s3://%s/%s", output_bucket, s3_prefix)
        repo_s3 = create_icechunk_repo_s3access(output_bucket, s3_prefix, "s3://" + bucket)
        _write_fresh_snapshot(repo_s3, vds_s3, url_map_s3, concat_dim, commit_msg,
                              granule_coord_spec)
        logging.info("S3 store committed.")

        http_prefix = get_store_prefix_https(collection)
        logging.info("Writing HTTP Icechunk store: s3://%s/%s", output_bucket, http_prefix)
        # The HTTPS prefix follows the source bucket's archive host (SWOT
        # buckets live on archive.swot.podaac...), matching s3_to_http_url.
        repo_http = create_icechunk_repo_httpaccess(
            output_bucket,
            http_prefix,
            f"https://{https_host_for_bucket(bucket)}/{bucket}/",
        )
        # Same steps, URLs rewritten to match the HTTP store's manifest.
        url_map_http = (
            {t: s3_to_http_url(u) for t, u in url_map_s3.items()} if url_map_s3 else None
        )
        _write_fresh_snapshot(repo_http, vds_http, url_map_http, concat_dim, commit_msg,
                              granule_coord_spec)
        logging.info("HTTP store committed.")

        logging.info(
            "Icechunk stores written to s3://%s/virtual_collections/%s/",
            output_bucket, collection,
        )

    finally:
        logging.info("Shutting down Dask cluster...")
        # Mute the benign teardown race (workers heartbeat a scheduler that is
        # already closing -> CommClosedError). Raise the log level inside the
        # worker processes first, since logging.disable() below only affects the
        # main process. Best-effort: the cluster may already be degraded here.
        try:
            client.run(_silence_distributed_logging)
        except Exception:
            pass
        warnings.filterwarnings("ignore")
        logging.disable(logging.CRITICAL)
        try:
            client.shutdown(timeout=30)
        except Exception:
            pass
        try:
            client.close(timeout=30)
        except Exception:
            pass
        try:
            cluster.close(timeout=30)
        except Exception:
            pass
        logging.disable(logging.NOTSET)

    logging.info("Done.")
    sys.exit(0)


def cli():
    """Parse command-line arguments and run main."""
    parser = argparse.ArgumentParser(description="Generate Icechunk virtual Zarr stores")
    parser.add_argument("--collection", type=str, required=True, help="Earthdata collection short name")
    parser.add_argument(
        "--loadable-coord-vars",
        type=str,
        default="latitude,longitude,time",
        help="Comma-separated list of loadable coordinate variables",
    )
    parser.add_argument("--start-date", type=str, default=None, help="Start date (e.g., 2022-01-01)")
    parser.add_argument("--end-date", type=str, default=None, help="End date (e.g., 2025-01-01)")
    parser.add_argument("--debug", action="store_true", default=False, help="Enable debug logging")
    parser.add_argument(
        "--level-2-data",
        action="store_true",
        default=False,
        help="Indicate if processing level 2 data",
    )
    parser.add_argument("--cpu-count", type=int, default=None, help="Number of Dask workers (default: from collection_config)")
    parser.add_argument("--memory-limit", type=str, default=None, help="Memory limit per Dask worker (default: from collection_config)")
    parser.add_argument("--batch-size", type=int, default=None, help="Batch size for processing (default: from collection_config)")
    parser.add_argument(
        "--output-bucket",
        type=str,
        default=os.environ.get("OUTPUT_BUCKET", ""),
        help="S3 bucket for icechunk stores (default: $OUTPUT_BUCKET env var)",
    )
    parser.add_argument(
        "--preprocess",
        type=str,
        default=None,
        choices=list(PREPROCESS_FUNCTIONS.keys()),
        help="Preprocess function to apply per granule (overrides collection default)",
    )
    parser.add_argument(
        "--data-vars",
        type=str,
        default=None,
        help="Comma-separated data vars to concat, or 'minimal' (overrides collection default)",
    )
    parser.add_argument(
        "--coords",
        type=str,
        default=None,
        choices=["minimal", "all"],
        help="Coordinate handling strategy (overrides collection default)",
    )
    parser.add_argument(
        "--sort-by",
        type=str,
        default=None,
        help="Dimension to sort by after combining (overrides collection default)",
    )
    args = parser.parse_args()

    data_vars = args.data_vars
    if data_vars and data_vars != "minimal":
        data_vars = [v.strip() for v in data_vars.split(",")]

    if not args.output_bucket:
        parser.error("--output-bucket is required (or set OUTPUT_BUCKET env var)")

    main(
        args.collection,
        args.loadable_coord_vars,
        args.start_date,
        args.end_date,
        args.output_bucket,
        args.debug,
        args.level_2_data,
        args.cpu_count,
        args.memory_limit,
        args.batch_size,
        preprocess=args.preprocess,
        data_vars=data_vars,
        coords=args.coords,
        sort_by=args.sort_by,
    )


if __name__ == "__main__":
    cli()
