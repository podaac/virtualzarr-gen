# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]
### Added
- Icechunk virtual store generation (`podaac/generate_vds_icechunk.py`, `generate-vds-icechunk` entrypoint) with per-collection settings centralized in `podaac/collection_config.py`
- Append pipeline: SQS-triggered append Lambda (`icechunk_pipeline/append_lambda_handler.py`, `icechunk_append.py`, `source_url_coord.py`) with `terraform/append_lambda.tf`; docs in `APPEND_README.md` and `docs/APPEND_ARCHITECTURE.md`
- CNM transform Lambda (`terraform/cnm_transform_lambda.py` / `.tf`) and new Terraform variables/locals
- Unit test suite in `tests/` (`pytest.ini` runs only these offline tests)
- Ruff configuration (`[tool.ruff]` in `pyproject.toml`) for linting
### Changed
- Dockerfile is now multi-stage with `ecs` (default generation image) and `lambda` (append) targets; updated `wrapper.sh`, `terraform/scripts/ecs.sh`, workflows, tfvars, `README.md`, `pyproject.toml` and `poetry.lock`
- Replaced flake8 and pylint with ruff; applied ruff auto-fixes and minor cleanups in `icechunk_append.py` and `terraform/sync_lambda.py`
### Deprecated 
### Removed
- S3 sync Lambda (`terraform/sync_lambda.py` / `.tf`) and the ECS task role permission to invoke it: generation and append write directly to each stage's store bucket. The `lambda_logging` policy it defined moved to `terraform/list_lambda.tf`, since the list Lambda shares the role
- Removed `.flake8`, `.pylintrc`, `requirements.txt`, the legacy generators (`generate_vds_s3*.py`, `s3_to_https.py`) and the old notebooks
- Moved non-production files into the git-ignored `archive/` folder: maintenance CLIs (`append_granules`, `sqs_append_granules`, `audit_store`, `compact_store`, `delete_granules`, `backfill_source_urls`, `demo_append_stages`, `vz2_icechunk2_OSTIA`), operator scripts (`trigger_task.py`, `redrive_dlq_cross_account.py`), demo notebooks and the manual e2e/perf tests
### Fixed
### Security


## [0.3.0]
### Added
- [issue/14] (https://github.com/podaac/virtualzarr-gen/issues/14): Integrate new SWOT D notebook into production
### Changed
### Deprecated 
### Removed
### Fixed
### Security


## [0.2.0]
### Added
- Added AWS bucket sync lambda
- Added an EBS for ec2
- Added in memory swap for the ec2
### Changed
- [issue/7] (https://github.com/podaac/virtualzarr-gen/issues/7): Update script for L2 data
### Deprecated 
### Removed
### Fixed
### Security


## [0.1.0]
### Added
- Initial release of virtualzarr-gen
### Changed
### Deprecated 
### Removed
### Fixed
### Security
