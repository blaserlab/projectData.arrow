# projectData.arrow 0.0.0.9001

* First implementation of the adapter, following `projectData-arrow-design.md`.
* Loaders `projectData.arrow::dataset` (native Arrow Dataset, `disk-backed`) and
  `projectData.arrow::table` (native Arrow Table materialized at first access,
  `memory`), declared by `projectData_loaders()`. Discovery and validation read
  only metadata and file names.
* `save_arrow_dataset()` authors a resource under `inst/extdata/<name>.pdarrow/`
  with a placeholder in `data/` and a manifest record, in one staged, verified,
  journaled transaction guarded by a package-scope lock. Formats: Parquet, IPC
  files (Feather v2), delimited text, newline-delimited JSON, Feather v1 and IPC
  streams (the last two as Tables only). Hive and directory partitioning,
  portable partition types, explicit text schemas and parser settings.
* `write_arrow_manifest()` reconciles this adapter's records and preserves
  other adapters' and hand-written fields; it is idempotent.
* Opt-in MassIVE-KB demonstration recipe in `inst/recipes/massivekb.R`.
* Vignette `adapter`.

## Verification

* The full suite (312+ expectations) and `R CMD check --no-manual` pass on
  Linux (R 4.5.2) with Arrow 26.0.1.1. The suite also passes with Arrow
  14.0.0.2, the declared floor, built from source into a scratch library.
  Arrow versions between those two were not tested.

## Not verified

* macOS and Windows were not tested. Directory junctions and Windows path
  semantics are handled by real-path containment checks but never executed.
* Codecs other than gzip were not exercised; Parquet-internal codecs are not
  feature-checked at authoring.
* The full MassIVE-KB build has not been run. The peptide and charge column
  names of the candidate TSV are not verified (only `filename` and `scan` are
  named in the Zenodo description); the recipe requires them to be passed
  explicitly.
